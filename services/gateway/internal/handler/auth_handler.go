// Package handler 实现认证中心 (service-auth) 相关的网关 HTTP 路由处理器。
package handler

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/go-blade/api/events"
	authv1 "github.com/go-blade/api/proto/auth/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/logger"
	pkgmiddleware "github.com/go-blade/pkg/middleware"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/response"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/svc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

func disconnectLocalSSESession(svcCtx *svc.ServiceContext, tenantID string, userID int64, sessionID, tokenDigest, reason string) {
	if svcCtx == nil || svcCtx.SSEHub == nil || tenantID == "" || userID <= 0 {
		return
	}
	if sessionID == "" && tokenDigest == "" {
		svcCtx.SSEHub.DisconnectUser(tenantID, userID, reason)
		return
	}
	if sessionID != "" {
		svcCtx.SSEHub.DisconnectSession(tenantID, userID, sessionID, reason)
	}
	if tokenDigest != "" {
		svcCtx.SSEHub.DisconnectSession(tenantID, userID, tokenDigest, reason)
	}
}

func publishSessionRevoked(ctx context.Context, svcCtx *svc.ServiceContext, claims *jwt.BladeClaims, rawAccessToken, reason string) {
	if svcCtx == nil || claims == nil {
		return
	}
	tenantID := strings.TrimSpace(claims.TenantID)
	if tenantID == "" || claims.UserID <= 0 {
		return
	}
	sessionID := strings.TrimSpace(claims.SessionID)
	tokenDigest := sessionTokenDigest(rawAccessToken)
	if svcCtx.MQBroker == nil {
		disconnectLocalSSESession(svcCtx, tenantID, claims.UserID, sessionID, tokenDigest, reason)
		return
	}
	ev := events.SessionRevokedEvent{
		TenantID:    tenantID,
		UserID:      events.ID(claims.UserID),
		SessionID:   sessionID,
		TokenDigest: tokenDigest,
		Reason:      reason,
		RevokedAt:   time.Now().UTC().Format(time.RFC3339Nano),
	}
	pubCtx := tenant.WithTenant(ctx, tenantID)
	if err := svcCtx.MQBroker.Publish(pubCtx, events.TopicSessionRevoked, ev, mq.WithKey(ev.UserID.String())); err != nil {
		logger.Component("gateway.auth").Warn(ctx, "publish session revoked event failed, falling back to local SSE disconnect",
			logger.Event("gateway.session_revoked.publish_failed"),
			logger.String(logger.FieldTenantID, tenantID),
			logger.Int64("user_id", claims.UserID),
			logger.String("reason", reason),
			logger.Err(err),
		)
		disconnectLocalSSESession(svcCtx, tenantID, claims.UserID, sessionID, tokenDigest, reason)
	}
}

const errAuthUnavailable = "下游 Auth 认证服务不可用"

func withLoginClientIP(r *http.Request, svcCtx *svc.ServiceContext) *http.Request {
	ip := emailClientIP(r, svcCtx.Config.TrustedProxyCIDRs)
	return r.WithContext(metadata.AppendToOutgoingContext(r.Context(), "blade-login-ip", ip))
}

// handleLogin 代理 HTTP 登录请求转发至下游 AuthService gRPC。
func handleLogin(svcCtx *svc.ServiceContext) http.HandlerFunc {
	type loginReq struct {
		TenantID         string `json:"tenant_id"`
		TenantIDCamel    string `json:"tenantId"`
		Account          string `json:"account"`
		Password         string `json:"password"`
		CaptchaKey       string `json:"captcha_key"`
		CaptchaKeyCamel  string `json:"captchaKey"`
		CaptchaCode      string `json:"captcha_code"`
		CaptchaCodeCamel string `json:"captchaCode"`
		Transaction      string `json:"transaction"`
		EmailCode        string `json:"emailCode"`
		EmailCodeSnake   string `json:"email_code"`
	}

	bridge := HandleJSONToGRPC(
		func() any { return svcCtx.AuthClient },
		errAuthUnavailable,
		func(ctx context.Context, req *loginReq) (*authv1.LoginRequest, error) {
			tenantID := req.TenantID
			if tenantID == "" {
				tenantID = req.TenantIDCamel
			}
			if tenantID == "" {
				tenantID = tenant.FromTenant(ctx)
			}
			captchaKey := req.CaptchaKey
			if captchaKey == "" {
				captchaKey = req.CaptchaKeyCamel
			}
			captchaCode := req.CaptchaCode
			if captchaCode == "" {
				captchaCode = req.CaptchaCodeCamel
			}
			return &authv1.LoginRequest{
				TenantId:    tenantID,
				Account:     req.Account,
				Password:    req.Password,
				CaptchaKey:  captchaKey,
				CaptchaCode: captchaCode,
				Transaction: req.Transaction, EmailCode: firstEmailCode(req.EmailCode, req.EmailCodeSnake),
			}, nil
		},
		func(ctx context.Context, in *authv1.LoginRequest, opts ...grpc.CallOption) (*authv1.LoginResponse, error) {
			opts = append(opts, pkgrpc.WithoutRetry())
			return svcCtx.AuthClient.Login(ctx, in, opts...)
		},
		func(rpcResp *authv1.LoginResponse) *TokenResultVO {
			tr := rpcResp.GetTokenResult()
			if tr == nil {
				return nil
			}
			return &TokenResultVO{
				AccessToken:  tr.GetAccessToken(),
				TokenType:    tr.GetTokenType(),
				RefreshToken: tr.GetRefreshToken(),
				ExpiresIn:    tr.GetExpiresIn(),
				License:      tr.GetLicense(),
			}
		},
	)
	return func(w http.ResponseWriter, r *http.Request) {
		bridge(w, withLoginClientIP(r, svcCtx))
	}
}

// handleRefreshToken 代理刷新令牌请求转发至下游 AuthService gRPC。
func handleRefreshToken(svcCtx *svc.ServiceContext) http.HandlerFunc {
	type refreshReq struct {
		RefreshToken      string `json:"refresh_token"`
		RefreshTokenCamel string `json:"refreshToken"`
	}

	return HandleJSONToGRPC(
		func() any { return svcCtx.AuthClient },
		errAuthUnavailable,
		func(ctx context.Context, req *refreshReq) (*authv1.RefreshTokenRequest, error) {
			refreshToken := req.RefreshToken
			if refreshToken == "" {
				refreshToken = req.RefreshTokenCamel
			}
			return &authv1.RefreshTokenRequest{
				RefreshToken: refreshToken,
			}, nil
		},
		func(ctx context.Context, in *authv1.RefreshTokenRequest, opts ...grpc.CallOption) (*authv1.RefreshTokenResponse, error) {
			opts = append(opts, pkgrpc.WithoutRetry())
			return svcCtx.AuthClient.RefreshToken(ctx, in, opts...)
		},
		func(rpcResp *authv1.RefreshTokenResponse) *TokenResultVO {
			tr := rpcResp.GetTokenResult()
			if tr == nil {
				return nil
			}
			return &TokenResultVO{
				AccessToken:  tr.GetAccessToken(),
				TokenType:    tr.GetTokenType(),
				RefreshToken: tr.GetRefreshToken(),
				ExpiresIn:    tr.GetExpiresIn(),
				License:      tr.GetLicense(),
			}
		},
	)
}

// handleValidateToken 代理当前令牌用户信息查询。
func handleValidateToken(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		claims := pkgmiddleware.FromClaims(ctx)
		if claims == nil {
			response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.Unauthorized, "未通过身份认证"))
			return
		}
		response.ResultResponse(ctx, w, claims, nil)
	}
}

// handleGetLoginChallenge 代理查询 Ory Hydra 登录挑战请求。
func handleGetLoginChallenge(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return HandleQueryToGRPC(
		func() any { return svcCtx.AuthClient },
		errAuthUnavailable,
		func(r *http.Request) (*authv1.GetLoginChallengeRequest, error) {
			ch := strings.TrimSpace(r.URL.Query().Get("login_challenge"))
			if ch == "" {
				ch = strings.TrimSpace(r.URL.Query().Get("loginChallenge"))
			}
			return &authv1.GetLoginChallengeRequest{LoginChallenge: ch}, nil
		},
		func(ctx context.Context, in *authv1.GetLoginChallengeRequest, opts ...grpc.CallOption) (*authv1.GetLoginChallengeResponse, error) {
			return svcCtx.AuthClient.GetLoginChallenge(ctx, in, opts...)
		},
		func(rpcResp *authv1.GetLoginChallengeResponse) map[string]any {
			return map[string]any{
				"challenge":   rpcResp.GetChallenge(),
				"skip":        rpcResp.GetSkip(),
				"subject":     rpcResp.GetSubject(),
				"client_id":   rpcResp.GetClientId(),
				"redirect_to": rpcResp.GetRedirectTo(),
			}
		},
	)
}

// handleAcceptLoginChallenge 代理提交凭据并接受 Ory Hydra 登录挑战请求。
func handleAcceptLoginChallenge(svcCtx *svc.ServiceContext) http.HandlerFunc {
	type acceptLoginReq struct {
		LoginChallenge      string `json:"login_challenge"`
		LoginChallengeCamel string `json:"loginChallenge"`
		TenantID            string `json:"tenant_id"`
		TenantIDCamel       string `json:"tenantId"`
		Account             string `json:"account"`
		Password            string `json:"password"`
		CaptchaKey          string `json:"captcha_key"`
		CaptchaKeyCamel     string `json:"captchaKey"`
		CaptchaCode         string `json:"captcha_code"`
		CaptchaCodeCamel    string `json:"captchaCode"`
		Remember            bool   `json:"remember"`
		RememberFor         int64  `json:"remember_for"`
		Transaction         string `json:"transaction"`
		EmailCode           string `json:"emailCode"`
		EmailCodeSnake      string `json:"email_code"`
	}
	type queryChallengeKey struct{}
	bridge := HandleJSONToGRPC(func() any { return svcCtx.AuthClient }, errAuthUnavailable,
		func(ctx context.Context, req *acceptLoginReq) (*authv1.AcceptLoginChallengeRequest, error) {
			ch := req.LoginChallenge
			if ch == "" {
				ch = req.LoginChallengeCamel
			}
			if ch == "" {
				ch, _ = ctx.Value(queryChallengeKey{}).(string)
			}
			tenantID := req.TenantID
			if tenantID == "" {
				tenantID = req.TenantIDCamel
			}
			if tenantID == "" {
				tenantID = tenant.FromTenant(ctx)
			}
			key := req.CaptchaKey
			if key == "" {
				key = req.CaptchaKeyCamel
			}
			code := req.CaptchaCode
			if code == "" {
				code = req.CaptchaCodeCamel
			}
			return &authv1.AcceptLoginChallengeRequest{LoginChallenge: ch, TenantId: tenantID, Account: req.Account, Password: req.Password, CaptchaKey: key, CaptchaCode: code, Remember: req.Remember, RememberFor: req.RememberFor, Transaction: req.Transaction, EmailCode: firstEmailCode(req.EmailCode, req.EmailCodeSnake)}, nil
		}, func(ctx context.Context, in *authv1.AcceptLoginChallengeRequest, opts ...grpc.CallOption) (*authv1.AcceptLoginChallengeResponse, error) {
			opts = append(opts, pkgrpc.WithoutRetry())
			return svcCtx.AuthClient.AcceptLoginChallenge(ctx, in, opts...)
		}, func(in *authv1.AcceptLoginChallengeResponse) map[string]string {
			return map[string]string{"redirect_to": in.RedirectTo}
		})
	return func(w http.ResponseWriter, r *http.Request) {
		r = withLoginClientIP(r, svcCtx)
		bridge(w, r.WithContext(context.WithValue(r.Context(), queryChallengeKey{}, r.URL.Query().Get("login_challenge"))))
	}
}

// handleAcceptLogoutChallenge 代理接受 Ory Hydra 登出挑战请求或主动吊销当前 JWT 令牌。
func handleAcceptLogoutChallenge(svcCtx *svc.ServiceContext) http.HandlerFunc {
	type acceptLogoutReq struct {
		LogoutChallenge      string `json:"logout_challenge"`
		LogoutChallengeCamel string `json:"logoutChallenge"`
		AccessToken          string `json:"access_token"`
		AccessTokenCamel     string `json:"accessToken"`
		RefreshToken         string `json:"refresh_token"`
		RefreshTokenCamel    string `json:"refreshToken"`
	}
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		var req acceptLogoutReq
		if r.Body != nil {
			_ = json.NewDecoder(r.Body).Decode(&req)
		}
		ch := strings.TrimSpace(req.LogoutChallenge)
		if ch == "" {
			ch = strings.TrimSpace(req.LogoutChallengeCamel)
		}
		if ch == "" {
			ch = strings.TrimSpace(r.URL.Query().Get("logout_challenge"))
		}
		if ch == "" {
			ch = strings.TrimSpace(r.URL.Query().Get("logoutChallenge"))
		}

		accessToken := strings.TrimSpace(req.AccessToken)
		if accessToken == "" {
			accessToken = strings.TrimSpace(req.AccessTokenCamel)
		}
		if accessToken == "" {
			accessToken = strings.TrimSpace(r.Header.Get(pkgmiddleware.HeaderBladeAuth))
		}
		if accessToken == "" {
			accessToken = strings.TrimSpace(r.Header.Get(pkgmiddleware.HeaderAuthorization))
		}

		refreshToken := strings.TrimSpace(req.RefreshToken)
		if refreshToken == "" {
			refreshToken = strings.TrimSpace(req.RefreshTokenCamel)
		}

		revoked := false
		if accessToken != "" {
			var (
				claims *jwt.BladeClaims
				err    error
			)
			if svcCtx != nil && svcCtx.TokenValidator != nil {
				claims, err = svcCtx.TokenValidator.ValidateToken(ctx, accessToken)
			} else if svcCtx != nil && svcCtx.JWTHandler != nil {
				claims, err = svcCtx.JWTHandler.ParseTokenCtx(ctx, accessToken)
			} else {
				err = jwt.ErrTokenInvalid
			}
			if err == nil {
				if rErr := jwt.RevokeTokenWithClaims(ctx, accessToken, claims); rErr == nil {
					revoked = true
					publishSessionRevoked(ctx, svcCtx, claims, accessToken, "logout")
				}
			} else if errors.Is(err, jwt.ErrTokenRevoked) {
				revoked = true
			}
		}

		if refreshToken != "" && svcCtx != nil && svcCtx.JWTHandler != nil {
			if err := svcCtx.JWTHandler.RevokeRefreshToken(ctx, refreshToken); err == nil || errors.Is(err, jwt.ErrTokenRevoked) {
				revoked = true
			}
		}

		if ch == "" {
			if revoked {
				response.ResultResponse(ctx, w, map[string]any{
					"revoked": true,
				}, nil)
				return
			}
			response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.RequestParamError, "logout_challenge 或认证令牌不能为空"))
			return
		}

		if svcCtx.AuthClient == nil {
			response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.ServerCommonError, errAuthUnavailable))
			return
		}

		rpcResp, err := svcCtx.AuthClient.AcceptLogoutChallenge(ctx, &authv1.AcceptLogoutChallengeRequest{
			LogoutChallenge: ch,
		})
		if err != nil {
			response.ResultResponse(ctx, w, nil, err)
			return
		}
		respData := map[string]any{
			"redirect_to": rpcResp.GetRedirectTo(),
		}
		if revoked {
			respData["revoked"] = true
		}
		response.ResultResponse(ctx, w, respData, nil)
	}
}

// handleGetRegisterConfig 代理查询受控自助注册配置请求。
func handleGetRegisterConfig(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return HandleQueryToGRPC(
		func() any { return svcCtx.AuthClient },
		errAuthUnavailable,
		func(r *http.Request) (*authv1.GetRegisterConfigRequest, error) {
			tenantID := strings.TrimSpace(r.URL.Query().Get("tenantId"))
			if tenantID == "" {
				tenantID = strings.TrimSpace(r.URL.Query().Get("tenant_id"))
			}
			if tenantID == "" {
				tenantID = tenant.FromTenant(r.Context())
			}
			return &authv1.GetRegisterConfigRequest{TenantId: tenantID}, nil
		},
		func(ctx context.Context, in *authv1.GetRegisterConfigRequest, opts ...grpc.CallOption) (*authv1.GetRegisterConfigResponse, error) {
			return svcCtx.AuthClient.GetRegisterConfig(ctx, in, opts...)
		},
		func(rpcResp *authv1.GetRegisterConfigResponse) *RegisterConfigVO {
			return &RegisterConfigVO{
				Enabled:           rpcResp.GetEnabled(),
				DefaultTenantID:   rpcResp.GetDefaultTenantId(),
				CaptchaEnabled:    rpcResp.GetCaptchaEnabled(),
				AccountMinLength:  rpcResp.GetAccountMinLength(),
				AccountMaxLength:  rpcResp.GetAccountMaxLength(),
				PasswordMinLength: rpcResp.GetPasswordMinLength(),
				PasswordMaxLength: rpcResp.GetPasswordMaxLength(),
			}
		},
	)
}

// handleRegister 代理访客受控自助注册请求。
func handleRegister(svcCtx *svc.ServiceContext) http.HandlerFunc {
	type registerReq struct {
		Email                string `json:"email"`
		EmailCode            string `json:"email_code"`
		EmailCodeCamel       string `json:"emailCode"`
		Transaction          string `json:"transaction"`
		TenantID             string `json:"tenant_id"`
		TenantIDCamel        string `json:"tenantId"`
		Account              string `json:"account"`
		Name                 string `json:"name"`
		Password             string `json:"password"`
		ConfirmPassword      string `json:"confirm_password"`
		ConfirmPasswordCamel string `json:"confirmPassword"`
		CaptchaKey           string `json:"captcha_key"`
		CaptchaKeyCamel      string `json:"captchaKey"`
		CaptchaCode          string `json:"captcha_code"`
		CaptchaCodeCamel     string `json:"captchaCode"`
	}
	return HandleJSONToGRPC(
		func() any { return svcCtx.AuthClient },
		errAuthUnavailable,
		func(ctx context.Context, req *registerReq) (*authv1.RegisterRequest, error) {
			tenantID := strings.TrimSpace(req.TenantID)
			if tenantID == "" {
				tenantID = strings.TrimSpace(req.TenantIDCamel)
			}
			if tenantID == "" {
				tenantID = tenant.FromTenant(ctx)
			}
			confirmPwd := req.ConfirmPassword
			if confirmPwd == "" {
				confirmPwd = req.ConfirmPasswordCamel
			}
			captchaKey := strings.TrimSpace(req.CaptchaKey)
			if captchaKey == "" {
				captchaKey = strings.TrimSpace(req.CaptchaKeyCamel)
			}
			captchaCode := strings.TrimSpace(req.CaptchaCode)
			if captchaCode == "" {
				captchaCode = strings.TrimSpace(req.CaptchaCodeCamel)
			}
			return &authv1.RegisterRequest{
				Email: req.Email, EmailCode: firstEmailCode(req.EmailCodeCamel, req.EmailCode), Transaction: req.Transaction,
				TenantId:        tenantID,
				Account:         strings.TrimSpace(req.Account),
				Name:            strings.TrimSpace(req.Name),
				Password:        req.Password,
				ConfirmPassword: confirmPwd,
				CaptchaKey:      captchaKey,
				CaptchaCode:     captchaCode,
			}, nil
		},
		func(ctx context.Context, in *authv1.RegisterRequest, opts ...grpc.CallOption) (*authv1.RegisterResponse, error) {
			opts = append(opts, pkgrpc.WithoutRetry())
			return svcCtx.AuthClient.Register(ctx, in, opts...)
		},
		func(rpcResp *authv1.RegisterResponse) *RegisterResultVO {
			return &RegisterResultVO{
				TenantID:   rpcResp.GetTenantId(),
				Account:    rpcResp.GetAccount(),
				NextAction: rpcResp.GetNextAction(),
			}
		},
	)
}

func firstEmailCode(camel, snake string) string {
	if camel != "" {
		return camel
	}
	return snake
}
