// Package logic 实现认证微服务的具体业务逻辑。
package logic

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/auth/internal/hydra"
	"github.com/go-blade/services/auth/internal/model"
	"github.com/go-blade/services/auth/internal/svc"
	"github.com/go-blade/services/auth/internal/types"
)

// HydraLogic Ory Hydra OAuth 2.1 Challenge 协同业务逻辑处理器。
type HydraLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

// NewHydraLogic 构造 HydraLogic 实例。
func NewHydraLogic(ctx context.Context, svcCtx *svc.ServiceContext) *HydraLogic {
	return &HydraLogic{
		ctx:    ctx,
		svcCtx: svcCtx,
	}
}

func (l *HydraLogic) ensureHydraClient() (hydra.AdminClient, error) {
	if l.svcCtx == nil || l.svcCtx.HydraClient == nil {
		logger.Component("auth.hydra").Error(l.ctx, "hydra client not initialized",
			logger.Event("auth.hydra.client.uninitialized"),
		)
		return nil, xerr.NewErrMsg("Hydra 认证基础设施未配置或未就绪")
	}
	return l.svcCtx.HydraClient, nil
}

// GetLoginChallenge 查询 Hydra Login Request；若 skip 为 true，则直接调用 AcceptLoginRequest 并返回 redirect_to。
func (l *HydraLogic) GetLoginChallenge(req *types.GetLoginChallengeReq) (*types.GetLoginChallengeResp, error) {
	if req == nil {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "请求参数不能为空")
	}
	req.Normalize()
	challenge := strings.TrimSpace(req.LoginChallenge)
	if challenge == "" {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "login_challenge 不能为空")
	}

	cli, err := l.ensureHydraClient()
	if err != nil {
		return nil, err
	}

	loginReq, err := cli.GetLoginRequest(l.ctx, challenge)
	if err != nil {
		logger.Component("auth.hydra").Error(l.ctx, "get hydra login request failed",
			logger.Event("auth.hydra.login.get.failed"),
			logger.Err(err),
		)
		return nil, xerr.NewErrMsg("查询 Hydra 登录挑战失败")
	}

	resp := &types.GetLoginChallengeResp{
		Challenge: loginReq.Challenge,
		Skip:      loginReq.Skip,
		Subject:   loginReq.Subject,
		ClientID:  loginReq.Client.ClientID,
	}
	if resp.Challenge == "" {
		resp.Challenge = challenge
	}

	if l.svcCtx.Config.Auth.PasswordEmailRequired {
		// 新策略下记住的旧会话仍须完成本次联合认证。
		resp.Skip = false
		resp.Subject = ""
	}
	if loginReq.Skip && !l.svcCtx.Config.Auth.PasswordEmailRequired {
		current := l.loadClaimsMapBySubject(loginReq.Subject)
		if len(current) == 0 {
			return nil, xerr.NewCodeError(xerr.Unauthorized, "登录会话已失效，请重新认证")
		}
		acceptBody := hydra.AcceptLoginBody{
			Subject: loginReq.Subject,
			Context: current,
		}
		redirectResp, err := cli.AcceptLoginRequest(l.ctx, challenge, acceptBody)
		if err != nil {
			logger.Component("auth.hydra").Error(l.ctx, "accept hydra login request on skip failed",
				logger.Event("auth.hydra.login.skip_accept.failed"),
				logger.Err(err),
			)
			return nil, xerr.NewErrMsg("接受 Hydra 免密登录挑战失败")
		}
		resp.RedirectTo = redirectResp.RedirectTo
	}

	return resp, nil
}

const maxHydraRememberForSeconds int64 = 86400

func validateHydraRemember(remember bool, rememberFor int64) (bool, int64, error) {
	if rememberFor < 0 || rememberFor > maxHydraRememberForSeconds {
		return false, 0, xerr.NewCodeError(xerr.RequestParamError, "记住时长必须在 1 至 86400 秒之间")
	}
	if !remember {
		return false, 0, nil
	}
	if rememberFor <= 0 {
		return false, 0, xerr.NewCodeError(xerr.RequestParamError, "启用记住会话时记住时长必须大于 0 且不超过 86400 秒")
	}
	return true, rememberFor, nil
}

// AcceptLoginChallenge 校验验证码、多租户用户状态与密码，通过后将 BladeClaims 写入 Hydra AcceptLogin 的 context 并返回 redirect_to。
func (l *HydraLogic) AcceptLoginChallenge(req *types.AcceptLoginChallengeReq) (*types.ChallengeRedirectResp, error) {
	if req == nil {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "请求参数不能为空")
	}
	req.Normalize()
	challenge := strings.TrimSpace(req.LoginChallenge)
	if challenge == "" {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "login_challenge 不能为空")
	}
	remember, rememberFor, err := validateHydraRemember(req.Remember, req.RememberFor)
	if err != nil {
		return nil, err
	}
	if l.svcCtx != nil && l.svcCtx.Config.Auth.PasswordEmailRequired {
		remember = false
		rememberFor = 0
	}

	cli, err := l.ensureHydraClient()
	if err != nil {
		return nil, err
	}

	// 各登录入口共用租户、账号与密码校验规则。
	tokenLogic := NewTokenLogic(l.ctx, l.svcCtx)
	verify := tokenLogic.VerifyCredentials
	if l.svcCtx.Config.Auth.PasswordEmailRequired {
		if _, err := cli.GetLoginRequest(l.ctx, challenge); err != nil {
			return nil, xerr.NewCodeError(xerr.Unauthorized, "登录挑战已失效")
		}
		verify = func(in *types.TokenReq) (*jwt.TokenPayload, *model.User, error) {
			ctx := l.ctx
			if in.TenantID != "" {
				ctx = tenant.WithTenant(ctx, in.TenantID)
			}
			return NewEmailLogic(l.svcCtx).verifyLogin(ctx, in, challenge)
		}
	}
	payload, user, err := verify(&types.TokenReq{
		TenantID:    req.TenantID,
		Account:     req.Account,
		Password:    req.Password,
		CaptchaKey:  req.CaptchaKey,
		CaptchaCode: req.CaptchaCode,
		Transaction: req.Transaction, EmailCode: req.EmailCode,
	})
	if err != nil {
		return nil, err
	}

	subject := fmt.Sprintf("%s:%d", payload.TenantID, user.ID.Int64())
	claimsContext := buildClaimsMap(payload)

	redirectResp, err := cli.AcceptLoginRequest(l.ctx, challenge, hydra.AcceptLoginBody{
		Subject:     subject,
		Remember:    remember,
		RememberFor: rememberFor,
		Context:     claimsContext,
	})
	if err != nil {
		logger.Component("auth.hydra").Error(l.ctx, "accept hydra login request failed",
			logger.Event("auth.hydra.login.accept.failed"),
			logger.Err(err),
		)
		return nil, xerr.NewErrMsg("确认 Hydra 登录挑战失败")
	}

	return &types.ChallengeRedirectResp{
		RedirectTo: redirectResp.RedirectTo,
	}, nil
}

// AcceptConsentChallenge 查询 Hydra Consent Request 获取 subject 与 context（或回查数据库），构造完整 BladeClaims 注入 session.access_token 与 session.id_token。
func (l *HydraLogic) AcceptConsentChallenge(req *types.AcceptConsentChallengeReq) (*types.ChallengeRedirectResp, error) {
	if req == nil {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "请求参数不能为空")
	}
	req.Normalize()
	challenge := strings.TrimSpace(req.ConsentChallenge)
	if challenge == "" {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "consent_challenge 不能为空")
	}

	cli, err := l.ensureHydraClient()
	if err != nil {
		return nil, err
	}

	consentReq, err := cli.GetConsentRequest(l.ctx, challenge)
	if err != nil {
		logger.Component("auth.hydra").Error(l.ctx, "get hydra consent request failed",
			logger.Event("auth.hydra.consent.get.failed"),
			logger.Err(err),
		)
		return nil, xerr.NewErrMsg("查询 Hydra 授权挑战失败")
	}
	if req.Reject {
		rejector, ok := cli.(interface {
			RejectConsentRequest(context.Context, string) (*hydra.RedirectResponse, error)
		})
		if !ok {
			return nil, xerr.NewErrMsg("授权取消能力未就绪")
		}
		redirect, err := rejector.RejectConsentRequest(l.ctx, challenge)
		if err != nil {
			return nil, xerr.NewErrMsg("取消授权失败")
		}
		return &types.ChallengeRedirectResp{RedirectTo: redirect.RedirectTo}, nil
	}

	// 授权时重读账号与角色，禁止冻结账号或旧 Context 恢复权限。
	claimsMap := l.loadClaimsMapBySubject(consentReq.Subject)
	if len(claimsMap) == 0 {
		return nil, xerr.NewCodeError(xerr.Unauthorized, "授权会话已失效，请重新登录")
	}

	grantScope := req.GrantScope
	if len(grantScope) == 0 {
		grantScope = consentReq.RequestedScope
	}
	allowed := make(map[string]bool, len(consentReq.RequestedScope))
	for _, scope := range consentReq.RequestedScope {
		allowed[scope] = true
	}
	for _, scope := range grantScope {
		if !allowed[scope] {
			return nil, xerr.NewCodeError(xerr.RequestParamError, "授权范围超出原始请求")
		}
	}
	remember, rememberFor, err := validateHydraRemember(req.Remember, req.RememberFor)
	if err != nil {
		return nil, err
	}

	accessTokenClaims := make(map[string]any, len(claimsMap)+1)
	idTokenClaims := make(map[string]any, len(claimsMap))
	for k, v := range claimsMap {
		accessTokenClaims[k] = v
		idTokenClaims[k] = v
	}
	accessTokenClaims["category"] = jwt.TokenTypeAccess

	redirectResp, err := cli.AcceptConsentRequest(l.ctx, challenge, hydra.AcceptConsentBody{
		GrantScope:               grantScope,
		GrantAccessTokenAudience: consentReq.RequestedAccessTokenAudience,
		Remember:                 remember,
		RememberFor:              rememberFor,
		Session: &hydra.ConsentSession{
			AccessToken: accessTokenClaims,
			IDToken:     idTokenClaims,
		},
	})
	if err != nil {
		logger.Component("auth.hydra").Error(l.ctx, "accept hydra consent request failed",
			logger.Event("auth.hydra.consent.accept.failed"),
			logger.Err(err),
		)
		return nil, xerr.NewErrMsg("确认 Hydra 授权挑战失败")
	}

	return &types.ChallengeRedirectResp{
		RedirectTo: redirectResp.RedirectTo,
	}, nil
}

// AcceptLogoutChallenge 接受 Hydra 登出挑战或执行本地 JWT 令牌黑名单吊销。
func (l *HydraLogic) AcceptLogoutChallenge(req *types.AcceptLogoutChallengeReq) (*types.ChallengeRedirectResp, error) {
	if req == nil {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "请求参数不能为空")
	}
	req.Normalize()
	challenge := strings.TrimSpace(req.LogoutChallenge)
	accessToken := strings.TrimSpace(req.AccessToken)
	refreshToken := strings.TrimSpace(req.RefreshToken)

	revoked := false
	if accessToken != "" {
		var (
			claims *jwt.BladeClaims
			err    error
		)
		if l.svcCtx != nil && l.svcCtx.TokenValidator != nil {
			claims, err = l.svcCtx.TokenValidator.ValidateToken(l.ctx, accessToken)
		} else if l.svcCtx != nil && l.svcCtx.JWTHandler != nil {
			claims, err = l.svcCtx.JWTHandler.ParseTokenCtx(l.ctx, accessToken)
		} else {
			err = jwt.ErrTokenInvalid
		}
		if err == nil {
			if rErr := jwt.RevokeTokenWithClaims(l.ctx, accessToken, claims); rErr == nil {
				revoked = true
			}
		} else if errors.Is(err, jwt.ErrTokenRevoked) {
			revoked = true
		}
	}
	if refreshToken != "" && l.svcCtx != nil && l.svcCtx.JWTHandler != nil {
		if err := l.svcCtx.JWTHandler.RevokeRefreshToken(l.ctx, refreshToken); err == nil || errors.Is(err, jwt.ErrTokenRevoked) {
			revoked = true
		}
	}

	if challenge == "" {
		if revoked {
			return &types.ChallengeRedirectResp{
				Revoked: true,
			}, nil
		}
		return nil, xerr.NewCodeError(xerr.RequestParamError, "logout_challenge 或认证令牌不能为空")
	}

	cli, err := l.ensureHydraClient()
	if err != nil {
		return nil, err
	}

	redirectResp, err := cli.AcceptLogoutRequest(l.ctx, challenge)
	if err != nil {
		logger.Component("auth.hydra").Error(l.ctx, "accept hydra logout request failed",
			logger.Event("auth.hydra.logout.accept.failed"),
			logger.Err(err),
		)
		return nil, xerr.NewErrMsg("确认 Hydra 登出挑战失败")
	}

	return &types.ChallengeRedirectResp{
		RedirectTo: redirectResp.RedirectTo,
		Revoked:    revoked,
	}, nil
}

func buildClaimsMap(payload *jwt.TokenPayload) map[string]any {
	return map[string]any{
		"tenant_id": payload.TenantID,
		"user_id":   strconv.FormatInt(payload.UserID, 10),
		"dept_id":   strconv.FormatInt(payload.DeptID, 10),
		"role_id":   payload.RoleID,
		"role_name": payload.RoleName,
		"account":   payload.Account,
		"user_name": payload.UserName,
		"nick_name": payload.NickName,
	}
}

func (l *HydraLogic) loadClaimsMapBySubject(subject string) map[string]any {
	if l.svcCtx == nil || l.svcCtx.DB == nil {
		return nil
	}
	tenantID, userID, ok := parseSubject(subject, l.ctx)
	if !ok {
		return nil
	}

	dbCtx := tenant.WithTenant(l.ctx, tenantID)
	var user model.User
	if err := l.svcCtx.DB.WithContext(dbCtx).Where("id = ? AND is_deleted = 0", userID).First(&user).Error; err != nil {
		return nil
	}
	tokenLogic := NewTokenLogic(l.ctx, l.svcCtx)
	if user.Status != 1 {
		return nil
	}
	roleName, err := tokenLogic.resolveRoleName(dbCtx, user)
	if err != nil {
		return nil
	}

	return buildClaimsMap(&jwt.TokenPayload{
		TenantID: user.TenantID,
		UserID:   user.ID.Int64(),
		DeptID:   user.DeptID.Int64(),
		RoleID:   user.RoleID,
		RoleName: roleName,
		Account:  user.Account,
		UserName: user.Name,
		NickName: user.RealName,
	})
}

func parseSubject(subject string, ctx context.Context) (string, int64, bool) {
	subject = strings.TrimSpace(subject)
	if subject == "" {
		return "", 0, false
	}
	if idx := strings.IndexByte(subject, ':'); idx > 0 {
		tID := strings.TrimSpace(subject[:idx])
		uStr := strings.TrimSpace(subject[idx+1:])
		if uid, err := strconv.ParseInt(uStr, 10, 64); err == nil && uid > 0 {
			if tID == "" {
				tID = tenant.FromTenant(ctx)
			}
			return tID, uid, true
		}
	}
	if uid, err := strconv.ParseInt(subject, 10, 64); err == nil && uid > 0 {
		return tenant.FromTenant(ctx), uid, true
	}
	return "", 0, false
}
