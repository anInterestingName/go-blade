// Package handler 提供受来源和 CSRF 双重保护的浏览器会话入口。
package handler

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"mime"
	"net/http"
	"net/url"
	"time"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/response"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/go-blade/services/gateway/internal/svc"
	"google.golang.org/grpc"
)

type browserSessionPolicy struct{ config config.Config }

func (p browserSessionPolicy) enabled() bool {
	c := p.config.BrowserSession
	if !c.Enabled || len(c.CSRFSecret) < 32 || len(p.config.CORSAllowedOrigins) == 0 {
		return false
	}
	for _, raw := range p.config.CORSAllowedOrigins {
		u, err := url.Parse(raw)
		if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "" || raw != u.Scheme+"://"+u.Host {
			return false
		}
		if c.Development {
			if u.Scheme != "http" || (u.Hostname() != "localhost" && u.Hostname() != "127.0.0.1" && u.Hostname() != "::1") {
				return false
			}
		} else if u.Scheme != "https" {
			return false
		}
	}
	return true
}

func (p browserSessionPolicy) cookieName() string {
	if p.config.BrowserSession.Development {
		return "blade-session-dev"
	}
	return "__Host-blade-session"
}

func (p browserSessionPolicy) cookie(name, value string, maxAge int) *http.Cookie {
	return &http.Cookie{Name: name, Value: value, Path: "/", HttpOnly: true, Secure: !p.config.BrowserSession.Development, SameSite: http.SameSiteLaxMode, MaxAge: maxAge}
}

func cookieValue(r *http.Request, name string) string {
	c, err := r.Cookie(name)
	if err != nil {
		return ""
	}
	return c.Value
}

func (p browserSessionPolicy) csrf(r *http.Request, seed string) string {
	h := hmac.New(sha256.New, []byte(p.config.BrowserSession.CSRFSecret))
	h.Write([]byte("blade-browser-csrf\x00" + seed + "\x00" + cookieValue(r, p.cookieName())))
	return hex.EncodeToString(h.Sum(nil))
}

func (p browserSessionPolicy) sourceAllowed(r *http.Request) bool {
	origin := r.Header.Get("Origin")
	if origin == "" {
		if u, err := url.Parse(r.Referer()); err == nil && u.Host != "" {
			origin = u.Scheme + "://" + u.Host
		}
	}
	for _, allowed := range p.config.CORSAllowedOrigins {
		if allowed == origin {
			return true
		}
	}
	return false
}

func (p browserSessionPolicy) protect(next http.HandlerFunc, csrf bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		r.Body = http.MaxBytesReader(w, r.Body, 16<<10)
		if !p.enabled() {
			response.ResultResponse(r.Context(), w, nil, xerr.NewCodeError(xerr.Forbidden, "浏览器会话不可用，请检查来源与 HTTPS 配置"))
			return
		}
		if !p.sourceAllowed(r) {
			response.ResultResponse(r.Context(), w, nil, xerr.NewCodeError(xerr.Forbidden, "请求来源不被允许"))
			return
		}
		if csrf {
			seed := cookieValue(r, p.cookieName()+"-csrf")
			if len(seed) != 64 || !hmac.Equal([]byte(p.csrf(r, seed)), []byte(r.Header.Get("X-CSRF-Token"))) {
				response.ResultResponse(r.Context(), w, nil, xerr.NewCodeError(xerr.Forbidden, "请求校验失败，请重新获取会话状态"))
				return
			}
			mediaType, _, mediaErr := mime.ParseMediaType(r.Header.Get("Content-Type"))
			if mediaErr != nil || mediaType != "application/json" {
				response.ResultResponse(r.Context(), w, nil, xerr.NewCodeError(xerr.RequestParamError, "会话请求必须使用 JSON"))
				return
			}
		}
		next(w, r)
	}
}

func (p browserSessionPolicy) setSessionCookie(w http.ResponseWriter, _ *http.Request, out *authv1.BrowserSessionResponse) error {
	if out == nil || out.Credential == "" || out.AccessToken == "" {
		return xerr.NewErrMsg("会话响应无效")
	}
	remaining := out.AbsoluteExpiresAt - time.Now().Unix()
	if remaining <= 0 {
		return xerr.NewCodeError(xerr.TokenExpired, "会话已到期，请重新登录")
	}
	maxAge := 0
	if out.Remembered {
		maxAge = int(remaining)
	}
	http.SetCookie(w, p.cookie(p.cookieName(), out.Credential, maxAge))
	return nil
}

func handleBrowserSessionConfig(s *svc.ServiceContext) http.HandlerFunc {
	p := browserSessionPolicy{config: s.Config}
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		HandleQueryToGRPC(func() any { return s.AuthClient }, errAuthUnavailable, func(_ *http.Request) (*authv1.BrowserSessionConfigRequest, error) {
			return &authv1.BrowserSessionConfigRequest{}, nil
		}, func(ctx context.Context, in *authv1.BrowserSessionConfigRequest, opts ...grpc.CallOption) (*authv1.BrowserSessionConfigResponse, error) {
			return s.AuthClient.GetBrowserSessionConfig(ctx, in, opts...)
		}, func(out *authv1.BrowserSessionConfigResponse) browserSessionConfigVO {
			return browserSessionConfigVO{Enabled: p.enabled() && out.GetEnabled(), RememberedDays: out.GetRememberedSeconds() / 86400, OrdinarySeconds: out.GetOrdinarySeconds(), AccessSeconds: out.GetAccessSeconds()}
		})(w, r)
	}
}

func handleBrowserSessionCSRF(s *svc.ServiceContext) http.HandlerFunc {
	p := browserSessionPolicy{config: s.Config}
	return p.protect(func(w http.ResponseWriter, r *http.Request) {
		seed := make([]byte, 32)
		if _, err := rand.Read(seed); err != nil {
			response.ResultResponse(r.Context(), w, nil, xerr.NewErrMsg("会话初始化失败"))
			return
		}
		raw := hex.EncodeToString(seed)
		http.SetCookie(w, p.cookie(p.cookieName()+"-csrf", raw, 0))
		response.ResultResponse(r.Context(), w, map[string]string{"csrfToken": p.csrf(r, raw)}, nil)
	}, false)
}

func handleBrowserSessionLoginRoute(s *svc.ServiceContext) http.HandlerFunc {
	p := browserSessionPolicy{config: s.Config}
	return p.protect(handleBrowserSessionLogin(s, p), true)
}

func handleBrowserSessionRefreshRoute(s *svc.ServiceContext) http.HandlerFunc {
	p := browserSessionPolicy{config: s.Config}
	return p.protect(handleBrowserSessionCredential(s, p, false), true)
}

func handleBrowserSessionLogoutRoute(s *svc.ServiceContext) http.HandlerFunc {
	p := browserSessionPolicy{config: s.Config}
	return p.protect(handleBrowserSessionCredential(s, p, true), true)
}

func handleBrowserSessionLogin(s *svc.ServiceContext, p browserSessionPolicy) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		HandleJSONToGRPC(func() any { return s.AuthClient }, errAuthUnavailable,
			func(_ context.Context, in *browserSessionLoginVO) (*authv1.BrowserSessionLoginRequest, error) {
				return &authv1.BrowserSessionLoginRequest{RememberLogin: in.RememberLogin, Login: &authv1.LoginRequest{TenantId: in.TenantID, Account: in.Account, Password: in.Password, CaptchaKey: in.CaptchaKey, CaptchaCode: in.CaptchaCode, Transaction: in.Transaction, EmailCode: in.EmailCode}}, nil
			},
			func(ctx context.Context, in *authv1.BrowserSessionLoginRequest, opts ...grpc.CallOption) (*authv1.BrowserSessionResponse, error) {
				opts = append(opts, pkgrpc.WithoutRetry())
				if old := cookieValue(r, p.cookieName()); old != "" {
					if _, err := s.AuthClient.LogoutBrowserSession(ctx, &authv1.BrowserSessionCredentialRequest{Credential: old}, opts...); err != nil {
						return nil, err
					}
				}
				return s.AuthClient.LoginBrowserSession(ctx, in, opts...)
			}, browserSessionView, p.setSessionCookie)(w, withLoginClientIP(r, s))
	}
}

func handleBrowserSessionCredential(s *svc.ServiceContext, p browserSessionPolicy, logout bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		HandleJSONToGRPC(func() any { return s.AuthClient }, errAuthUnavailable,
			func(_ context.Context, _ *struct{}) (*authv1.BrowserSessionCredentialRequest, error) {
				return &authv1.BrowserSessionCredentialRequest{Credential: cookieValue(r, p.cookieName()), AccessToken: r.Header.Get("Blade-Auth")}, nil
			},
			func(ctx context.Context, in *authv1.BrowserSessionCredentialRequest, opts ...grpc.CallOption) (*authv1.BrowserSessionResponse, error) {
				opts = append(opts, pkgrpc.WithoutRetry())
				if logout {
					// 必须在下游 Auth 写入 Redis 吊销黑名单前预先解析 claims，
					// 否则返回后再调用 ValidateToken 会得到 (nil, ErrTokenRevoked) 导致无法发布踢线事件。
					var claims *jwt.BladeClaims
					if in.AccessToken != "" {
						if s.TokenValidator != nil {
							claims, _ = s.TokenValidator.ValidateToken(ctx, in.AccessToken)
						} else if s.JWTHandler != nil {
							claims, _ = s.JWTHandler.ParseTokenCtx(ctx, in.AccessToken)
						}
					}
					if claims == nil {
						claims = jwt.FromClaims(ctx)
					}
					if _, err := s.AuthClient.LogoutBrowserSession(ctx, in, opts...); err != nil {
						return nil, err
					}
					publishSessionRevoked(ctx, s, claims, in.AccessToken, "logout")
					http.SetCookie(w, p.cookie(p.cookieName(), "", -1))
					http.SetCookie(w, p.cookie(p.cookieName()+"-csrf", "", -1))
					return &authv1.BrowserSessionResponse{}, nil
				}
				return s.AuthClient.RefreshBrowserSession(ctx, in, opts...)
			}, func(out *authv1.BrowserSessionResponse) any {
				if logout {
					return map[string]bool{"revoked": true}
				}
				return browserSessionView(out)
			},
			func(w http.ResponseWriter, r *http.Request, out *authv1.BrowserSessionResponse) error {
				if logout {
					return nil
				}
				return p.setSessionCookie(w, r, out)
			})(w, r)
	}
}

func browserSessionView(out *authv1.BrowserSessionResponse) browserSessionVO {
	return browserSessionVO{AccessToken: out.GetAccessToken(), SessionID: out.GetSessionId(), TenantID: out.GetTenantId(), Remembered: out.GetRemembered(), AuthenticatedAt: out.GetAuthenticatedAt(), AbsoluteExpiresAt: out.GetAbsoluteExpiresAt(), ExpiresIn: out.GetExpiresIn(), SessionVersion: out.GetSessionVersion()}
}
