// Package handler 验证浏览器会话公开传输边界。
package handler

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
)

type browserClient struct {
	authv1.AuthServiceClient
	remembered bool
	calls      int
	credential string
}

func (c *browserClient) LoginBrowserSession(ctx context.Context, r *authv1.BrowserSessionLoginRequest, _ ...grpc.CallOption) (*authv1.BrowserSessionResponse, error) {
	c.calls++
	c.remembered = r.RememberLogin
	return c.result(), nil
}
func (c *browserClient) RefreshBrowserSession(ctx context.Context, r *authv1.BrowserSessionCredentialRequest, _ ...grpc.CallOption) (*authv1.BrowserSessionResponse, error) {
	c.calls++
	c.credential = r.Credential
	return c.result(), nil
}
func (c *browserClient) LogoutBrowserSession(ctx context.Context, r *authv1.BrowserSessionCredentialRequest, _ ...grpc.CallOption) (*authv1.BrowserSessionLogoutResponse, error) {
	c.calls++
	c.credential = r.Credential
	return &authv1.BrowserSessionLogoutResponse{Revoked: true}, nil
}
func (c *browserClient) result() *authv1.BrowserSessionResponse {
	return &authv1.BrowserSessionResponse{Credential: "private-server-credential", AccessToken: "short-access", SessionId: "public-id", TenantId: "100001", Remembered: c.remembered, AbsoluteExpiresAt: time.Now().Add(41 * time.Second).Unix(), ExpiresIn: 41}
}

func gatewayBrowserPolicy() browserSessionPolicy {
	return browserSessionPolicy{config: config.Config{CORSAllowedOrigins: []string{"https://app.example.test"}, BrowserSession: config.BrowserSessionConfig{Enabled: true, CSRFSecret: strings.Repeat("s", 32)}}}
}

func csrfRequest(p browserSessionPolicy, path string) *http.Request {
	r := httptest.NewRequest("POST", path, strings.NewReader(`{"rememberLogin":true}`))
	r.Header.Set("Origin", "https://app.example.test")
	r.Header.Set("Content-Type", "application/json")
	r.AddCookie(p.cookie(p.cookieName()+"-csrf", strings.Repeat("a", 64), 0))
	r.Header.Set("X-CSRF-Token", p.csrf(r, strings.Repeat("a", 64)))
	return r
}

// TestBrowserCookieSecurityAndNoJSONCredential 验证持久 Cookie 使用剩余期限，普通 Cookie 不持久化，JSON 无长期凭据。
func TestBrowserCookieSecurityAndNoJSONCredential(t *testing.T) {
	p := gatewayBrowserPolicy()
	client := &browserClient{}
	s := &svc.ServiceContext{AuthClient: client}
	for _, remember := range []bool{true, false} {
		r := csrfRequest(p, "/blade-auth/session/login")
		if !remember {
			r.Body = io.NopCloser(strings.NewReader(`{}`))
		}
		w := httptest.NewRecorder()
		p.protect(handleBrowserSessionLogin(s, p), true)(w, r)
		require.NotContains(t, w.Body.String(), "private-server-credential")
		require.NotContains(t, w.Body.String(), "refresh_token")
		require.Contains(t, w.Body.String(), "short-access")
		require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
		cookies := w.Result().Cookies()
		require.Len(t, cookies, 1)
		c := cookies[0]
		require.Equal(t, "__Host-blade-session", c.Name)
		require.True(t, c.HttpOnly)
		require.True(t, c.Secure)
		require.Equal(t, http.SameSiteLaxMode, c.SameSite)
		require.Equal(t, "/", c.Path)
		require.Empty(t, c.Domain)
		if remember {
			require.Positive(t, c.MaxAge)
			require.LessOrEqual(t, c.MaxAge, 41)
		} else {
			require.Zero(t, c.MaxAge)
			require.True(t, c.Expires.IsZero())
		}
	}
}

// TestBrowserSessionCSRFAndSource 验证错误来源、缺少 CSRF、会话 Cookie 改变和跨站表单均不会调用 Auth。
func TestBrowserSessionCSRFAndSource(t *testing.T) {
	p := gatewayBrowserPolicy()
	client := &browserClient{}
	s := &svc.ServiceContext{AuthClient: client}
	for _, scenario := range []string{"origin", "csrf", "cookie", "form"} {
		t.Run(scenario, func(t *testing.T) {
			r := csrfRequest(p, "/blade-auth/session/refresh")
			switch scenario {
			case "origin":
				r.Header.Set("Origin", "https://evil.example.test")
			case "csrf":
				r.Header.Del("X-CSRF-Token")
			case "cookie":
				r.AddCookie(p.cookie(p.cookieName(), "changed", 0))
			case "form":
				r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			}
			w := httptest.NewRecorder()
			p.protect(handleBrowserSessionCredential(s, p, false), true)(w, r)
			require.Zero(t, client.calls)
			require.NotContains(t, w.Body.String(), "short-access")
		})
	}
}

// TestBrowserSessionCSRFInitializationAndLogout 验证重启后可受控获取 CSRF，过期访问令牌仍能凭 Cookie 退出。
func TestBrowserSessionCSRFInitializationAndLogout(t *testing.T) {
	p := gatewayBrowserPolicy()
	client := &browserClient{}
	s := &svc.ServiceContext{Config: p.config, AuthClient: client}
	server := rest.MustNewServer(rest.RestConf{Host: "127.0.0.1", Port: 0})
	t.Cleanup(server.Stop)
	RegisterHandlers(server, s)
	r := httptest.NewRequest("GET", "/blade-auth/session/csrf", nil)
	r.Header.Set("Referer", "https://app.example.test/login")
	r.AddCookie(p.cookie(p.cookieName(), "existing", 0))
	w := httptest.NewRecorder()
	server.ServeHTTP(w, r)
	var result struct {
		Data struct {
			CSRFToken string `json:"csrfToken"`
		}
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
	require.Len(t, result.Data.CSRFToken, 64)
	r = httptest.NewRequest("POST", "/blade-auth/session/logout", strings.NewReader(`{}`))
	r.Header.Set("Origin", "https://app.example.test")
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("X-CSRF-Token", result.Data.CSRFToken)
	r.AddCookie(p.cookie(p.cookieName(), "existing", 0))
	r.AddCookie(w.Result().Cookies()[0])
	w = httptest.NewRecorder()
	server.ServeHTTP(w, r)
	require.Equal(t, "existing", client.credential)
	require.Contains(t, w.Body.String(), `"revoked":true`)
	for _, c := range w.Result().Cookies() {
		require.Equal(t, -1, c.MaxAge)
		require.True(t, c.Secure)
		require.True(t, c.HttpOnly)
	}
}
