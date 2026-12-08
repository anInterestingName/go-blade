package middleware

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-blade/pkg/jwt"
	pkgmiddleware "github.com/go-blade/pkg/middleware"
	"github.com/stretchr/testify/require"
)

func TestDefaultBuiltinWhitelist_InfraOnly(t *testing.T) {
	require.ElementsMatch(t, []string{
		"/ping",
		"/metrics",
		"/openapi.yaml",
		"/healthz/live",
		"/healthz/ready",
	}, DefaultBuiltinWhitelist)
}

func TestGatewayAuthMiddleware_OptionalAuthDualMode(t *testing.T) {
	jh, err := jwt.NewJWTHandler("middleware-optional-auth-secret-32b!", time.Hour, time.Hour, "blade")
	require.NoError(t, err)

	mw := NewGatewayAuthMiddleware(jh, BuildGatewayWhitelist([]string{
		"/blade-resource/attach/content",
		"/blade-auth/session/logout",
	}))
	mw.UpdateOptionalAuthPaths([]string{"/blade-resource/attach/content", " /blade-resource/attach/content ", ""})
	require.Equal(t, []string{"/blade-resource/attach/content"}, mw.OptionalAuthPaths())

	handler := mw.Handle(func(w http.ResponseWriter, r *http.Request) {
		if claims := pkgmiddleware.FromClaims(r.Context()); claims != nil {
			w.Header().Set("X-User-ID", claims.Account)
		}
		w.WriteHeader(http.StatusOK)
	})

	// 1. 可选鉴权路径无请求头时按白名单放行（匿名签名读取）。
	wAnon := httptest.NewRecorder()
	handler(wAnon, httptest.NewRequest(http.MethodGet, "/blade-resource/attach/content?key=a", nil))
	require.Equal(t, http.StatusOK, wAnon.Code)
	require.Empty(t, wAnon.Header().Get("X-User-ID"))

	// 2. 可选鉴权路径携带无效令牌时必须拒绝 401。
	reqBad := httptest.NewRequest(http.MethodGet, "/blade-resource/attach/content?key=a", nil)
	reqBad.Header.Set("Blade-Auth", "bearer invalid.jwt.token")
	wBad := httptest.NewRecorder()
	handler(wBad, reqBad)
	require.Equal(t, http.StatusUnauthorized, wBad.Code)

	// 3. 可选鉴权路径携带合法令牌时必须解析并注入 Claims。
	tok, err := jh.GenerateToken(jwt.TokenPayload{
		TenantID: "000000",
		UserID:   42,
		RoleID:   "1",
		RoleName: "administrator",
		Account:  "alice",
	})
	require.NoError(t, err)
	reqOK := httptest.NewRequest(http.MethodGet, "/blade-resource/attach/content?key=a", nil)
	reqOK.Header.Set("Blade-Auth", "bearer "+tok.AccessToken)
	wOK := httptest.NewRecorder()
	handler(wOK, reqOK)
	require.Equal(t, http.StatusOK, wOK.Code)
	require.Equal(t, "alice", wOK.Header().Get("X-User-ID"))

	// 4. 非可选鉴权的普通公开路径（如 session/logout）即使带无效/过期头仍放行。
	reqLogout := httptest.NewRequest(http.MethodPost, "/blade-auth/session/logout", nil)
	reqLogout.Header.Set("Blade-Auth", "bearer invalid.jwt.token")
	wLogout := httptest.NewRecorder()
	handler(wLogout, reqLogout)
	require.Equal(t, http.StatusOK, wLogout.Code)
}

func TestBuildGatewayWhitelistWithDisabled(t *testing.T) {
	custom := []string{"/blade-auth/oauth/token", " /metrics ", "/openapi.yaml", "/ping"}

	// 1. 无关闭路径时保持全部内置 + 自定义路径
	all := BuildGatewayWhitelistWithDisabled(custom)
	require.ElementsMatch(t, []string{
		"/ping", "/metrics", "/openapi.yaml", "/healthz/live", "/healthz/ready", "/blade-auth/oauth/token",
	}, all)

	// 2. 关闭 /metrics、/openapi.yaml、/ping 时，即使 custom 误配置也必须过滤掉
	prod := BuildGatewayWhitelistWithDisabled(custom, "/metrics", " /openapi.yaml ", "/ping", "")
	require.ElementsMatch(t, []string{
		"/healthz/live", "/healthz/ready", "/blade-auth/oauth/token",
	}, prod)
	require.NotContains(t, prod, "/metrics")
	require.NotContains(t, prod, "/openapi.yaml")
	require.NotContains(t, prod, "/ping")

	// 3. 仅关闭部分端点时只过滤对应端点
	partial := BuildGatewayWhitelistWithDisabled([]string{"/metrics", "/blade-auth/oauth/captcha"}, "/openapi.yaml")
	require.ElementsMatch(t, []string{
		"/ping", "/metrics", "/healthz/live", "/healthz/ready", "/blade-auth/oauth/captcha",
	}, partial)
}
