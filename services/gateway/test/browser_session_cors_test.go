// Package test 验证真实网关的 OPTIONS 路由使用与实际响应相同的来源策略。
package test

import (
	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/go-blade/services/gateway/internal/handler"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/rest"
	"net/http"
	"net/http/httptest"
	"testing"
)

// TestBrowserSessionGatewayPreflight 验证 OPTIONS 不会绕过来源白名单或落入认证处理器。
func TestBrowserSessionGatewayPreflight(t *testing.T) {
	c := config.Config{BaseServiceConfig: pkgconfig.BaseServiceConfig{RestConf: rest.RestConf{Host: "127.0.0.1", Port: 0}}, CORSAllowedOrigins: []string{"https://app.example.test"}, Auth: config.AuthConfig{AccessSecret: "session-cors-test-secret-32bytes"}}
	s := svc.NewServiceContext(c)
	t.Cleanup(s.Close)
	server := rest.MustNewServer(c.RestConf)
	t.Cleanup(server.Stop)
	handler.RegisterHandlers(server, s)
	for _, origin := range []string{"https://app.example.test", "https://evil.example.test"} {
		r := httptest.NewRequest(http.MethodOptions, "/blade-auth/session/login", nil)
		r.Header.Set("Origin", origin)
		r.Header.Set("Access-Control-Request-Method", "POST")
		r.Header.Set("Access-Control-Request-Headers", "content-type,x-csrf-token")
		w := httptest.NewRecorder()
		server.ServeHTTP(w, r)
		if origin == "https://app.example.test" {
			require.Equal(t, 204, w.Code)
			require.Equal(t, origin, w.Header().Get("Access-Control-Allow-Origin"))
			require.Equal(t, "true", w.Header().Get("Access-Control-Allow-Credentials"))
		} else {
			require.Equal(t, 403, w.Code)
			require.Empty(t, w.Header().Get("Access-Control-Allow-Origin"))
		}
	}
}
