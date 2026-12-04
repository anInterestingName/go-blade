// Package handler 验证网关路由的语言协商及向认证服务的透传。
package handler

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

type localeAuthServer struct {
	authv1.UnimplementedAuthServiceServer
}

// GetCaptcha 回显认证服务上下文中收到的语言。
func (localeAuthServer) GetCaptcha(ctx context.Context, _ *authv1.GetCaptchaRequest) (*authv1.GetCaptchaResponse, error) {
	return &authv1.GetCaptchaResponse{CaptchaKey: i18n.FromLocale(ctx)}, nil
}

// TestGatewayLocale 验证路由响应、下游调用及路由兜底使用同一请求语言。
func TestGatewayLocale(t *testing.T) {
	listener := bufconn.Listen(1 << 20)
	t.Cleanup(func() { _ = listener.Close() })
	upstream := rpc.NewServer()
	authv1.RegisterAuthServiceServer(upstream, localeAuthServer{})
	t.Cleanup(upstream.Stop)
	go func() { _ = upstream.Serve(listener) }()
	conn, err := rpc.DialWithConfig(
		rpc.ClientConfig{Target: "passthrough:///auth-locale-test", Timeout: 2000},
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	server := rest.MustNewServer(rest.RestConf{})
	t.Cleanup(server.Stop)
	RegisterHandlers(server, &svc.ServiceContext{
		AuthClient: authv1.NewAuthServiceClient(conn),
		Config: config.Config{Auth: config.AuthConfig{
			Whitelist: []string{"/blade-auth/oauth/captcha"},
		}},
	})
	for _, tc := range []struct {
		name, method, path  string
		languages           []string
		status              int
		message, downstream string
	}{
		{"english", http.MethodGet, "/blade-auth/oauth/captcha", []string{"zh;q=0.5", "en-US"}, http.StatusOK, "Operation succeeded", i18n.LocaleEN},
		{"default", http.MethodGet, "/blade-auth/oauth/captcha", nil, http.StatusOK, "操作成功", i18n.LocaleZH},
		{"direct", http.MethodGet, "/ping", []string{"en"}, http.StatusOK, "Operation succeeded", ""},
		{"authentication required", http.MethodGet, "/blade-system/dict/list", []string{"en"}, http.StatusUnauthorized, "An access token is required", ""},
		{"not found", http.MethodGet, "/unknown", []string{"en"}, http.StatusNotFound, "The requested resource was not found", ""},
		{"method not allowed", http.MethodPost, "/ping", []string{"en"}, http.StatusMethodNotAllowed, "Request method not allowed", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), tc.method, tc.path, nil)
			for _, language := range tc.languages {
				req.Header.Add("Accept-Language", language)
			}
			w := httptest.NewRecorder()
			server.ServeHTTP(w, req)
			require.Equal(t, tc.status, w.Code)
			require.Contains(t, w.Header().Values("Vary"), "Accept-Language")
			var out response.Response[json.RawMessage]
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &out))
			require.Equal(t, tc.message, out.Msg)
			if tc.downstream != "" {
				var data map[string]string
				require.NoError(t, json.Unmarshal(out.Data, &data))
				require.Equal(t, tc.downstream, data["captcha_key"])
			}
		})
	}
}
