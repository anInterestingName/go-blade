// Package handler 验证一次性认证凭据消费后的故障不会被网关自动重试覆盖。
package handler

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	pkgcaptcha "github.com/go-blade/pkg/captcha"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/response"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// TestAuthenticationHTTPDoesNotRetryConsumedCredentials 验证公开认证入口保留首次故障且仅消费一次凭据。
func TestAuthenticationHTTPDoesNotRetryConsumedCredentials(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })
	listener := bufconn.Listen(1 << 20)
	t.Cleanup(func() { _ = listener.Close() })
	var calls atomic.Int32
	upstream := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		attempt := calls.Add(1)
		if credentials, ok := req.(interface {
			GetCaptchaKey() string
			GetCaptchaCode() string
		}); ok {
			valid, err := pkgcaptcha.VerifyCaptcha(ctx, credentials.GetCaptchaKey(), credentials.GetCaptchaCode(), true)
			if err != nil || !valid {
				return nil, status.Error(codes.InvalidArgument, "图形验证码错误或已使用")
			}
		}
		if attempt > 1 {
			return nil, status.Error(codes.InvalidArgument, "认证凭据已使用")
		}
		return nil, status.Error(codes.Unavailable, "邮箱频控服务不可用")
	}))
	authv1.RegisterAuthServiceServer(upstream, &authv1.UnimplementedAuthServiceServer{})
	t.Cleanup(upstream.Stop)
	go func() { _ = upstream.Serve(listener) }()
	connection, err := pkgrpc.DialWithConfig(pkgrpc.ClientConfig{
		Target: "passthrough:///auth-retry-test", MaxRetries: 2, DisableBreaker: true,
	}, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, address string) (net.Conn, error) {
		return listener.DialContext(ctx)
	}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = connection.Close() })
	sc := &svc.ServiceContext{AuthClient: authv1.NewAuthServiceClient(connection)}

	cases := []struct {
		path    string
		handler http.HandlerFunc
	}{
		{"/blade-auth/email/code/send", handleSendEmailCode(sc)},
		{"/blade-auth/email/enrollment/send", handleSendEmailCode(sc)},
		{"/blade-auth/email/binding/send", handleSendEmailCode(sc)},
		{"/blade-auth/email/code/verify", handleVerifyEmailCode(sc)},
		{"/blade-auth/email/enrollment/verify", handleVerifyEmailCode(sc)},
		{"/blade-auth/email/binding/verify", handleVerifyEmailCode(sc)},
		{"/blade-auth/password/reset/send", handleSendPasswordResetCode(sc)},
		{"/blade-auth/password/reset/confirm", handleConfirmPasswordReset(sc)},
		{"/blade-auth/oauth/token", handleLogin(sc)},
		{"/blade-auth/oauth/refresh-token", handleRefreshToken(sc)},
		{"/blade-auth/oauth/login", handleAcceptLoginChallenge(sc)},
		{"/blade-auth/oauth/consent", handleConsentDecision(sc)},
		{"/blade-auth/register", handleRegister(sc)},
	}
	for _, test := range cases {
		t.Run(test.path, func(t *testing.T) {
			calls.Store(0)
			captcha, err := pkgcaptcha.GenerateCaptcha(t.Context(), 0)
			require.NoError(t, err)
			body, err := json.Marshal(map[string]string{
				"account": "synthetic-account", "password": "synthetic-password",
				"captchaKey": captcha.Key, "captchaCode": captcha.Code,
				"email": "synthetic@example.test", "emailCode": "123456", "transaction": strings.Repeat("a", 64),
				"newPassword": "Synthetic-Password-1", "confirmPassword": "Synthetic-Password-1",
				"refresh_token": "synthetic-refresh", "consent_challenge": "synthetic-challenge",
			})
			require.NoError(t, err)
			request := httptest.NewRequest(http.MethodPost, test.path, strings.NewReader(string(body)))
			request.Header.Set("Content-Type", "application/json")
			request.RemoteAddr = "192.0.2.1:1234"
			recorder := httptest.NewRecorder()
			test.handler(recorder, request)
			var result response.Response[json.RawMessage]
			require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &result))
			require.Equal(t, xerr.ServerCommonError, result.Code)
			require.Equal(t, xerr.MapErrMsg(xerr.ServerCommonError), result.Msg)
			require.EqualValues(t, 1, calls.Load(), "一次性认证请求不得自动重试")
		})
	}
}
