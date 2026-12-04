// Package handler 验证联合认证凭据经公开 HTTP 入口完整透传。
package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
)

type emailFlowClient struct {
	authv1.AuthServiceClient
	send       *authv1.SendEmailCodeRequest
	verify     *authv1.VerifyEmailCodeRequest
	login      *authv1.LoginRequest
	challenge  *authv1.AcceptLoginChallengeRequest
	sendResult *authv1.EmailCodeResponse
	sendError  error
}

func (f *emailFlowClient) SendEmailCode(ctx context.Context, in *authv1.SendEmailCodeRequest, opts ...grpc.CallOption) (*authv1.EmailCodeResponse, error) {
	f.send = in
	if f.sendError != nil {
		return nil, f.sendError
	}
	if f.sendResult != nil {
		return f.sendResult, nil
	}
	return &authv1.EmailCodeResponse{Accepted: true, Transaction: strings.Repeat("t", 64), NextAction: "verify"}, nil
}

// TestEmailCodeRateLimitHTTPBridge 验证获取验证码的限频原因经真实路由返回页面。
func TestEmailCodeRateLimitHTTPBridge(t *testing.T) {
	message := "验证码发送过于频繁，请稍后重试"
	fake := &emailFlowClient{sendError: xerr.ToGrpcError(xerr.NewCodeError(http.StatusTooManyRequests, message))}
	server := rest.MustNewServer(rest.RestConf{Host: "127.0.0.1", Port: 0})
	defer server.Stop()
	RegisterHandlers(server, &svc.ServiceContext{AuthClient: fake})
	request := httptest.NewRequest(http.MethodPost, "/blade-auth/email/code/send", strings.NewReader(`{"account":"alice","password":"synthetic-password","captchaKey":"image-key","captchaCode":"1234"}`))
	request.Header.Set("Content-Type", "application/json")
	request.RemoteAddr = "192.0.2.1:1234"
	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, request)
	var result struct {
		Code    int    `json:"code"`
		Success bool   `json:"success"`
		Msg     string `json:"msg"`
	}
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &result))
	require.Equal(t, http.StatusTooManyRequests, result.Code)
	require.False(t, result.Success)
	require.Equal(t, message, result.Msg)
}

// TestEmailEnrollmentGuidanceHTTPBridge 验证首次绑定引导经 HTTP 入口保留动作且省略邮件事务。
func TestEmailEnrollmentGuidanceHTTPBridge(t *testing.T) {
	fake := &emailFlowClient{sendResult: &authv1.EmailCodeResponse{Accepted: true, NextAction: "enroll"}}
	server := rest.MustNewServer(rest.RestConf{Host: "127.0.0.1", Port: 0})
	defer server.Stop()
	RegisterHandlers(server, &svc.ServiceContext{AuthClient: fake})
	request := httptest.NewRequest(http.MethodPost, "/blade-auth/email/code/send", strings.NewReader(`{"account":"alice","password":"synthetic-password","captchaKey":"image-key","captchaCode":"1234"}`))
	request.Header.Set("Content-Type", "application/json")
	request.RemoteAddr = "192.0.2.1:1234"
	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, request)
	var result struct {
		Code int `json:"code"`
		Data struct {
			NextAction  string `json:"nextAction"`
			Transaction string `json:"transaction"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &result))
	require.Equal(t, 200, result.Code)
	require.Equal(t, "enroll", result.Data.NextAction)
	require.Empty(t, result.Data.Transaction)
}

// TestEmailResumeHTTPBridge 验证原事务和服务端剩余发送冷却在HTTP与RPC间完整透传。
func TestEmailResumeHTTPBridge(t *testing.T) {
	proof := strings.Repeat("t", 64)
	fake := &emailFlowClient{sendResult: &authv1.EmailCodeResponse{Accepted: true, Transaction: proof, NextAction: "verify", Reused: true, RetryAfterSeconds: 23}}
	server := rest.MustNewServer(rest.RestConf{Host: "127.0.0.1", Port: 0})
	defer server.Stop()
	RegisterHandlers(server, &svc.ServiceContext{AuthClient: fake})
	payload, err := json.Marshal(map[string]string{"account": "alice", "password": "synthetic-password", "captchaKey": "fixture", "captchaCode": "1234", "transaction": proof})
	require.NoError(t, err)
	request := httptest.NewRequest(http.MethodPost, "/blade-auth/email/code/send", strings.NewReader(string(payload)))
	request.Header.Set("Content-Type", "application/json")
	request.RemoteAddr = "192.0.2.1:80"
	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, request)
	var result struct {
		Data struct {
			Transaction       string `json:"transaction"`
			Reused            bool   `json:"reused"`
			RetryAfterSeconds int    `json:"retryAfterSeconds"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &result))
	require.Equal(t, proof, fake.send.Transaction)
	require.Equal(t, proof, result.Data.Transaction)
	require.True(t, result.Data.Reused)
	require.Equal(t, 23, result.Data.RetryAfterSeconds)
}
func (f *emailFlowClient) VerifyEmailCode(ctx context.Context, in *authv1.VerifyEmailCodeRequest, opts ...grpc.CallOption) (*authv1.EmailCodeResponse, error) {
	f.verify = in
	return &authv1.EmailCodeResponse{Accepted: true}, nil
}
func (f *emailFlowClient) Login(ctx context.Context, in *authv1.LoginRequest, opts ...grpc.CallOption) (*authv1.LoginResponse, error) {
	f.login = in
	return &authv1.LoginResponse{TokenResult: &authv1.TokenResult{AccessToken: "test-access"}}, nil
}
func (f *emailFlowClient) AcceptLoginChallenge(ctx context.Context, in *authv1.AcceptLoginChallengeRequest, opts ...grpc.CallOption) (*authv1.AcceptLoginChallengeResponse, error) {
	f.challenge = in
	return &authv1.AcceptLoginChallengeResponse{RedirectTo: "https://issuer.example.test/next"}, nil
}

// TestEmailFlowHTTPBridge 验证发送、首次绑定、登录与 OIDC 不丢失必要认证因素。
func TestEmailFlowHTTPBridge(t *testing.T) {
	fake := &emailFlowClient{}
	sc := &svc.ServiceContext{AuthClient: fake}
	server := rest.MustNewServer(rest.RestConf{Host: "127.0.0.1", Port: 0})
	defer server.Stop()
	RegisterHandlers(server, sc)
	for _, path := range []string{"/blade-auth/email/code/send", "/blade-auth/email/enrollment/send"} {
		r := httptest.NewRequest("POST", path, strings.NewReader(`{"account":"alice","password":"private","email":"target@example.test","captchaKey":"k","captchaCode":"1234","loginChallenge":"challenge-one"}`))
		r.Header.Set("Content-Type", "application/json")
		r.RemoteAddr = "192.0.2.1:80"
		w := httptest.NewRecorder()
		server.ServeHTTP(w, r)
		require.Equal(t, "alice", fake.send.Account)
		require.Equal(t, "private", fake.send.Password)
		require.Equal(t, "challenge-one", fake.send.LoginChallenge)
		require.Equal(t, "192.0.2.1", fake.send.ClientIp)
		var out struct {
			Data struct {
				Transaction string `json:"transaction"`
			}
		}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &out))
		require.Len(t, out.Data.Transaction, 64)
	}
	r := httptest.NewRequest("POST", "/blade-auth/email/code/verify", strings.NewReader(`{"account":"alice","password":"private","emailCode":"123456","transaction":"proof"}`))
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	server.ServeHTTP(w, r)
	require.NotNil(t, fake.verify)
	require.Equal(t, "proof", fake.verify.Transaction)
	require.Equal(t, "private", fake.verify.Password)
	for _, entry := range []struct {
		path string
		run  http.HandlerFunc
	}{{"/blade-auth/oauth/token", handleLogin(sc)}, {"/blade-auth/oauth/login?login_challenge=challenge-one", handleAcceptLoginChallenge(sc)}} {
		r := httptest.NewRequest("POST", entry.path, strings.NewReader(`{"account":"alice","password":"private","emailCode":"123456","transaction":"proof"}`))
		r.Header.Set("Content-Type", "application/json")
		entry.run(httptest.NewRecorder(), r)
	}
	require.Equal(t, "proof", fake.login.Transaction)
	require.Equal(t, "123456", fake.login.EmailCode)
	require.Equal(t, "proof", fake.challenge.Transaction)
	require.Equal(t, "123456", fake.challenge.EmailCode)
	require.Equal(t, "challenge-one", fake.challenge.LoginChallenge)
}
