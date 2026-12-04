// Package handler 验证匿名密码重置 HTTP 契约、租户、客户端 IP 与审计边界。
package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
)

type resetClient struct {
	authv1.AuthServiceClient
	ip      string
	tenant  string
	confirm *authv1.ConfirmPasswordResetRequest
}

// SendPasswordResetCode 记录网关发送请求派生的租户和客户端 IP。
func (f *resetClient) SendPasswordResetCode(ctx context.Context, req *authv1.SendPasswordResetCodeRequest, _ ...grpc.CallOption) (*authv1.EmailCodeResponse, error) {
	f.ip, f.tenant = req.ClientIp, tenant.FromTenant(ctx)
	return &authv1.EmailCodeResponse{Accepted: true, Transaction: strings.Repeat("a", 64), RetryAfterSeconds: 60}, nil
}

// ConfirmPasswordReset 记录网关转发的确认请求。
func (f *resetClient) ConfirmPasswordReset(_ context.Context, req *authv1.ConfirmPasswordResetRequest, _ ...grpc.CallOption) (*authv1.ConfirmPasswordResetResponse, error) {
	f.confirm = req
	return &authv1.ConfirmPasswordResetResponse{Reset_: true}, nil
}

// TestPasswordResetHTTPPrivacyAndBounds 验证匿名租户、可信 IP、兼容字段及日志正文省略。
func TestPasswordResetHTTPPrivacyAndBounds(t *testing.T) {
	c := config.Config{TrustedProxyCIDRs: []string{"192.0.2.0/24"}}
	client := &resetClient{}
	audit := auditlog.NewMemoryRecorder(10)
	web := rest.MustNewServer(rest.RestConf{Host: "127.0.0.1"})
	t.Cleanup(web.Stop)
	RegisterHandlers(web, &svc.ServiceContext{Config: c, AuthClient: client, AuditRecorder: audit})

	post := func(path, body, peer, tenantID string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, passwordResetPath+path+"?email=private-query@example.test", strings.NewReader(body))
		r.RemoteAddr = peer
		r.Header.Set("X-Forwarded-For", "198.51.100.41, 192.0.2.52")
		if tenantID != "" {
			r.Header.Set(tenant.HeaderTenantID, tenantID)
		}
		w := httptest.NewRecorder()
		web.ServeHTTP(w, r)
		require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
		return w
	}
	send := `{"email":"private@example.test","captcha_key":"private-captcha","captcha_code":"1234","clientIp":"203.0.113.6"}`
	w := post("send", send, "192.0.2.51:1223", "")
	require.Contains(t, w.Body.String(), `"accepted":true`)
	require.NotContains(t, w.Body.String(), "token")
	require.Equal(t, "198.51.100.41", client.ip)
	require.Equal(t, tenant.DefaultTenantID, client.tenant)
	post("send", send, "198.51.100.77:1223", "100001")
	require.Equal(t, "198.51.100.77", client.ip)
	require.Equal(t, "100001", client.tenant)

	confirm := `{"email":"private@example.test","email_code":"012345","transaction":"` + strings.Repeat("a", 64) +
		`","new_password":"Private-Pass-1","confirm_password":"Private-Pass-1","tenant_id":"100001"}`
	w = post("confirm", confirm, "198.51.100.77:1223", "100002")
	require.Contains(t, w.Body.String(), "租户信息不匹配")
	require.Nil(t, client.confirm)
	w = post("confirm", confirm+strings.Repeat(" ", 16<<10), "198.51.100.77:1223", "100001")
	require.Equal(t, http.StatusRequestEntityTooLarge, w.Code)
	require.Nil(t, client.confirm)
	w = post("confirm", confirm, "198.51.100.77:1223", "100001")
	require.Contains(t, w.Body.String(), `"reset":true`)
	require.Equal(t, "Private-Pass-1", client.confirm.ConfirmPassword)
	require.Empty(t, w.Result().Cookies())

	records := audit.Entries()
	require.Len(t, records, 5)
	for _, record := range records {
		var metadata map[string]int
		require.NoError(t, json.Unmarshal([]byte(record.RequestBody), &metadata))
		for key := range metadata {
			require.Equal(t, "result_code", key)
		}
		require.Empty(t, record.Query)
		require.Empty(t, record.Account)
	}
}
