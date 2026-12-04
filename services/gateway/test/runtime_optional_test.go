//go:build integration

// Package test 验证独立进程在未启动可选基础设施时的核心行为。
package test

import (
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/xerr"
	"github.com/stretchr/testify/require"
)

// TestIntegration_WithoutOptionalComponents 验证仅依赖真实数据库的就绪、验证码、业务写入和本地登出。
// HTTP 认证使用测试密钥签发的凭证；真实密码登录与本地验证码消费另由无 MQ 的进程内全栈测试验证。
func TestIntegration_WithoutOptionalComponents(t *testing.T) {
	baseURL := os.Getenv("BLADE_TEST_GATEWAY_URL")
	require.NotEmpty(t, baseURL, "请执行 go run ./scripts/integration.go --minimal")
	require.Empty(t, os.Getenv("BLADE_TEST_REDIS_ADDR"), "本轮不应启动 Redis")
	db := openRuntimeDatabase(t)
	require.NoError(t, db.Exec("INSERT INTO blade_role (id, tenant_id, role_name, role_alias, data_scope_type, is_deleted) VALUES (2, '100001', '运行管理员', 'administrator', 1, 0)").Error)
	require.NoError(t, db.Exec("INSERT INTO blade_user (id, tenant_id, account, password, name, role_id, status, is_deleted) VALUES (1, '100001', 'runtime-fixture', 'fixture', '运行管理员', '2', 1, 0)").Error)
	signer, err := jwt.NewJWTHandler("integration-secret-for-five-services", time.Hour, 24*time.Hour, "blade")
	require.NoError(t, err)
	tokens, err := signer.GenerateToken(jwt.TokenPayload{TenantID: "100001", UserID: 1, RoleName: "administrator", Account: "runtime-fixture"})
	require.NoError(t, err)
	client := &http.Client{Timeout: 10 * time.Second}
	request := func(method, path, body, token string) (*http.Response, response.Response[json.RawMessage]) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, baseURL+path, strings.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Blade-Tenant-Id", "100001")
		if token != "" {
			req.Header.Set("Blade-Auth", "bearer "+token)
		}
		res, err := client.Do(req)
		require.NoError(t, err)
		defer res.Body.Close()
		raw, err := io.ReadAll(res.Body)
		require.NoError(t, err)
		var result response.Response[json.RawMessage]
		require.NoError(t, json.Unmarshal(raw, &result), string(raw))
		return res, result
	}
	_, captcha := request(http.MethodGet, "/blade-auth/oauth/captcha", "", "")
	require.True(t, captcha.Success, captcha.Msg)
	var captchaData map[string]any
	require.NoError(t, json.Unmarshal(captcha.Data, &captchaData))
	require.NotEmpty(t, captchaData["captcha_key"])
	require.Contains(t, captchaData["image"], "data:image/png;base64,")
	require.NotContains(t, captchaData, "code")
	_, saved := request(http.MethodPost, "/blade-system/post/submit", `{"post_code":"minimal_runtime","post_name":"无队列岗位"}`, tokens.AccessToken)
	require.True(t, saved.Success, saved.Msg)
	_, posts := request(http.MethodGet, "/blade-system/post/list", "", tokens.AccessToken)
	require.True(t, posts.Success, posts.Msg)
	require.Contains(t, string(posts.Data), "无队列岗位")
	_, notice := request(http.MethodPost, "/blade-desk/notice/submit", `{"title":"无队列公告","content":"仍可查询"}`, tokens.AccessToken)
	require.True(t, notice.Success, notice.Msg)
	_, notices := request(http.MethodGet, "/blade-desk/notice/list", "", tokens.AccessToken)
	require.True(t, notices.Success, notices.Msg)
	require.Contains(t, string(notices.Data), "无队列公告")
	_, stream := request(http.MethodGet, "/blade-desk/notice/stream", "", tokens.AccessToken)
	require.False(t, stream.Success)
	require.Equal(t, xerr.ServiceUnavailable, stream.Code)
	var outboxCount int64
	require.NoError(t, db.Table("blade_mq_outbox").Count(&outboxCount).Error)
	require.Zero(t, outboxCount)
	_, logout := request(http.MethodPost, "/blade-auth/oauth/logout", "{}", tokens.AccessToken)
	require.True(t, logout.Success, logout.Msg)
	res, denied := request(http.MethodGet, "/blade-system/post/list", "", tokens.AccessToken)
	require.Equal(t, http.StatusUnauthorized, res.StatusCode)
	require.False(t, denied.Success)
}
