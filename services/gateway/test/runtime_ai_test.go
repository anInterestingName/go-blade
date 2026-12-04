//go:build integration

// Package test 验证独立 AI 进程通过 System 查询实时身份并持久化提示词生命周期。
package test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/xerr"
	stdjwt "github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/require"
)

type runtimePromptResult struct {
	ID          string `json:"id"`
	LockVersion string `json:"lockVersion"`
	VersionID   string `json:"versionId"`
	VersionNo   int    `json:"versionNo"`
}

// TestIntegration_AIPromptLifecycle 验证真实数据库上两租户、普通最小权限、预览、发布、冲突、停用、回滚和撤权。
// 测试凭据由隔离配置签发；真实密码登录、验证码及黑名单持久化由原运行用例验证。
func TestIntegration_AIPromptLifecycle(t *testing.T) {
	baseURL := os.Getenv("BLADE_TEST_GATEWAY_URL")
	require.NotEmpty(t, baseURL, "请执行 go run ./scripts/integration.go")
	db := openRuntimeDatabase(t)
	clockSQL := "SELECT UNIX_TIMESTAMP()"
	if db.Dialector.Name() == "postgres" {
		clockSQL = "SELECT EXTRACT(EPOCH FROM clock_timestamp())::bigint"
	}
	var containerUnixTime int64
	require.NoError(t, db.Raw(clockSQL).Row().Scan(&containerUnixTime))
	issuedAt := time.Unix(containerUnixTime, 0).Add(-time.Minute)
	signingKey := []byte("integration-secret-for-five-services")
	seed := func(tenantID, alias string, userID, roleID int64, actions []string) string {
		t.Helper()
		require.NoError(t, db.Exec("INSERT INTO blade_role (id,tenant_id,role_name,role_alias,data_scope_type,is_deleted) VALUES (?,?,?, ?,5,0)", roleID, tenantID, alias, alias).Error)
		require.NoError(t, db.Exec("INSERT INTO blade_user (id,tenant_id,account,password,name,role_id,status,is_deleted) VALUES (?,?,?,'fixture',?,?,1,0)", userID, tenantID, alias, "合成账号", fmt.Sprint(roleID)).Error)
		for i, action := range actions {
			var menuID int64
			require.NoError(t, db.Table("blade_menu").Where("action = ? AND is_deleted = 0", action).Pluck("id", &menuID).Error)
			require.Positive(t, menuID, action)
			require.NoError(t, db.Exec("INSERT INTO blade_role_menu (id,role_id,menu_id) VALUES (?,?,?)", roleID*100+int64(i), roleID, menuID).Error)
		}
		claims := jwt.BladeClaims{TenantID: tenantID, UserID: userID, RoleID: fmt.Sprint(roleID), RoleName: alias, Account: alias, Category: jwt.TokenTypeAccess,
			RegisteredClaims: stdjwt.RegisteredClaims{Issuer: "blade", IssuedAt: stdjwt.NewNumericDate(issuedAt), NotBefore: stdjwt.NewNumericDate(issuedAt), ExpiresAt: stdjwt.NewNumericDate(issuedAt.Add(time.Hour))}}
		token, err := stdjwt.NewWithClaims(stdjwt.SigningMethodHS256, claims).SignedString(signingKey)
		require.NoError(t, err)
		return token
	}
	all := []string{"ai:prompt:view", "ai:prompt:create", "ai:prompt:edit", "ai:prompt:preview", "ai:prompt:publish", "ai:prompt:disable", "ai:prompt:rollback"}
	owner := seed("200001", "runtime_prompt_editor", 92001, 92101, all)
	other := seed("200002", "runtime_prompt_other", 92002, 92102, all)
	viewer := seed("200001", "runtime_prompt_viewer", 92003, 92103, []string{"ai:prompt:view"})
	admin := seed("200001", "administrator", 92004, 92104, nil)
	client := &http.Client{Timeout: 15 * time.Second}
	request := func(method, path, tenantID, token string, payload any) (int, response.Response[json.RawMessage]) {
		t.Helper()
		body, err := json.Marshal(payload)
		require.NoError(t, err)
		req, err := http.NewRequestWithContext(t.Context(), method, baseURL+path, bytes.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Blade-Tenant-Id", tenantID)
		req.Header.Set("Blade-Auth", "bearer "+token)
		res, err := client.Do(req)
		require.NoError(t, err)
		defer res.Body.Close()
		raw, err := io.ReadAll(res.Body)
		require.NoError(t, err)
		var result response.Response[json.RawMessage]
		require.NoError(t, json.Unmarshal(raw, &result), "响应必须符合统一契约")
		return res.StatusCode, result
	}
	expired, err := stdjwt.NewWithClaims(stdjwt.SigningMethodHS256, stdjwt.MapClaims{"tenant_id": "200001", "user_id": 92001, "category": "access_token", "iss": "blade", "exp": 1}).SignedString(signingKey)
	require.NoError(t, err)
	expiredStatus, expiredResult := request(http.MethodGet, "/blade-ai/prompt/list", "200001", expired, nil)
	require.Equal(t, http.StatusUnauthorized, expiredStatus)
	require.False(t, expiredResult.Success)
	mutate := func(path string, payload any) runtimePromptResult {
		t.Helper()
		_, result := request(http.MethodPost, "/blade-ai/prompt/"+path, "200001", owner, payload)
		require.True(t, result.Success, "%s: %s (%d)", path, result.Msg, result.Code)
		var data runtimePromptResult
		require.NoError(t, json.Unmarshal(result.Data, &data))
		return data
	}
	variables := []map[string]any{{"name": "ProductName", "displayName": "商品名", "type": "TEXT", "required": true, "maxLength": 100}}
	draft := map[string]any{"promptCode": "runtime_sample", "promptName": "真实运行样板", "promptType": "TEXT", "publishMode": 1, "fixedInstruction": "请生成文案", "userTemplate": "商品：{{ProductName}}", "variables": variables}
	statusCode, denied := request(http.MethodPost, "/blade-ai/prompt/create", "200001", viewer, draft)
	require.Equal(t, http.StatusForbidden, statusCode, "网关响应码 %d: %s", denied.Code, denied.Msg)
	require.False(t, denied.Success)
	created := mutate("create", draft)
	require.NotEmpty(t, created.ID)
	_, cross := request(http.MethodGet, "/blade-ai/prompt/detail?id="+created.ID, "200002", other, nil)
	require.False(t, cross.Success)
	require.Equal(t, xerr.PromptNotFound, cross.Code)
	_, preview := request(http.MethodPost, "/blade-ai/prompt/preview", "200001", owner, map[string]any{"promptType": "TEXT", "userTemplate": "商品：{{ProductName}}", "variables": variables, "testVariables": map[string]any{"ProductName": "合成商品"}})
	require.True(t, preview.Success, preview.Msg)
	require.Contains(t, string(preview.Data), "商品：合成商品")
	v1 := mutate("publish", map[string]any{"id": created.ID, "lockVersion": created.LockVersion, "changeNote": "V1"})
	require.Equal(t, 1, v1.VersionNo)
	draft["id"], draft["lockVersion"], draft["userTemplate"] = created.ID, v1.LockVersion, "草稿 V2：{{ProductName}}"
	updated := mutate("update", draft)
	_, conflict := request(http.MethodPost, "/blade-ai/prompt/update", "200001", owner, draft)
	require.Equal(t, xerr.PromptConflict, conflict.Code)
	v2 := mutate("publish", map[string]any{"id": created.ID, "lockVersion": updated.LockVersion, "changeNote": "V2"})
	require.Equal(t, 2, v2.VersionNo)
	disabled := mutate("disable", map[string]any{"id": created.ID, "lockVersion": v2.LockVersion, "disableNote": "运行验证"})
	rolled := mutate("rollback", map[string]any{"id": created.ID, "targetVersionId": v1.VersionID, "lockVersion": disabled.LockVersion, "changeNote": "回滚 V1"})
	require.Equal(t, 3, rolled.VersionNo)
	_, versions := request(http.MethodGet, "/blade-ai/prompt/version/list?promptId="+created.ID, "200001", owner, nil)
	require.True(t, versions.Success, versions.Msg)
	var page response.IPage[map[string]any]
	require.NoError(t, json.Unmarshal(versions.Data, &page))
	require.EqualValues(t, 3, page.Total)
	var stored struct {
		CurrentVersionID string
		UserTemplate     string
	}
	require.NoError(t, db.Table("blade_ai_prompt").Where("id = ? AND tenant_id = ?", created.ID, "200001").Take(&stored).Error)
	require.Equal(t, rolled.VersionID, stored.CurrentVersionID)
	require.Equal(t, "草稿 V2：{{ProductName}}", stored.UserTemplate, "回滚不覆盖草稿")
	var history []struct {
		VersionNo       int
		UserTemplate    string
		SourceType      int
		SourceVersionID string
	}
	require.NoError(t, db.Table("blade_ai_prompt_version").Where("prompt_id = ?", created.ID).Order("version_no").Find(&history).Error)
	require.Len(t, history, 3)
	require.Equal(t, "商品：{{ProductName}}", history[0].UserTemplate)
	require.Equal(t, history[0].UserTemplate, history[2].UserTemplate)
	require.Equal(t, 2, history[2].SourceType)
	require.Equal(t, v1.VersionID, history[2].SourceVersionID)
	_, grant := request(http.MethodPost, "/blade-system/role/grant", "200001", admin, map[string]any{"role_ids": []string{"92101"}, "menu_ids": []string{}})
	require.True(t, grant.Success, grant.Msg)
	statusCode, denied = request(http.MethodGet, "/blade-ai/prompt/list", "200001", owner, nil)
	require.Equal(t, http.StatusForbidden, statusCode)
	require.False(t, denied.Success, "旧 Token 不得维持已撤销权限")
	t.Log("Gateway → AI → System：普通角色双租户、生命周期、MySQL 快照及撤权验证通过")
}
