//go:build integration

// Package test 验证独立运行的六个微服务与真实数据库、Redis 的业务闭环。
package test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/translation"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/bcrypt"
	"gorm.io/gorm"
)

func openRuntimeDatabase(t *testing.T) *gorm.DB {
	t.Helper()
	dsn := os.Getenv("BLADE_TEST_RUNTIME_DSN")
	require.NotEmpty(t, dsn, "请从仓库根目录执行 go run ./scripts/integration.go")
	disabled := false
	db, err := database.InitGorm(database.Config{DSN: dsn, LogLevel: "silent", EnableTenant: &disabled, EnableAudit: &disabled})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	return db
}

func runtimeCompose(t *testing.T, args ...string) *exec.Cmd {
	t.Helper()
	project := os.Getenv("BLADE_TEST_COMPOSE_PROJECT")
	require.True(t, strings.HasPrefix(project, "blade-test-"), "仅允许操作本轮独立测试项目")
	dir := filepath.Join("..", "..", "..", "deploy", "docker-compose")
	flags := []string{"compose", "-p", project, "-f", filepath.Join(dir, "testing.yml")}
	return exec.CommandContext(t.Context(), "docker", append(flags, args...)...)
}

// TestIntegration_FiveServicesPostgreSQLRedis 验证真实服务在选定数据库和 Redis 上的业务闭环。
func TestIntegration_FiveServicesPostgreSQLRedis(t *testing.T) {
	redisAddr, baseURL := os.Getenv("BLADE_TEST_REDIS_ADDR"), os.Getenv("BLADE_TEST_GATEWAY_URL")
	require.NotEmpty(t, redisAddr)
	require.NotEmpty(t, baseURL)
	db := openRuntimeDatabase(t)
	hash, err := bcrypt.GenerateFromPassword([]byte("Integration#123"), bcrypt.MinCost)
	require.NoError(t, err)
	for _, row := range []struct {
		tenant, role   string
		userID, roleID int
	}{{"100001", "administrator", 90001, 90002}, {"100002", "administrator", 90003, 90004}} {
		require.NoError(t, db.Exec("INSERT INTO blade_role (id, tenant_id, role_name, role_alias, data_scope_type, sort, is_deleted) VALUES (?, ?, '集成管理员', ?, 1, 1, 0)", row.roleID, row.tenant, row.role).Error)
		email := "integration_admin_" + row.tenant + "@example.test"
		require.NoError(t, db.Exec("INSERT INTO blade_user (id, tenant_id, account, email, password, name, role_id, status, is_deleted) VALUES (?, ?, ?, ?, ?, '集成管理员', ?, 1, 0)", row.userID, row.tenant, email, email, string(hash), fmt.Sprint(row.roleID)).Error)
	}
	client := &http.Client{Timeout: 15 * time.Second}
	request := func(method, path, tenantID, token string, data any) (*http.Response, response.Response[json.RawMessage]) {
		t.Helper()
		body, err := json.Marshal(data)
		require.NoError(t, err)
		req, err := http.NewRequestWithContext(t.Context(), method, baseURL+path, bytes.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Blade-Tenant-Id", tenantID)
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
	login := func(tenantID string) string {
		t.Helper()
		_, result := request(http.MethodPost, "/blade-auth/oauth/token", tenantID, "", map[string]string{"tenant_id": tenantID, "account": "integration_admin_" + tenantID + "@example.test", "password": "Integration#123"})
		require.True(t, result.Success, result.Msg)
		var tokens struct {
			Access string `json:"access_token"`
		}
		require.NoError(t, json.Unmarshal(result.Data, &tokens))
		require.NotEmpty(t, tokens.Access)
		return tokens.Access
	}
	owner, other := login("100001"), login("100002")
	_, saved := request(http.MethodPost, "/blade-system/post/submit", "100001", owner, map[string]any{"post_code": "integration_engineer", "post_name": "集成工程师"})
	require.True(t, saved.Success, saved.Msg)
	var created struct {
		ID string `json:"id"`
	}
	require.NoError(t, json.Unmarshal(saved.Data, &created))
	require.NotEmpty(t, created.ID)
	const managedUserNumber = 1123598814738675990
	const deptNumber = 1123598814738675991
	managedUserID, deptID := strconv.FormatInt(managedUserNumber, 10), strconv.FormatInt(deptNumber, 10)
	require.NoError(t, db.Exec("INSERT INTO blade_dept (id, tenant_id, dept_name) VALUES (?, '100001', '工程部')", deptNumber).Error)
	email := "translation_subject@example.test"
	require.NoError(t, db.Exec("INSERT INTO blade_user (id, tenant_id, account, email, password, name, dept_id, role_id, post_id, status) VALUES (?, '100001', ?, ?, '', '名称验收', ?, '90002', ?, 2)", managedUserNumber, email, email, deptNumber, created.ID).Error)
	type translatedUser struct {
		ID           string                       `json:"id"`
		DeptID       string                       `json:"dept_id"`
		Translations map[string]translation.Field `json:"translations"`
	}
	assertTranslations := func(record translatedUser) {
		t.Helper()
		require.Equal(t, managedUserID, record.ID)
		require.Equal(t, deptID, record.DeptID)
		require.Equal(t, []translation.Item{{Value: deptID, Label: "工程部"}}, record.Translations["dept_id"].Items)
		require.Equal(t, []translation.Item{{Value: "90002", Label: "集成管理员"}}, record.Translations["role_id"].Items)
		require.Equal(t, []translation.Item{{Value: created.ID, Label: "集成工程师"}}, record.Translations["post_id"].Items)
	}
	var user translatedUser
	_, detail := request(http.MethodGet, "/blade-system/user/detail?id="+managedUserID, "100001", owner, nil)
	require.True(t, detail.Success, detail.Msg)
	require.NoError(t, json.Unmarshal(detail.Data, &user))
	assertTranslations(user)
	_, list := request(http.MethodGet, "/blade-system/user/list?size=1&dept_id="+deptID, "100001", owner, nil)
	require.True(t, list.Success, list.Msg)
	var page struct {
		Records []translatedUser `json:"records"`
	}
	require.NoError(t, json.Unmarshal(list.Data, &page))
	require.Len(t, page.Records, 1)
	assertTranslations(page.Records[0])
	_, foreignDetail := request(http.MethodGet, "/blade-system/user/detail?id="+managedUserID, "100002", other, nil)
	require.Equal(t, 404, foreignDetail.Code)
	for _, mode := range []string{"cold", "warm"} {
		start := time.Now()
		_, dict := request(http.MethodGet, "/blade-system/dict/list?code=notice&exact_code=true", "100001", owner, nil)
		require.True(t, dict.Success, dict.Msg)
		require.Contains(t, string(dict.Data), `"dict_value_en"`)
		t.Logf("%s exact dictionary HTTP bytes=%d elapsed=%s", mode, len(dict.Data), time.Since(start))
	}
	_, removed := request(http.MethodPost, "/blade-system/post/remove", "100002", other, map[string]any{"ids": []string{created.ID}})
	require.True(t, removed.Success, removed.Msg)
	require.JSONEq(t, `{"affected":0}`, string(removed.Data))
	_, posts := request(http.MethodGet, "/blade-system/post/list?current=1&size=10", "100001", owner, nil)
	require.True(t, posts.Success, posts.Msg)
	require.Contains(t, string(posts.Data), "集成工程师")
	_, invalid := request(http.MethodPost, "/blade-system/post/remove?ids=1,bad", "100001", owner, nil)
	require.False(t, invalid.Success)
	require.Equal(t, 400, invalid.Code)
	// 真实 Redis Streams 将网关操作审计投递给 System 消费并持久化。
	require.Eventually(t, func() bool {
		_, logs := request(http.MethodGet, "/blade-system/log/api/list?current=1&size=100", "100001", owner, nil)
		return logs.Success && strings.Contains(string(logs.Data), "/blade-system/post/submit")
	}, 10*time.Second, 200*time.Millisecond)
	_, logout := request(http.MethodPost, "/blade-auth/oauth/logout", "100001", owner, nil)
	require.True(t, logout.Success, logout.Msg)
	res, rejected := request(http.MethodGet, "/blade-system/post/list", "100001", owner, nil)
	require.Equal(t, http.StatusUnauthorized, res.StatusCode)
	require.False(t, rejected.Success)
	// 重启独立网关进程后，Redis 中的黑名单及数据库中的业务数据仍需保留。
	output, err := runtimeCompose(t, "restart", "gateway").CombinedOutput()
	require.NoError(t, err, string(output))
	// Docker 在重启时可能重新分配随机发布端口，重新读取而不依赖旧地址。
	output, err = runtimeCompose(t, "port", "gateway", "8080").Output()
	require.NoError(t, err)
	baseURL = "http://" + strings.TrimSpace(string(output))
	require.Eventually(t, func() bool {
		res, err := client.Get(baseURL + "/healthz/ready")
		if err != nil {
			return false
		}
		defer res.Body.Close()
		return res.StatusCode == http.StatusOK
	}, 30*time.Second, 200*time.Millisecond)
	res, rejected = request(http.MethodGet, "/blade-system/post/list", "100001", owner, nil)
	require.Equal(t, http.StatusUnauthorized, res.StatusCode)
	require.False(t, rejected.Success)
	_, posts = request(http.MethodGet, "/blade-system/post/list", "100001", login("100001"), nil)
	require.True(t, posts.Success, posts.Msg)
	require.Contains(t, string(posts.Data), "集成工程师")
}
