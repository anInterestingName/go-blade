// Package test 验证网关在线 OpenAPI 3.0 契约端点与实际注册路由的 100% 同步覆盖，以及 PostgreSQL 增量迁移目录的完整性与契约覆盖。
package test

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/go-blade/api/openapi"
	"github.com/go-blade/pkg/migration"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/go-blade/services/gateway/internal/handler"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/rest"
	"gopkg.in/yaml.v3"
)

func TestGateway_OpenAPI3Endpoint_And_RouteCoverage(t *testing.T) {
	c := config.Config{
		Auth: config.AuthConfig{
			AccessSecret: "openapi-contract-test-secret-32b!",
		},
	}
	c.RestConf = rest.RestConf{Host: "127.0.0.1", Port: 0}
	svcCtx := svc.NewServiceContext(c)
	defer svcCtx.Close()

	srv := rest.MustNewServer(c.RestConf)
	defer srv.Stop()
	handler.RegisterHandlers(srv, svcCtx)

	// 1. 验证 GET /openapi.yaml 免鉴权返回完整 OpenAPI 3.0.3 YAML
	req := httptest.NewRequest(http.MethodGet, "/openapi.yaml", nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK, w.Code)
	assert.Contains(t, w.Header().Get("Content-Type"), "application/yaml")
	assert.Equal(t, openapi.SpecYAML, w.Body.Bytes())

	var doc struct {
		OpenAPI string                    `yaml:"openapi"`
		Paths   map[string]map[string]any `yaml:"paths"`
	}
	require.NoError(t, yaml.Unmarshal(w.Body.Bytes(), &doc))
	assert.Equal(t, "3.0.3", doc.OpenAPI)

	// 使用实际注册的路由同时校验 method 与 path，避免源码正则遗漏路由变更。
	routes := srv.Routes()
	require.Greater(t, len(routes), 30)
	registered := make(map[string]bool)
	pathParameter := regexp.MustCompile(`/:([A-Za-z_][A-Za-z_0-9]*)`)
	for _, route := range routes {
		method := strings.ToLower(route.Method)
		contractPath := pathParameter.ReplaceAllString(route.Path, "/{${1}}")
		operation, documented := doc.Paths[contractPath][method]
		require.True(t, documented, "%s %s 未在 OpenAPI 声明", route.Method, route.Path)
		op, ok := operation.(map[string]any)
		require.True(t, ok)
		require.NotEmpty(t, op["responses"], "%s %s 缺少响应契约", route.Method, route.Path)
		registered[method+" "+contractPath] = true
	}
	for path, item := range doc.Paths {
		for method := range item {
			if strings.Contains(" get post put patch delete head options trace ", " "+method+" ") {
				assert.True(t, registered[method+" "+path], "OpenAPI 声明了未注册的路由：%s %s", method, path)
			}
		}
	}
}

// TestDeployPostgreSQLMigrations_IntegrityAndSchemaCoverage 验证 deploy/sql/postgresql/migrations 迁移序列连续、基线摘要一致及核心表结构覆盖完整。
func TestDeployPostgreSQLMigrations_IntegrityAndSchemaCoverage(t *testing.T) {
	migDir := filepath.Join("..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	runner := migration.NewRunner(nil, os.DirFS(migDir), ".")
	files, err := runner.Discover()
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(files), 23, "PostgreSQL 迁移目录应至少包含 000001..000023")

	expectedChecksums := map[string]string{
		"000001": "85ee4b215d54ab56a919bf3aea270ad7cd29298cecbbb83f432324ac91377577",
		"000002": "773147f016b607103a0cda5a4f1b22de715d32223936e48549b83cf4fe900870",
	}

	var allSQL strings.Builder
	for i, file := range files {
		expectedVersion := fmt.Sprintf("%06d", i+1)
		assert.Equal(t, expectedVersion, file.Version, "PostgreSQL 迁移版本号必须连续递增: %s", file.FileName)

		raw, readErr := os.ReadFile(filepath.Join(migDir, file.FileName))
		require.NoError(t, readErr)
		sqlText := string(raw)
		require.NotEmpty(t, strings.TrimSpace(sqlText), "迁移脚本不能为空: %s", file.FileName)

		if wantHash, ok := expectedChecksums[file.Version]; ok {
			sum := sha256.Sum256(raw)
			assert.Equal(t, wantHash, hex.EncodeToString(sum[:]), "PostgreSQL 基线脚本校验和被意外修改: %s", file.FileName)
		}

		// 防护 MySQL 语法回流
		upper := strings.ToUpper(sqlText)
		assert.NotContains(t, sqlText, "`", "PostgreSQL 迁移脚本禁止出现 MySQL 反引号: %s", file.FileName)
		assert.NotContains(t, upper, "AUTO_INCREMENT", "PostgreSQL 迁移脚本禁止出现 AUTO_INCREMENT: %s", file.FileName)
		assert.NotContains(t, upper, "ENGINE=INNODB", "PostgreSQL 迁移脚本禁止出现 ENGINE=InnoDB: %s", file.FileName)

		allSQL.WriteString(sqlText)
		allSQL.WriteByte('\n')
	}

	combined := allSQL.String()
	expectedTables := []string{
		"blade_tenant", "blade_user", "blade_dept", "blade_role", "blade_menu",
		"blade_role_menu", "blade_dict", "blade_notice", "blade_log_api",
		"blade_mq_outbox", "blade_param", "blade_setting_audit", "blade_log_error",
		"blade_attach", "blade_oss", "blade_post", "blade_region", "blade_log_usual",
		"blade_top_menu", "blade_top_menu_setting", "blade_tag_category", "blade_tag",
		"blade_ai_prompt", "blade_ai_prompt_version", "blade_auth_client",
		"blade_auth_client_operation", "blade_auth_email_binding", "blade_auth_email_code",
		"blade_auth_email_rate", "blade_report", "blade_report_design_session",
		"blade_auth_email_flow", "blade_auth_email_recovery", "blade_auth_browser_session",
		"blade_auth_session_consumed", "blade_desk_inbox", "blade_desk_notification_preference",
		"blade_commerce_shop_policy", "blade_commerce_payment_merchant",
		"blade_commerce_promo_campaign", "blade_vpn_account", "blade_vpn_subscription",
	}
	for _, tbl := range expectedTables {
		assert.Contains(t, combined, "CREATE TABLE "+tbl+" (", "PostgreSQL 迁移缺少核心表: %s", tbl)
	}
	assert.Contains(t, combined, "post_id", "PostgreSQL 基线迁移必须覆盖用户模型岗位字段")
	assert.Contains(t, combined, "email_revision", "邮箱资料修订必须持久化，禁止旧绑定复活")
	assert.Contains(t, combined, "uk_user_active_account", "PostgreSQL 迁移必须包含活跃账号部分唯一索引")
	assert.Contains(t, combined, "uk_user_active_email_global", "PostgreSQL 迁移必须包含活跃邮箱部分唯一索引")
	assert.Contains(t, combined, "uk_param_tenant_managed_key", "PostgreSQL 迁移必须包含受管参数部分唯一索引")
	assert.Contains(t, combined, "uk_vpn_operation_active", "PostgreSQL 迁移必须包含 VPN 单写操作部分唯一索引")
	assert.Contains(t, combined, "uk_vpn_sub_active_owner", "PostgreSQL 迁移必须包含 VPN 活跃订阅部分唯一索引")
}

// TestOpenAPI_InternalReferencesResolve 验证契约中的本地引用均能指向实际存在的定义。
func TestOpenAPI_InternalReferencesResolve(t *testing.T) {
	var doc map[string]any
	require.NoError(t, yaml.Unmarshal(openapi.SpecYAML, &doc))
	var visit func(any)
	visit = func(value any) {
		switch node := value.(type) {
		case map[string]any:
			if ref, ok := node["$ref"].(string); ok {
				require.True(t, strings.HasPrefix(ref, "#/"), "契约引用应随工程发布：%s", ref)
				var target any = doc
				for _, part := range strings.Split(strings.TrimPrefix(ref, "#/"), "/") {
					mapping, ok := target.(map[string]any)
					require.True(t, ok, "无效引用 %s", ref)
					part = strings.ReplaceAll(strings.ReplaceAll(part, "~1", "/"), "~0", "~")
					target, ok = mapping[part]
					require.True(t, ok, "未定义引用 %s", ref)
				}
			}
			for _, child := range node {
				visit(child)
			}
		case []any:
			for _, child := range node {
				visit(child)
			}
		}
	}
	visit(doc)
}
