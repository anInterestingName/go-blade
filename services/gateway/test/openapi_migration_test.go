// Package test 验证网关在线 OpenAPI 3.0 契约端点与实际注册路由的 100% 同步覆盖，以及 deploy/sql/migrations 增量迁移脚本的可执行性。
package test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/api/openapi"
	"github.com/go-blade/pkg/migration"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/go-blade/services/gateway/internal/handler"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/rest"
	"gopkg.in/yaml.v3"
	"gorm.io/gorm"
)

func TestGateway_OpenAPI3Endpoint_And_RouteCoverage(t *testing.T) {
	c := config.Config{
		RestConf: rest.RestConf{
			Host: "127.0.0.1",
			Port: 0,
		},
		Auth: config.AuthConfig{
			AccessSecret: "openapi-contract-test-secret-32b!",
		},
	}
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

// TestDeploySQLMigrations_ApplyCleanly 验证可移植的历史迁移，MySQL 专用 DDL 由各服务的真实 MySQL 集成测试验收。
func TestDeploySQLMigrations_ApplyCleanly(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)

	migDir := filepath.Join("..", "..", "..", "deploy", "sql", "migrations")
	// MySQL原子ALTER在SQLite中拆成等价单列ADD；唯一索引使用等价表达式。
	// 此处只验证迁移链逻辑，真实MySQL升级与结构一致性另由集成测试验证。
	source := fstest.MapFS{}
	entries, err := os.ReadDir(migDir)
	require.NoError(t, err)
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		// 000020依赖MySQL复合FK、具名索引和CHECK执行语义，不伪造SQLite等价DDL。
		// services/commerce/internal/schema 的 integration 测试实际执行000001–000020。
		if entry.Name() == "000020_commerce_points_schema.up.sql" || entry.Name() == "000021_resource_commerce_private.up.sql" {
			continue
		}
		// VPN 的列级字符集、唯一键和复合外键由 services/vpn 的 MySQL 集成测试验证。
		switch entry.Name() {
		case "000025_vpn_account.up.sql", "000026_vpn_account_operations.up.sql", "000027_vpn_plan_catalog.up.sql",
			"000028_vpn_panel_management.up.sql", "000029_vpn_panel_plan_bindings.up.sql", "000030_vpn_account_operation_panel.up.sql",
			"000034_vpn_subscriptions.up.sql":
			continue
		case "000031_email_account_identity.up.sql", "000032_sync_verified_email_accounts.up.sql":
			// 邮箱账号使用 MySQL 生成列和多表更新，由真实 MySQL 集成测试验收。
			continue
		case "000033_commerce_service_fulfillment.up.sql":
			// 商城履约的具名 CHECK 更换和复合外键由 MySQL 迁移测试验收。
			continue
		case "000035_managed_param_storage.up.sql":
			// 受管参数使用 MySQL 生成列、utf8mb4_bin 唯一索引及审计表，由真实 MySQL 集成测试验收。
			continue
		}
		data, readErr := os.ReadFile(filepath.Join(migDir, entry.Name()))
		require.NoError(t, readErr)
		if entry.Name() == "000017_registration_identity_unique.up.sql" {
			require.Contains(t, string(data), "ADD UNIQUE INDEX uk_user_active_account")
			require.Contains(t, string(data), "ADD UNIQUE INDEX uk_user_active_email")
			data = []byte(`CREATE UNIQUE INDEX uk_user_active_account ON blade_user(tenant_id, CASE WHEN is_deleted = 0 THEN LOWER(TRIM(account)) ELSE NULL END);
CREATE UNIQUE INDEX uk_user_active_email ON blade_user(tenant_id, CASE WHEN is_deleted = 0 AND TRIM(email) <> '' THEN LOWER(TRIM(email)) ELSE NULL END);`)
		}
		for filename, table := range map[string]string{
			"000018_add_client_base_fields.up.sql": "blade_auth_client",
			"000019_add_report_base_fields.up.sql": "blade_report",
		} {
			if entry.Name() == filename {
				data = []byte(strings.ReplaceAll(string(data), ",\n ADD COLUMN", ";\nALTER TABLE "+table+" ADD COLUMN"))
			}
		}
		source[entry.Name()] = &fstest.MapFile{Data: data}
	}
	runner := migration.NewRunner(db, source, ".")
	files, err := runner.Discover()
	require.NoError(t, err)
	var expectedVersions []string
	for _, file := range files {
		expectedVersions = append(expectedVersions, file.Version)
	}

	applied, err := runner.Up(context.Background())
	require.NoError(t, err)
	assert.Equal(t, expectedVersions, applied)

	// 验证二次执行幂等跳过
	appliedAgain, err := runner.Up(context.Background())
	require.NoError(t, err)
	assert.Empty(t, appliedAgain)

	// 验证全部核心业务表均由增量迁移成功创建
	expectedTables := []string{
		"blade_tenant", "blade_user", "blade_dept", "blade_role", "blade_menu",
		"blade_role_menu", "blade_dict", "blade_notice", "blade_log_api",
		"blade_mq_outbox", "blade_param", "blade_log_error", "blade_attach", "blade_oss",
		"blade_post", "blade_region", "blade_log_usual", "blade_top_menu", "blade_top_menu_setting",
		"blade_tag_category", "blade_tag", "blade_ai_prompt", "blade_ai_prompt_version",
		"blade_auth_client", "blade_auth_client_operation", "blade_auth_email_binding", "blade_auth_email_code", "blade_auth_email_rate", "blade_report", "blade_report_design_session",
		"blade_auth_email_flow", "blade_auth_email_recovery",
	}
	for _, tbl := range expectedTables {
		assert.True(t, db.Migrator().HasTable(tbl), "增量迁移未创建核心表: %s", tbl)
	}
	assert.True(t, db.Migrator().HasColumn("blade_user", "post_id"), "增量迁移必须覆盖用户模型岗位字段")
	assert.True(t, db.Migrator().HasColumn("blade_user", "email_revision"), "邮箱资料修订必须持久化，禁止旧绑定复活")
	require.NoError(t, db.Exec("INSERT INTO blade_user(id,tenant_id,account,password,name,email,is_deleted) VALUES(80001,'unique','first','synthetic','Test','first@example.test',0)").Error)
	require.Error(t, db.Exec("INSERT INTO blade_user(id,tenant_id,account,password,name,email,is_deleted) VALUES(80002,'unique',' FIRST ','synthetic','Test','',0)").Error)
	require.Error(t, db.Exec("INSERT INTO blade_user(id,tenant_id,account,password,name,email,is_deleted) VALUES(80003,'unique','second','synthetic','Test',' FIRST@example.test ',0)").Error)
	require.NoError(t, db.Exec("INSERT INTO blade_user(id,tenant_id,account,password,name,email,is_deleted) VALUES(80004,'another','first','synthetic','Test','first@example.test',0)").Error)
	require.NoError(t, db.Exec("UPDATE blade_user SET is_deleted=1 WHERE id=80001").Error)
	require.NoError(t, db.Exec("INSERT INTO blade_user(id,tenant_id,account,password,name,email,is_deleted) VALUES(80005,'unique','first','synthetic','Test','first@example.test',0)").Error)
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
