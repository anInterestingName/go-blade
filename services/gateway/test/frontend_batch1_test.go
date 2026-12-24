// Package test 验证前端首批接入的配置、具体 HTTP 契约与真实服务链。
package test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/api/openapi"
	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/tenant"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
	"gorm.io/gorm"
)

// applyFrontendParamNavigation 为内存服务链幂等注入与 PostgreSQL 000002_reference_seed 一致的参数导航种子。
func applyFrontendParamNavigation(t *testing.T, db *gorm.DB) {
	t.Helper()
	require.NoError(t, db.Exec(`INSERT INTO blade_menu (id, parent_id, code, name, path, component, icon, sort, category, action, status, is_deleted) VALUES
		(1123598815738675206, 1123598815738675200, 'param', '参数管理', '/system/param', 'views/system/param', 'el-icon-setting', 6, 1, '', 1, 0),
		(1123598815738675347, 1123598815738675206, 'rbac_param_list', '参数查询', '', '', '', 0, 2, 'param:list', 1, 0),
		(1123598815738675327, 1123598815738675206, 'gw_param_add', '参数提交(网关权限)', '', '', '', 7, 2, 'param:add', 1, 0),
		(1123598815738675328, 1123598815738675206, 'gw_param_delete', '参数删除(网关权限)', '', '', '', 8, 2, 'param:delete', 1, 0)
		ON CONFLICT (id) DO NOTHING`).Error)
	for _, grant := range []struct {
		id     int64
		menuID int64
	}{
		{1123598817738675100, 1123598815738675206},
		{1123598817738675101, 1123598815738675347},
		{1123598817738675102, 1123598815738675327},
		{1123598817738675103, 1123598815738675328},
		{1123598817738675104, 1123598815738675200},
	} {
		require.NoError(t, db.Exec(`INSERT INTO blade_role_menu (id, role_id, menu_id)
			SELECT ?, r.id, ? FROM blade_role r
			WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
			  AND EXISTS (SELECT 1 FROM blade_menu WHERE id = ?)
			  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = ?)
			  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = ?)`,
			grant.id, grant.menuID, grant.menuID, grant.menuID, grant.id).Error)
	}
}

// TestFrontendBatch1_ParamNavigationSeed 验证 PostgreSQL 000002_reference_seed 与内存注入助手仅补齐默认超管参数导航，不向普通或其他租户扩权。
func TestFrontendBatch1_ParamNavigationSeed(t *testing.T) {
	seedRaw, err := os.ReadFile("../../../deploy/sql/postgresql/migrations/000002_reference_seed.up.sql")
	require.NoError(t, err)
	seedSQL := string(seedRaw)
	require.Contains(t, seedSQL, "(1123598815738675206, 1123598815738675200, 'param', '参数管理', '', '/system/param', 'views/system/param', 'el-icon-setting', 6, 1, '', 1, 0)")
	require.Contains(t, seedSQL, "(1123598815738675347, 1123598815738675206, 'rbac_param_list', '参数查询', '', '', '', '', 0, 2, 'param:list', 1, 0)")
	require.Contains(t, seedSQL, "(1123598815738675327, 1123598815738675206, 'gw_param_add', '参数提交(网关权限)', 'button', '', '', '', 7, 2, 'param:add', 1, 0)")
	require.Contains(t, seedSQL, "(1123598815738675328, 1123598815738675206, 'gw_param_delete', '参数删除(网关权限)', 'button', '', '', '', 8, 2, 'param:delete', 1, 0)")
	for _, menuID := range []string{"1123598815738675206", "1123598815738675347", "1123598815738675327", "1123598815738675328"} {
		require.Contains(t, seedSQL, "1123598816738675201, "+menuID)
	}

	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	defer func() {
		sqlDB, closeErr := db.DB()
		require.NoError(t, closeErr)
		require.NoError(t, sqlDB.Close())
	}()
	require.NoError(t, db.Exec(`CREATE TABLE blade_role (
		id bigint NOT NULL PRIMARY KEY,
		tenant_id varchar(12) NOT NULL DEFAULT '000000',
		role_name varchar(50) NOT NULL,
		role_alias varchar(50) NOT NULL,
		is_deleted smallint DEFAULT 0
	)`).Error)
	require.NoError(t, db.Exec(`CREATE TABLE blade_menu (
		id bigint NOT NULL PRIMARY KEY,
		parent_id bigint DEFAULT 0,
		code varchar(100) NOT NULL,
		name varchar(100) NOT NULL,
		path varchar(255) DEFAULT '',
		component varchar(255) DEFAULT '',
		icon varchar(100) DEFAULT '',
		sort integer DEFAULT 0,
		category integer DEFAULT 1,
		action varchar(255) DEFAULT '',
		status smallint DEFAULT 1,
		is_deleted smallint DEFAULT 0
	)`).Error)
	require.NoError(t, db.Exec(`CREATE TABLE blade_role_menu (
		id bigint NOT NULL PRIMARY KEY,
		role_id bigint NOT NULL,
		menu_id bigint NOT NULL
	)`).Error)
	require.NoError(t, db.Exec(`INSERT INTO blade_role (id, tenant_id, role_name, role_alias) VALUES
		(1123598816738675201, '000000', '默认超管', 'administrator'),
		(1123598816738675202, '000000', '普通角色', 'user'),
		(2123598816738675201, '100001', '其他租户管理员', 'administrator')`).Error)
	require.NoError(t, db.Exec(`INSERT INTO blade_menu (id, parent_id, code, name, category) VALUES
		(1123598815738675200, 0, 'system', '系统管理', 1)`).Error)
	applyFrontendParamNavigation(t, db)
	applyFrontendParamNavigation(t, db)
	var menu struct {
		Path      string
		Component string
	}
	require.NoError(t, db.Table("blade_menu").Where("id = ?", int64(1123598815738675206)).First(&menu).Error)
	require.Equal(t, "/system/param", menu.Path)
	require.Equal(t, "views/system/param", menu.Component)
	var grants int64
	require.NoError(t, db.Table("blade_role_menu").Where("role_id = ?", int64(1123598816738675201)).Count(&grants).Error)
	require.EqualValues(t, 5, grants)
	require.NoError(t, db.Table("blade_role_menu").Where("role_id <> ?", int64(1123598816738675201)).Count(&grants).Error)
	require.Zero(t, grants, "参数导航注入不得向普通或其他租户角色隐式扩权")
}

// TestFrontendBatch1_ConcreteSchemas 验证首批 API 的可消费 DTO 与后端实际响应边界。
func TestFrontendBatch1_ConcreteSchemas(t *testing.T) {
	var doc struct {
		Components struct {
			Schemas map[string]map[string]any `yaml:"schemas"`
		} `yaml:"components"`
		Paths map[string]map[string]struct {
			Summary     string `yaml:"summary"`
			RequestBody struct {
				Content map[string]struct {
					Schema map[string]any `yaml:"schema"`
				} `yaml:"content"`
			} `yaml:"requestBody"`
			Responses map[string]struct {
				Content map[string]struct {
					Schema map[string]any `yaml:"schema"`
				} `yaml:"content"`
			} `yaml:"responses"`
		} `yaml:"paths"`
	}
	require.NoError(t, yaml.Unmarshal(openapi.SpecYAML, &doc))
	for path, method := range map[string]string{
		"/blade-auth/oauth/captcha":       "get",
		"/blade-auth/oauth/token":         "post",
		"/blade-auth/oauth/refresh-token": "post",
		"/blade-auth/oauth/logout":        "post",
		"/blade-system/user/info":         "get",
		"/blade-system/menu/routes":       "get",
		"/blade-system/menu/tree":         "get",
		"/blade-system/param/list":        "get",
		"/blade-system/param/submit":      "post",
		"/blade-system/param/remove":      "post",
	} {
		t.Run(method+path, func(t *testing.T) {
			op := doc.Paths[path][method]
			schema := op.Responses["200"].Content["application/json"].Schema
			require.NotEmpty(t, schema, "必须提供具体响应Schema")
			require.NotEmpty(t, schema["$ref"], "响应必须复用有类型的统一响应")
			if method == "post" {
				require.NotEmpty(t, op.RequestBody.Content["application/json"].Schema["$ref"], "写操作必须定义请求DTO")
			}
		})
	}
	properties := func(name string) map[string]any {
		t.Helper()
		props, ok := doc.Components.Schemas[name]["properties"].(map[string]any)
		require.True(t, ok, name)
		return props
	}
	for _, pair := range [][2]string{
		{"GetCaptchaResponse", "captcha_key"},
		{"AuthV1_TokenResult", "access_token"},
		{"AuthV1_TokenResult", "expires_in"},
		{"GetUserResponse", "user"},
		{"GetUserResponse", "roles"},
		{"GetUserResponse", "permissions"},
		{"GetUserRoutesResponse", "routes"},
		{"GetUserRoutesResponse", "buttons"},
		{"ParamInfo", "param_name"},
		{"SaveParamRequest", "param_value"},
	} {
		require.Contains(t, properties(pair[0]), pair[1])
	}
	userIDSchema, ok := properties("UserInfo")["id"].(map[string]any)
	require.True(t, ok, "UserInfo.id schema")
	require.Equal(t, "string", userIDSchema["type"])
	require.NotContains(t, properties("MenuInfo"), "children", "菜单接口实际输出平铺数据")
	require.Contains(t, properties("UserInfo"), "avatar", "工单40已补齐用户头像字段契约")
	require.NotContains(t, doc.Paths["/blade-system/user/info"]["get"].Summary, "指定用户")
}

// TestFrontendBatch1_LocalAndMinimalUpstreams 验证本地与最小编排均声明四个业务域。
func TestFrontendBatch1_LocalAndMinimalUpstreams(t *testing.T) {
	local, err := os.ReadFile("../etc/gateway.yaml")
	require.NoError(t, err)
	var gateway struct {
		Upstreams map[string]struct {
			Target string `yaml:"Target"`
		} `yaml:"Upstreams"`
	}
	require.NoError(t, yaml.Unmarshal(local, &gateway))
	for _, domain := range []string{"Auth", "System", "Desk", "Resource"} {
		require.NotEmpty(t, gateway.Upstreams[domain].Target, domain)
	}
	manifest, err := os.ReadFile("../../../deploy/docker-compose/minimal.yml")
	require.NoError(t, err)
	var compose struct {
		Services map[string]struct {
			Environment map[string]string `yaml:"environment"`
			DependsOn   map[string]any    `yaml:"depends_on"`
			Command     []string          `yaml:"command"`
		} `yaml:"services"`
	}
	require.NoError(t, yaml.Unmarshal(manifest, &compose))
	for _, service := range []string{"auth", "system", "desk", "resource", "ai", "commerce", "vpn"} {
		require.Contains(t, compose.Services, service)
		require.Contains(t, compose.Services["gateway"].DependsOn, service)
	}
	require.Contains(t, compose.Services, "hydra")
	require.Contains(t, compose.Services, "rpc-bootstrap")
	require.Equal(t, []string{"-f", "/app/bootstrap/nacos.yaml"}, compose.Services["gateway"].Command)
	require.Contains(t, compose.Services["gateway"].DependsOn, "nacos-publish")
	require.Contains(t, compose.Services["gateway"].DependsOn, "rpc-bootstrap")
	for name := range compose.Services["gateway"].Environment {
		require.False(t, strings.HasPrefix(name, "UPSTREAM_"), name)
		require.False(t, strings.HasPrefix(name, "BLADE_RPC_"), name)
	}

	var remote struct {
		Upstreams map[string]struct {
			Enabled bool   `yaml:"Enabled"`
			Target  string `yaml:"Target"`
		} `yaml:"Upstreams"`
		BrowserSession struct {
			Enabled     bool `yaml:"Enabled"`
			Development bool `yaml:"Development"`
		} `yaml:"BrowserSession"`
	}
	rendered, err := pkgconfig.RenderServiceNacosConfig("../../../deploy/nacos", "compose", "dev", "gateway")
	require.NoError(t, err)
	require.NoError(t, yaml.Unmarshal([]byte(rendered.Content), &remote))
	for _, service := range []string{"Desk", "Resource", "AI", "Commerce", "VPN"} {
		require.True(t, remote.Upstreams[service].Enabled, service)
		require.Empty(t, remote.Upstreams[service].Target, service)
	}
	require.True(t, remote.BrowserSession.Enabled)
	require.True(t, remote.BrowserSession.Development)
}

// runFrontendParamClosure 在真实 Gateway→gRPC→System 链上验证参数管理角色和租户边界。
func runFrontendParamClosure(t *testing.T, db *gorm.DB, serve func(http.ResponseWriter, *http.Request), login func(*testing.T, string, string, string) (string, string)) {
	t.Helper()
	// 合成测试账号仅存在于本用例的 SQLite 内存库，沿用已有夹具哈希，不触碰实际用户数据。
	require.NoError(t, db.Exec(`INSERT INTO blade_role (id, tenant_id, parent_id, role_name, role_alias, data_scope_type, sort, is_deleted) VALUES
		(1123598816738675250, '000000', 0, '参数只读', 'param_reader', 1, 10, 0),
		(1123598816738675251, '000000', 0, '参数维护', 'param_writer', 3, 11, 0)`).Error)
	require.NoError(t, db.Exec(`INSERT INTO blade_user (id, tenant_id, account, password, name, dept_id, role_id, status, is_deleted)
		SELECT 1123598821738675250, tenant_id, 'param_reader', password, '参数只读', dept_id, '1123598816738675250', 1, 0 FROM blade_user WHERE account = 'admin' AND tenant_id = '000000'`).Error)
	require.NoError(t, db.Exec(`INSERT INTO blade_user (id, tenant_id, account, password, name, dept_id, role_id, status, is_deleted)
		SELECT 1123598821738675251, tenant_id, 'param_writer', password, '参数维护', dept_id, '1123598816738675251', 1, 0 FROM blade_user WHERE account = 'admin' AND tenant_id = '000000'`).Error)
	require.NoError(t, db.Exec(`INSERT INTO blade_menu (id, parent_id, code, name, category, action, sort, is_deleted) VALUES
		(1123598815738675350, 1123598815738675200, 'param_list', '参数查询', 2, 'param:list', 1, 0),
		(1123598815738675351, 1123598815738675200, 'param_add', '参数提交', 2, 'param:add', 2, 0),
		(1123598815738675352, 1123598815738675200, 'param_delete', '参数删除', 2, 'param:delete', 3, 0),
		(1123598815738675353, 1123598815738675200, 'legacy_param_add', '不等价旧权限', 2, 'system:param:add', 4, 0)`).Error)
	require.NoError(t, db.Exec(`INSERT INTO blade_role_menu (id, role_id, menu_id) VALUES
		(1123598817738675350, 1123598816738675250, 1123598815738675350),
		(1123598817738675351, 1123598816738675250, 1123598815738675353),
		(1123598817738675352, 1123598816738675251, 1123598815738675350),
		(1123598817738675353, 1123598816738675251, 1123598815738675351),
		(1123598817738675354, 1123598816738675251, 1123598815738675352)`).Error)
	reader, _ := login(t, "000000", "param_reader", "admin123")
	writer, _ := login(t, "000000", "param_writer", "admin123")
	admin, _ := login(t, "000000", "admin", "admin123")
	otherTenant, _ := login(t, "100001", "tenant_a_admin", "admin123")
	request := func(method, path, token, tenantID string, payload any) (int, map[string]any) {
		t.Helper()
		body, err := json.Marshal(payload)
		require.NoError(t, err)
		req := httptest.NewRequest(method, path, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Blade-Auth", "bearer "+token)
		req.Header.Set(tenant.HeaderTenantID, tenantID)
		w := httptest.NewRecorder()
		serve(w, req)
		var result map[string]any
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
		return w.Code, result
	}
	payload := map[string]any{"param_name": "首批联调参数", "param_key": "batch1.fixture", "param_value": "initial"}
	_, navigation := request(http.MethodGet, "/blade-system/menu/routes", admin, "000000", nil)
	menuData := navigation["data"].(map[string]any)
	routes := menuData["routes"].([]any)
	var foundParam, foundSystem bool
	for _, row := range routes {
		node := row.(map[string]any)
		if node["path"] == "/system/param" {
			foundParam = true
			require.Equal(t, "views/system/param", node["component"])
		}
		foundSystem = foundSystem || node["path"] == "/system"
	}
	require.True(t, foundSystem, "默认超管导航必须包含父级系统菜单")
	require.True(t, foundParam, "参数页必须能从真实后端菜单进入")
	require.Contains(t, menuData["buttons"], "param:list")
	require.Contains(t, menuData["buttons"], "param:add")
	require.Contains(t, menuData["buttons"], "param:delete")
	status, result := request(http.MethodPost, "/blade-system/param/submit", reader, "000000", payload)
	require.Equal(t, http.StatusForbidden, status, "system:param:add不得隐式等价param:add")
	require.Equal(t, false, result["success"])
	status, result = request(http.MethodPost, "/blade-system/param/submit", writer, "000000", payload)
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, true, result["success"])
	data := result["data"].(map[string]any)
	id, ok := data["id"].(string)
	require.True(t, ok, "创建结果必须保留雪花ID字符串精度")
	payload["id"] = id
	payload["param_value"] = "updated"
	_, result = request(http.MethodPost, "/blade-system/param/submit", writer, "000000", payload)
	require.Equal(t, true, result["success"])
	_, result = request(http.MethodGet, "/blade-system/param/list?current=1&size=10&param_key=batch1.fixture", reader, "000000", nil)
	page := result["data"].(map[string]any)
	require.EqualValues(t, 1, page["total"])
	rows := page["records"].([]any)
	require.Equal(t, id, rows[0].(map[string]any)["id"])
	require.Equal(t, "updated", rows[0].(map[string]any)["param_value"])
	_, result = request(http.MethodGet, "/blade-system/param/list?param_key=batch1.fixture", otherTenant, "100001", nil)
	require.EqualValues(t, 0, result["data"].(map[string]any)["total"])
	status, result = request(http.MethodGet, "/blade-system/param/list", writer, "100001", nil)
	require.Equal(t, http.StatusOK, status) // 业务403保持统一响应，不能被当作成功。
	require.EqualValues(t, 403, result["code"])
	_, result = request(http.MethodPost, "/blade-system/param/remove", writer, "000000", map[string]any{"ids": []string{id}})
	require.EqualValues(t, 1, result["data"].(map[string]any)["affected"])
	_, result = request(http.MethodGet, "/blade-system/param/list?param_key=batch1.fixture", reader, "000000", nil)
	require.EqualValues(t, 0, result["data"].(map[string]any)["total"])

	// 联调账号同时覆盖五级DataScope：全部、自定义部门、本部门、部门及子部门、仅本人。
	require.NoError(t, db.Exec(`INSERT INTO blade_menu (id, parent_id, code, name, category, action, is_deleted)
		VALUES (1123598815738675354, 1123598815738675200, 'batch1_user_list', '用户查询夹具', 2, 'user:list', 0)`).Error)
	for scopeType := 1; scopeType <= 5; scopeType++ {
		roleID := int64(1123598816738675270 + scopeType)
		userID := int64(1123598821738675270 + scopeType)
		account := fmt.Sprintf("batch1_scope_%d", scopeType)
		require.NoError(t, db.Exec(`INSERT INTO blade_role (id, tenant_id, parent_id, role_name, role_alias, data_scope_type, data_scope_dept_ids, sort, is_deleted)
			VALUES (?, '000000', 0, ?, ?, ?, '1123598813738675201', 20, 0)`, roleID, account, account, scopeType).Error)
		require.NoError(t, db.Exec(`INSERT INTO blade_user (id, tenant_id, account, password, name, dept_id, role_id, create_user, status, is_deleted)
			SELECT ?, tenant_id, ?, password, ?, dept_id, ?, ?, 1, 0 FROM blade_user WHERE account = 'admin' AND tenant_id = '000000'`, userID, account, account, fmt.Sprint(roleID), userID).Error)
		require.NoError(t, db.Exec(`INSERT INTO blade_role_menu (id, role_id, menu_id) VALUES (?, ?, 1123598815738675354)`, int64(1123598817738675370+scopeType), roleID).Error)
		scopeToken, _ := login(t, "000000", account, "admin123")
		_, scoped := request(http.MethodGet, "/blade-system/user/list?current=1&size=100", scopeToken, "000000", nil)
		require.Equal(t, true, scoped["success"], account)
		scopedRows := scoped["data"].(map[string]any)["records"].([]any)
		require.NotEmpty(t, scopedRows, account)
		if scopeType == 5 {
			require.Len(t, scopedRows, 1)
			require.Equal(t, fmt.Sprint(userID), scopedRows[0].(map[string]any)["id"])
		}
	}
}
