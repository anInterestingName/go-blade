// Package test 验证前端第二批工单（07-12：部门树、数据字典、岗位、角色CRUD、角色菜单回读与五级DataScope）的网关契约、迁移种子及真实服务链闭环。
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

	"github.com/go-blade/api/openapi"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

// TestFrontendBatch2_ConcreteSchemas 验证工单 07-12 所有网关端点均定义了具体 Request/Response Schema。
func TestFrontendBatch2_ConcreteSchemas(t *testing.T) {
	var doc struct {
		Components struct {
			Schemas map[string]map[string]any `yaml:"schemas"`
		} `yaml:"components"`
		Paths map[string]map[string]struct {
			RequestBody struct {
				Required bool `yaml:"required"`
				Content  map[string]struct {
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

	endpoints := []struct {
		path   string
		method string
	}{
		{"/blade-system/dept/tree", "get"},
		{"/blade-system/dept/submit", "post"},
		{"/blade-system/dept/remove", "post"},
		{"/blade-system/dict/list", "get"},
		{"/blade-system/dict/submit", "post"},
		{"/blade-system/dict/remove", "post"},
		{"/blade-system/post/list", "get"},
		{"/blade-system/post/submit", "post"},
		{"/blade-system/post/remove", "post"},
		{"/blade-system/role/list", "get"},
		{"/blade-system/role/submit", "post"},
		{"/blade-system/role/remove", "post"},
		{"/blade-system/role/menu-keys", "get"},
		{"/blade-system/role/grant", "post"},
		{"/blade-system/role/grant-datascope", "post"},
	}

	for _, ep := range endpoints {
		t.Run(ep.method+" "+ep.path, func(t *testing.T) {
			op := doc.Paths[ep.path][ep.method]
			respSchema := op.Responses["200"].Content["application/json"].Schema
			require.NotEmpty(t, respSchema, "%s %s 缺少 200 响应 Schema", ep.method, ep.path)
			require.NotEmpty(t, respSchema["$ref"], "%s %s 响应必须引用组件 Schema", ep.method, ep.path)
			if ep.method == "post" {
				reqSchema := op.RequestBody.Content["application/json"].Schema
				require.NotEmpty(t, reqSchema["$ref"], "%s %s 写请求必须引用请求 DTO Schema", ep.method, ep.path)
			}
		})
	}

	expectedSchemas := []string{
		"DeptInfo", "SaveDeptRequest", "GetDeptTreeResponse", "GetDeptTreeResponseVOResponse",
		"DictInfo", "SaveDictRequest", "ListDictsResponse", "ListDictsResponseVOResponse",
		"PostInfo", "SavePostRequest", "ListPostsResponse", "ListPostsResponseVOResponse",
		"RoleInfo", "SaveRoleRequest", "ListRolesResponse", "ListRolesResponseVOResponse",
		"GetRoleMenuIdsResponse", "GetRoleMenuIdsResponseVOResponse",
		"GrantRoleMenusRequest", "GrantRoleMenusResponseResponse",
		"GrantRoleDataScopeRequest", "GrantRoleDataScopeResponseResponse",
	}
	for _, s := range expectedSchemas {
		require.Contains(t, doc.Components.Schemas, s, "缺少组件 Schema: %s", s)
	}
}

// TestFrontendBatch2_PostgreSQLReferenceSeed_PostNavigationAndDicts 验证 PostgreSQL 000002_reference_seed 与 000003_dict_value_en 覆盖岗位导航、超管授权与字典种子。
func TestFrontendBatch2_PostgreSQLReferenceSeed_PostNavigationAndDicts(t *testing.T) {
	seedRaw, err := os.ReadFile("../../../deploy/sql/postgresql/migrations/000002_reference_seed.up.sql")
	require.NoError(t, err)
	seedSQL := string(seedRaw)

	dictEnRaw, err := os.ReadFile("../../../deploy/sql/postgresql/migrations/000003_dict_value_en.up.sql")
	require.NoError(t, err)
	dictEnSQL := string(dictEnRaw)

	// 1. 校验岗位菜单及 post:add / post:delete 按钮归属到岗位菜单 1123598815738675207 下
	assert.Contains(t, seedSQL, "(1123598815738675207, 1123598815738675200, 'post', '岗位管理', '', '/system/post', 'views/system/post', 'el-icon-Briefcase', 7, 1, '', 1, 0)")
	assert.Contains(t, seedSQL, "(1123598815738675335, 1123598815738675207, 'gw_post_add', '岗位提交(网关权限)', 'button', '', '', '', 12, 2, 'post:add', 1, 0)")
	assert.Contains(t, seedSQL, "(1123598815738675336, 1123598815738675207, 'gw_post_delete', '岗位删除(网关权限)', 'button', '', '', '', 13, 2, 'post:delete', 1, 0)")

	// 2. 校验默认管理租户超管 1123598816738675201 关联新增菜单及按钮，且种子中不包含普通角色隐式扩权
	for _, mid := range []string{
		"1123598815738675207",
		"1123598815738675335",
		"1123598815738675336",
		"1123598815738675343",
		"1123598815738675344",
	} {
		assert.Contains(t, seedSQL, "1123598816738675201, "+mid+")", "administrator 缺少菜单关联 %s", mid)
		assert.NotContains(t, seedSQL, "1123598816738675202, "+mid+")", "普通角色不应被授予菜单关联 %s", mid)
	}

	// 3. 校验 post_category (1根 + 4子项 = 5) 与 data_scope_type (1根 + 5子项 = 6) 字典种子及英文标签
	assert.Equal(t, 5, strings.Count(seedSQL, "'post_category'"))
	assert.Equal(t, 6, strings.Count(seedSQL, "'data_scope_type'"))
	assert.Contains(t, dictEnSQL, "'post_category'")
	assert.Contains(t, dictEnSQL, "'data_scope_type'")
}

// TestGateway_Batch2_RoleMenuKeys_DataScope_And_TreeProtections 在真实 Gateway->gRPC->System 链上验证工单 07-12 核心闭环。
func TestGateway_Batch2_RoleMenuKeys_DataScope_And_TreeProtections(t *testing.T) {
	g := newRegressionGateway(t)
	_ = regressionTenant(t, g, "000000")
	_ = regressionTenant(t, g, "100001")

	doJSON := func(tenantID, token, method, path string, payload any) (int, map[string]any) {
		t.Helper()
		var bodyBytes []byte
		if payload != nil {
			var err error
			bodyBytes, err = json.Marshal(payload)
			require.NoError(t, err)
		}
		req := httptest.NewRequest(method, path, bytes.NewReader(bodyBytes))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Blade-Auth", "bearer "+token)
		req.Header.Set(tenant.HeaderTenantID, tenantID)
		w := httptest.NewRecorder()
		g.server.ServeHTTP(w, req)
		var out map[string]any
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &out), "raw body: %s", w.Body.String())
		return w.Code, out
	}

	adminCtx := regressionTenant(t, g, "000000")
	adminClaims := jwt.FromClaims(adminCtx)
	adminTokObj, err := g.jwt.GenerateToken(jwt.TokenPayload{
		TenantID: "000000",
		UserID:   adminClaims.UserID,
		RoleID:   adminClaims.RoleID,
		RoleName: "administrator",
		Account:  "admin",
	})
	require.NoError(t, err)
	adminTok := adminTokObj.AccessToken

	otherCtx := regressionTenant(t, g, "100001")
	otherClaims := jwt.FromClaims(otherCtx)
	otherTokObj, err := g.jwt.GenerateToken(jwt.TokenPayload{
		TenantID: "100001",
		UserID:   otherClaims.UserID,
		RoleID:   otherClaims.RoleID,
		RoleName: "administrator",
		Account:  "tenant_a_admin",
	})
	require.NoError(t, err)
	otherTok := otherTokObj.AccessToken

	// 1. 部门树防环与含子部门删除拒绝 (HTTP 闭环)
	_, rootDeptRes := doJSON("000000", adminTok, http.MethodPost, "/blade-system/dept/submit", map[string]any{
		"dept_name": "总部",
		"full_name": "集团总部",
		"sort":      1,
	})
	require.Equal(t, true, rootDeptRes["success"])
	deptRootID := rootDeptRes["data"].(map[string]any)["id"].(string)

	_, subDeptRes := doJSON("000000", adminTok, http.MethodPost, "/blade-system/dept/submit", map[string]any{
		"parent_id": deptRootID,
		"dept_name": "研发一部",
		"sort":      1,
	})
	require.Equal(t, true, subDeptRes["success"])
	deptSubID := subDeptRes["data"].(map[string]any)["id"].(string)

	_, grandDeptRes := doJSON("000000", adminTok, http.MethodPost, "/blade-system/dept/submit", map[string]any{
		"parent_id": deptSubID,
		"dept_name": "研发一组",
		"sort":      1,
	})
	require.Equal(t, true, grandDeptRes["success"])
	deptGrandID := grandDeptRes["data"].(map[string]any)["id"].(string)

	_, financeDeptRes := doJSON("000000", adminTok, http.MethodPost, "/blade-system/dept/submit", map[string]any{
		"parent_id": deptRootID,
		"dept_name": "财务部",
		"sort":      2,
	})
	require.Equal(t, true, financeDeptRes["success"])
	deptFinanceID := financeDeptRes["data"].(map[string]any)["id"].(string)

	// 尝试将总部父节点设为后代节点 -> 400 RequestParamError
	_, cycleDeptRes := doJSON("000000", adminTok, http.MethodPost, "/blade-system/dept/submit", map[string]any{
		"id":        deptRootID,
		"parent_id": deptGrandID,
		"dept_name": "总部",
	})
	assert.Equal(t, false, cycleDeptRes["success"])
	assert.EqualValues(t, xerr.RequestParamError, cycleDeptRes["code"])

	// 尝试删除含子节点的研发一部 -> 400 RequestParamError
	_, delParentDeptRes := doJSON("000000", adminTok, http.MethodPost, "/blade-system/dept/remove", map[string]any{
		"ids": []string{deptSubID},
	})
	assert.Equal(t, false, delParentDeptRes["success"])
	assert.EqualValues(t, xerr.RequestParamError, delParentDeptRes["code"])
	assert.Contains(t, delParentDeptRes["msg"], "存在子部门")

	// 2. 数据字典防环与含子字典删除拒绝
	_, dictRootRes := doJSON("000000", adminTok, http.MethodPost, "/blade-system/dict/submit", map[string]any{
		"code":       "batch2_dict",
		"dict_key":   "-1",
		"dict_value": "测试字典",
	})
	require.Equal(t, true, dictRootRes["success"])
	dictRootID := dictRootRes["data"].(map[string]any)["id"].(string)

	_, dictItemRes := doJSON("000000", adminTok, http.MethodPost, "/blade-system/dict/submit", map[string]any{
		"parent_id":     dictRootID,
		"code":          "batch2_dict",
		"dict_key":      "0",
		"dict_value":    "零值选项",
		"dict_value_en": "Zero option",
	})
	require.Equal(t, true, dictItemRes["success"])
	dictItemID := dictItemRes["data"].(map[string]any)["id"].(string)

	_, bilingual := doJSON("000000", adminTok, http.MethodGet, "/blade-system/dict/list?dict_value=zero", nil)
	require.Equal(t, true, bilingual["success"])
	options := bilingual["data"].(map[string]any)["records"].([]any)
	require.Len(t, options, 1)
	row := options[0].(map[string]any)
	require.Equal(t, dictItemID, row["id"])
	require.Equal(t, "零值选项", row["dict_value"])
	require.Equal(t, "Zero option", row["dict_value_en"])

	_, cycleDictRes := doJSON("000000", adminTok, http.MethodPost, "/blade-system/dict/submit", map[string]any{
		"id":         dictRootID,
		"parent_id":  dictItemID,
		"code":       "batch2_dict",
		"dict_key":   "-1",
		"dict_value": "测试字典",
	})
	assert.Equal(t, false, cycleDictRes["success"])
	assert.EqualValues(t, xerr.RequestParamError, cycleDictRes["code"])

	_, delDictRootRes := doJSON("000000", adminTok, http.MethodPost, "/blade-system/dict/remove", map[string]any{
		"ids": []string{dictRootID},
	})
	assert.Equal(t, false, delDictRootRes["success"])
	assert.EqualValues(t, xerr.RequestParamError, delDictRootRes["code"])

	// 3. 角色菜单回读 GET /blade-system/role/menu-keys 与 POST /blade-system/role/grant 读写闭环
	require.NoError(t, g.db.Exec(`INSERT INTO blade_menu (id, parent_id, code, name, path, component, category, action, is_deleted) VALUES
		(1123598815738679001, 0, 'sys_root', '系统', '/sys', 'Layout', 1, '', 0),
		(1123598815738679002, 1123598815738679001, 'btn_user_list', '用户列表', '', '', 2, 'user:list', 0),
		(1123598815738679003, 1123598815738679001, 'btn_role_grant', '角色授权', '', '', 2, 'role:grant', 0)`).Error)

	_, roleRes := doJSON("000000", adminTok, http.MethodPost, "/blade-system/role/submit", map[string]any{
		"role_name":  "业务主管",
		"role_alias": "biz_lead",
		"sort":       1,
	})
	require.Equal(t, true, roleRes["success"])
	roleID := roleRes["data"].(map[string]any)["id"].(string)

	// 外租户创建角色用于跨租户隔离验证
	_, otherRoleRes := doJSON("100001", otherTok, http.MethodPost, "/blade-system/role/submit", map[string]any{
		"role_name":  "外租户角色",
		"role_alias": "ext_role",
	})
	require.Equal(t, true, otherRoleRes["success"])
	otherRoleID := otherRoleRes["data"].(map[string]any)["id"].(string)

	// 外租户部门用于跨租户 DataScope 拒绝验证
	_, otherDeptRes := doJSON("100001", otherTok, http.MethodPost, "/blade-system/dept/submit", map[string]any{
		"dept_name": "外租户部门",
	})
	require.Equal(t, true, otherDeptRes["success"])
	otherDeptID := otherDeptRes["data"].(map[string]any)["id"].(string)

	// 初始回读 menu-keys 必须返回空数组 [] 而非 null
	_, initKeysRes := doJSON("000000", adminTok, http.MethodGet, "/blade-system/role/menu-keys?role_id="+roleID, nil)
	require.Equal(t, true, initKeysRes["success"])
	initMenuIDs := initKeysRes["data"].(map[string]any)["menu_ids"].([]any)
	assert.Empty(t, initMenuIDs)

	// 非法参数（逗号多ID或非正数）返回 400
	_, badKeysRes := doJSON("000000", adminTok, http.MethodGet, "/blade-system/role/menu-keys?roleIds="+roleID+",123", nil)
	assert.Equal(t, false, badKeysRes["success"])
	assert.EqualValues(t, xerr.RequestParamError, badKeysRes["code"])

	// 跨租户读取外租户角色返回 404 NotFound
	_, crossKeysRes := doJSON("000000", adminTok, http.MethodGet, "/blade-system/role/menu-keys?roleId="+otherRoleID, nil)
	assert.Equal(t, false, crossKeysRes["success"])
	assert.EqualValues(t, xerr.NotFound, crossKeysRes["code"])

	// 执行菜单授权并重新通过 roleIds 参数回读一致
	_, grantRes := doJSON("000000", adminTok, http.MethodPost, "/blade-system/role/grant", map[string]any{
		"role_id":  roleID,
		"menu_ids": []string{"1123598815738679002", "1123598815738679001"},
	})
	require.Equal(t, true, grantRes["success"])

	_, afterGrantKeys := doJSON("000000", adminTok, http.MethodGet, "/blade-system/role/menu-keys?roleIds="+roleID, nil)
	require.Equal(t, true, afterGrantKeys["success"])
	assert.Equal(t, []any{"1123598815738679001", "1123598815738679002"}, afterGrantKeys["data"].(map[string]any)["menu_ids"])

	// 无 role:grant 权限的账号访问 /blade-system/role/menu-keys 被网关 403 拒绝
	_, staffUserRes := doJSON("000000", adminTok, http.MethodPost, "/blade-system/user/submit", map[string]any{
		"account": "scoped_lead",
		"name":    "主管甲",
		"dept_id": deptSubID,
		"role_id": roleID,
		"status":  1,
	})
	require.Equal(t, true, staffUserRes["success"])
	leadUserIDStr := staffUserRes["data"].(map[string]any)["id"].(string)
	var leadUserID int64
	_, err = fmt.Sscan(leadUserIDStr, &leadUserID)
	require.NoError(t, err)

	var deptSubInt int64
	_, err = fmt.Sscan(deptSubID, &deptSubInt)
	require.NoError(t, err)

	leadTokObj, err := g.jwt.GenerateToken(jwt.TokenPayload{
		TenantID: "000000",
		UserID:   leadUserID,
		DeptID:   deptSubInt,
		RoleID:   roleID,
		RoleName: "biz_lead",
		Account:  "scoped_lead",
	})
	require.NoError(t, err)
	leadTok := leadTokObj.AccessToken

	httpStatus, noGrantKeysRes := doJSON("000000", leadTok, http.MethodGet, "/blade-system/role/menu-keys?role_id="+roleID, nil)
	assert.Equal(t, http.StatusForbidden, httpStatus)
	assert.Equal(t, false, noGrantKeysRes["success"])

	// 4. POST /blade-system/role/grant-datascope 校验与五级数据范围真实过滤差异
	// 准备各部门及本人创建的用户样本（统一前缀 ds5_）
	_, uSub := doJSON("000000", adminTok, http.MethodPost, "/blade-system/user/submit", map[string]any{
		"account": "ds5_sub", "name": "研发一部员", "dept_id": deptSubID, "role_id": roleID, "status": 1,
	})
	require.Equal(t, true, uSub["success"])
	_, uGrand := doJSON("000000", adminTok, http.MethodPost, "/blade-system/user/submit", map[string]any{
		"account": "ds5_grand", "name": "研发一组员", "dept_id": deptGrandID, "role_id": roleID, "status": 1,
	})
	require.Equal(t, true, uGrand["success"])
	_, uFinance := doJSON("000000", adminTok, http.MethodPost, "/blade-system/user/submit", map[string]any{
		"account": "ds5_finance", "name": "财务部员", "dept_id": deptFinanceID, "role_id": roleID, "status": 1,
	})
	require.Equal(t, true, uFinance["success"])
	// 插入一条由 leadUserID 本人在外部部门创建的记录，验证仅本人范围 (DataScopeSelf = 5)
	require.NoError(t, g.db.Exec(`INSERT INTO blade_user (id, tenant_id, account, password, name, dept_id, role_id, create_user, status, is_deleted)
		VALUES (1123598821738679999, '000000', 'ds5_self_created', 'fixture', '本人创建员工', ?, ?, ?, 1, 0)`,
		deptFinanceID, roleID, leadUserID).Error)

	// 4a. 自定义范围传入 "0" 或空列表或外租户部门均必须被拒绝
	_, zeroDeptDS := doJSON("000000", adminTok, http.MethodPost, "/blade-system/role/grant-datascope", map[string]any{
		"role_id":         roleID,
		"data_scope_type": int(database.DataScopeCustom),
		"dept_ids":        []string{"0"},
	})
	assert.Equal(t, false, zeroDeptDS["success"])
	assert.EqualValues(t, xerr.RequestParamError, zeroDeptDS["code"])

	_, emptyDeptDS := doJSON("000000", adminTok, http.MethodPost, "/blade-system/role/grant-datascope", map[string]any{
		"role_id":         roleID,
		"data_scope_type": int(database.DataScopeCustom),
		"dept_ids":        []string{},
	})
	assert.Equal(t, false, emptyDeptDS["success"])
	assert.EqualValues(t, xerr.RequestParamError, emptyDeptDS["code"])

	_, crossDeptDS := doJSON("000000", adminTok, http.MethodPost, "/blade-system/role/grant-datascope", map[string]any{
		"role_id":         roleID,
		"data_scope_type": int(database.DataScopeCustom),
		"dept_ids":        []string{otherDeptID},
	})
	assert.Equal(t, false, crossDeptDS["success"])
	assert.EqualValues(t, xerr.RequestParamError, crossDeptDS["code"])

	queryAccounts := func() []string {
		t.Helper()
		_, listRes := doJSON("000000", leadTok, http.MethodGet, "/blade-system/user/list?current=1&size=50&account=ds5_", nil)
		require.Equal(t, true, listRes["success"])
		recs := listRes["data"].(map[string]any)["records"].([]any)
		out := make([]string, 0, len(recs))
		for _, item := range recs {
			out = append(out, item.(map[string]any)["account"].(string))
		}
		return out
	}

	// Level 1: 全部数据 -> 4 条 ds5_ 用户全部可见
	_, ds1 := doJSON("000000", adminTok, http.MethodPost, "/blade-system/role/grant-datascope", map[string]any{
		"role_id":         roleID,
		"data_scope_type": int(database.DataScopeAll),
	})
	require.Equal(t, true, ds1["success"])
	assert.ElementsMatch(t, []string{"ds5_sub", "ds5_grand", "ds5_finance", "ds5_self_created"}, queryAccounts())

	// Level 2: 自定义部门（仅财务部 deptFinanceID）-> 可见财务部下的 ds5_finance 与 ds5_self_created
	_, ds2 := doJSON("000000", adminTok, http.MethodPost, "/blade-system/role/grant-datascope", map[string]any{
		"role_id":         roleID,
		"data_scope_type": int(database.DataScopeCustom),
		"dept_ids":        []string{deptFinanceID},
	})
	require.Equal(t, true, ds2["success"])
	assert.ElementsMatch(t, []string{"ds5_finance", "ds5_self_created"}, queryAccounts())

	// 普通编辑角色不应误清空自定义数据权限
	_, editRoleRes := doJSON("000000", adminTok, http.MethodPost, "/blade-system/role/submit", map[string]any{
		"id":         roleID,
		"role_name":  "业务主管(已编辑)",
		"role_alias": "biz_lead",
		"sort":       2,
	})
	require.Equal(t, true, editRoleRes["success"])
	assert.ElementsMatch(t, []string{"ds5_finance", "ds5_self_created"}, queryAccounts())

	// Level 3: 本级部门（lead 所属 deptSubID）且附带脏 dept_ids -> 必须忽略并清空自定义部门，仅可见 ds5_sub
	_, ds3 := doJSON("000000", adminTok, http.MethodPost, "/blade-system/role/grant-datascope", map[string]any{
		"role_id":         roleID,
		"data_scope_type": int(database.DataScopeDept),
		"dept_ids":        []string{deptFinanceID},
	})
	require.Equal(t, true, ds3["success"])
	assert.ElementsMatch(t, []string{"ds5_sub"}, queryAccounts())

	// 验证 role/list 返回的 data_scope_dept_ids 已被清空
	_, rolePageRes := doJSON("000000", adminTok, http.MethodGet, "/blade-system/role/list?role_alias=biz_lead", nil)
	require.Equal(t, true, rolePageRes["success"])
	roleRow := rolePageRes["data"].(map[string]any)["records"].([]any)[0].(map[string]any)
	assert.EqualValues(t, int(database.DataScopeDept), roleRow["data_scope_type"])
	assert.Empty(t, roleRow["data_scope_dept_ids"])

	// Level 4: 本级及子部门（deptSubID + deptGrandID）-> 可见 ds5_sub 与 ds5_grand
	_, ds4 := doJSON("000000", adminTok, http.MethodPost, "/blade-system/role/grant-datascope", map[string]any{
		"role_id":         roleID,
		"data_scope_type": int(database.DataScopeDeptAndChild),
	})
	require.Equal(t, true, ds4["success"])
	assert.ElementsMatch(t, []string{"ds5_sub", "ds5_grand"}, queryAccounts())

	// Level 5: 仅本人数据 -> 仅可见 create_user = leadUserID 的 ds5_self_created
	_, ds5 := doJSON("000000", adminTok, http.MethodPost, "/blade-system/role/grant-datascope", map[string]any{
		"role_id":         roleID,
		"data_scope_type": int(database.DataScopeSelf),
	})
	require.Equal(t, true, ds5["success"])
	assert.ElementsMatch(t, []string{"ds5_self_created"}, queryAccounts())

	// 已分配给用户的角色删除被拒绝
	_, delBoundRole := doJSON("000000", adminTok, http.MethodPost, "/blade-system/role/remove", map[string]any{
		"ids": []string{roleID},
	})
	assert.Equal(t, false, delBoundRole["success"])
	assert.EqualValues(t, xerr.RequestParamError, delBoundRole["code"])
	assert.Contains(t, delBoundRole["msg"], "角色已分配给用户")
}
