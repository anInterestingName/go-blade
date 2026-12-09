//go:build integration

// Package test 验证核心及扩展管理能力在真实 MySQL 与独立进程中的授权和数据语义。
package test

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/go-blade/pkg/auditlog"
	pkgcaptcha "github.com/go-blade/pkg/captcha"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/xerr"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"golang.org/x/crypto/bcrypt"
)

// TestIntegration_AcceptanceCore 验证普通角色五级数据权限、真实分页、资料白名单和受控日志脱敏。
func TestIntegration_AcceptanceCore(t *testing.T) {
	a := newRuntimeAcceptance(t, "310001", 95001)
	for i, parent := range []int{0, 95100, 0} {
		require.NoError(t, a.db.Exec("INSERT INTO blade_dept (id,tenant_id,parent_id,dept_name,is_deleted) VALUES (?,'310001',?,'合成部门',0)", 95100+i, parent).Error)
	}
	require.NoError(t, a.db.Exec("INSERT INTO blade_role (id,tenant_id,role_name,role_alias,data_scope_type,data_scope_dept_ids,is_deleted) VALUES (95200,'310001','范围读取','scope_reader',1,'95102',0)").Error)
	require.NoError(t, a.db.Exec("INSERT INTO blade_user (id,tenant_id,account,password,name,dept_id,role_id,status,is_deleted) VALUES (95201,'310001','scope_reader','fixture','范围读取',95100,'95200',1,0)").Error)
	require.NoError(t, a.db.Exec("INSERT INTO blade_role_menu (id,role_id,menu_id) SELECT 95200,95200,id FROM blade_menu WHERE action='user:list' AND is_deleted=0 LIMIT 1").Error)
	for i, deptID := range []int{95100, 95100, 95101, 95102} {
		creator := 95001
		if i == 0 {
			creator = 95201
		}
		require.NoError(t, a.db.Exec("INSERT INTO blade_user (id,tenant_id,account,password,name,dept_id,create_user,status,is_deleted) VALUES (?,'310001',?,'fixture','范围目标',?,?,1,0)", 95300+i, fmt.Sprint("scope_target_", i), deptID, creator).Error)
	}
	signer, err := jwt.NewJWTHandler("integration-secret-for-five-services", time.Hour, 24*time.Hour, "blade")
	require.NoError(t, err)
	tokens, err := signer.GenerateToken(jwt.TokenPayload{TenantID: a.tenant, UserID: 95201, RoleID: "95200", RoleName: "scope_reader", DeptID: 95100})
	require.NoError(t, err)
	reader := *a
	reader.token = tokens.AccessToken
	for i, expected := range []int{4, 1, 2, 3, 1} {
		require.NoError(t, a.db.Exec("UPDATE blade_role SET data_scope_type=? WHERE id=95200", i+1).Error)
		result := reader.request(http.MethodGet, "/blade-system/user/list?account=scope_target&current=1&size=100", nil)
		require.True(t, result.Success, "scope=%d %s", i+1, result.Msg)
		var page response.IPage[map[string]any]
		require.NoError(t, json.Unmarshal(result.Data, &page))
		require.EqualValues(t, expected, page.Total, "scope=%d", i+1)
	}
	require.NoError(t, a.db.Exec("UPDATE blade_role SET data_scope_type=1 WHERE id=95200").Error)
	page := reader.request(http.MethodGet, "/blade-system/user/list?account=scope_target&current=2&size=2", nil)
	require.True(t, page.Success, page.Msg)
	var paged response.IPage[map[string]any]
	require.NoError(t, json.Unmarshal(page.Data, &paged))
	require.EqualValues(t, 4, paged.Total)
	require.Len(t, paged.Records, 2)
	blocked := reader.request(http.MethodPost, "/blade-system/user/update-info", map[string]any{"name": "越权", "role_id": "95002"})
	require.Equal(t, xerr.Forbidden, blocked.Code)
	profile := reader.request(http.MethodPost, "/blade-system/user/update-info", map[string]any{"name": "合成新昵称", "real_name": "合成姓名", "phone": "13900000001"})
	require.True(t, profile.Success, profile.Msg)
	report := reader.request(http.MethodPost, "/blade-system/log/usual/report", map[string]any{"logs": []map[string]any{{"type": "error", "message": "password=SyntheticPassword bearer synthetic-token", "url": "http://example.invalid/test?token=synthetic-leak", "info": map[string]string{"token": "synthetic-private"}}}})
	require.True(t, report.Success, report.Msg)
	logs := a.request(http.MethodGet, "/blade-system/log/usual/list?current=1&size=100", nil)
	require.True(t, logs.Success, logs.Msg)
	for _, secret := range []string{"SyntheticPassword", "synthetic-token", "synthetic-leak", "synthetic-private"} {
		require.NotContains(t, string(logs.Data), secret)
	}
	require.Contains(t, string(logs.Data), "******")
	readback := a.request(http.MethodGet, "/blade-system/role/menu-keys?roleId=95200", nil)
	require.True(t, readback.Success, readback.Msg)
	require.NotEmpty(t, string(readback.Data))
	t.Log("真实 MySQL：普通角色五级DataScope、分页、资料白名单及日志脱敏通过")
}

// TestIntegration_AcceptanceRegistration 验证注册开关、图形码消费、邮箱证明必需及普通账号失败锁。
func TestIntegration_AcceptanceRegistration(t *testing.T) {
	a := newRuntimeAcceptance(t, "310002", 96001)
	require.NoError(t, a.db.Exec("INSERT INTO blade_tenant (id,tenant_id,tenant_name,status,is_deleted) VALUES (96003,'310002','合成注册租户',1,0)").Error)
	require.NoError(t, a.db.Exec("INSERT INTO blade_role (id,tenant_id,role_name,role_alias,data_scope_type,is_deleted) VALUES (96004,'310002','普通用户','user',5,0)").Error)
	rds := zeroredis.MustNewRedis(zeroredis.RedisConf{Host: os.Getenv("BLADE_TEST_REDIS_ADDR"), Type: zeroredis.NodeType})
	captcha := a.request(http.MethodGet, "/blade-auth/oauth/captcha", nil)
	require.True(t, captcha.Success, captcha.Msg)
	var data struct {
		Key string `json:"captcha_key"`
	}
	require.NoError(t, json.Unmarshal(captcha.Data, &data))
	code, err := rds.GetCtx(t.Context(), pkgcaptcha.CaptchaKeyPrefix+data.Key)
	require.NoError(t, err)
	require.NotEmpty(t, code)
	const guestEmail = "runtime_guest@example.test"
	form := map[string]any{"tenantId": a.tenant, "email": guestEmail, "name": "合成访客", "password": "Synthetic#123", "confirmPassword": "Synthetic#123", "captchaKey": data.Key, "captchaCode": code}
	disabled := a.request(http.MethodPost, "/blade-auth/register", form)
	require.Equal(t, xerr.AuthRegisterDisabled, disabled.Code)
	require.NoError(t, a.db.Exec("INSERT INTO blade_param (id,tenant_id,param_name,param_key,param_value,lock_version,status,is_deleted) VALUES (96005,'310002','开放自助注册','settings.auth.register.enabled','true',1,1,0)").Error)
	replayed := a.request(http.MethodPost, "/blade-auth/register", form)
	require.Equal(t, xerr.CaptchaError, replayed.Code)
	captcha = a.request(http.MethodGet, "/blade-auth/oauth/captcha", nil)
	require.NoError(t, json.Unmarshal(captcha.Data, &data))
	code, err = rds.GetCtx(t.Context(), pkgcaptcha.CaptchaKeyPrefix+data.Key)
	require.NoError(t, err)
	form["captchaKey"], form["captchaCode"] = data.Key, code
	created := a.request(http.MethodPost, "/blade-auth/register", form)
	// 旧请求没有邮箱证明，升级后必须拒绝；完整注册与默认角色由隔离收件箱网关回归覆盖。
	require.False(t, created.Success)
	var unverified int64
	require.NoError(t, a.db.Table("blade_user").Where("tenant_id = ? AND account = ?", a.tenant, guestEmail).Count(&unverified).Error)
	require.Zero(t, unverified)
	// 用明确的独立普通账号夹具继续验证失败锁，不绕过注册接口创建未验证用户。
	hash, err := bcrypt.GenerateFromPassword([]byte("Synthetic#123"), bcrypt.DefaultCost)
	require.NoError(t, err)
	require.NoError(t, a.db.Exec("INSERT INTO blade_user(id,tenant_id,account,email,password,name,role_id,status,is_deleted) VALUES(96006,?,?,?,?,'合成普通用户','96004',1,0)", a.tenant, guestEmail, guestEmail, string(hash)).Error)
	var roleID string
	require.NoError(t, a.db.Table("blade_user").Where("tenant_id = ? AND account = ?", a.tenant, guestEmail).Pluck("role_id", &roleID).Error)
	require.Equal(t, "96004", roleID)
	login := func(password string) response.Response[json.RawMessage] {
		return a.request(http.MethodPost, "/blade-auth/oauth/token", map[string]string{"tenant_id": a.tenant, "account": guestEmail, "password": password})
	}
	for i := 0; i < 5; i++ {
		require.False(t, login("Wrong#123").Success)
	}
	require.Equal(t, xerr.AccountLocked, login("Synthetic#123").Code)
	var userID string
	require.NoError(t, a.db.Table("blade_user").Where("tenant_id = ? AND account = ?", a.tenant, guestEmail).Pluck("id", &userID).Error)
	unlock := a.request(http.MethodPost, "/blade-system/user/unlock", map[string]any{"ids": []string{userID}})
	require.True(t, unlock.Success, unlock.Msg)
	require.True(t, login("Synthetic#123").Success, "解封登录失败锁后可登录")
	require.NoError(t, a.db.Exec("UPDATE blade_user SET status=2 WHERE id=?", userID).Error)
	unlock = a.request(http.MethodPost, "/blade-system/user/unlock", map[string]any{"ids": []string{userID}})
	require.True(t, unlock.Success, unlock.Msg)
	require.False(t, login("Synthetic#123").Success, "解除失败锁不能解冻账号")
	csv := "登录账号,用户姓名,真实姓名,电子邮箱,手机号码,部门ID,岗位ID,角色ID,密码\n,合成导入,,runtime_csv@example.test,13900000002,0,,96004,Synthetic#123\n,重复账号,," + guestEmail + ",13900000003,0,,96004,Synthetic#123\n"
	imported := a.raw(http.MethodPost, "/blade-system/user/import", "text/csv", strings.NewReader(csv))
	var importResult response.Response[struct {
		Imported int `json:"imported"`
		Errors   []struct {
			Row int `json:"row"`
		} `json:"errors"`
	}]
	require.NoError(t, json.NewDecoder(imported.Body).Decode(&importResult))
	imported.Body.Close()
	require.Equal(t, 1, importResult.Data.Imported)
	require.Len(t, importResult.Data.Errors, 1)
	require.Equal(t, 3, importResult.Data.Errors[0].Row)
	require.Eventually(t, func() bool {
		var logged string
		err := a.db.Table("blade_log_api").Where("tenant_id = ? AND path = ?", a.tenant, "/blade-system/user/import").Order("id DESC").Limit(1).Pluck("request_body", &logged).Error
		return err == nil && logged == auditlog.OmittedRequestBody
	}, 5*time.Second, 100*time.Millisecond)
	exported := a.raw(http.MethodGet, "/blade-system/user/export?account=runtime_", "", nil)
	defer exported.Body.Close()
	require.Contains(t, exported.Header.Get("Content-Type"), "text/csv")
	file, err := io.ReadAll(exported.Body)
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(string(file), "\xef\xbb\xbf"))
	require.Contains(t, string(file), "runtime_csv")
	t.Log("真实注册：默认关闭、租户开关、验证码重放拒绝、仅普通角色通过")
	t.Log("真实 Auth：五次失败锁定、管理员解封、冻结仍拒绝；CSV部分成功、行号、BOM导出及审计正文省略通过")
}

// TestIntegration_AcceptanceTags 验证真实 MySQL 的标签树、防环、过期更新及非空删除保护。
func TestIntegration_AcceptanceTags(t *testing.T) {
	a := newRuntimeAcceptance(t, "320001", 97001)
	category := a.request(http.MethodPost, "/blade-system/tag-category/create", map[string]any{"categoryCode": "runtime_style", "categoryName": "合成风格", "selectionMode": 2, "maxSelectCount": 3})
	require.True(t, category.Success, category.Msg)
	var cat runtimePromptResult
	require.NoError(t, json.Unmarshal(category.Data, &cat))
	create := func(code, parent string) runtimePromptResult {
		t.Helper()
		result := a.request(http.MethodPost, "/blade-system/tag/create", map[string]any{"categoryId": cat.ID, "parentId": parent, "tagCode": code, "tagName": code})
		require.True(t, result.Success, result.Msg)
		var data runtimePromptResult
		require.NoError(t, json.Unmarshal(result.Data, &data))
		return data
	}
	root := create("root", "0")
	child := create("child", root.ID)
	cycle := a.request(http.MethodPost, "/blade-system/tag/update", map[string]any{"id": root.ID, "parentId": child.ID, "tagName": "root", "lockVersion": "0"})
	require.Equal(t, xerr.TagCycleDetected, cycle.Code)
	update := map[string]any{"id": cat.ID, "categoryName": "更新合成风格", "selectionMode": 2, "maxSelectCount": 4, "lockVersion": "0"}
	changed := a.request(http.MethodPost, "/blade-system/tag-category/update", update)
	require.True(t, changed.Success, changed.Msg)
	stale := a.request(http.MethodPost, "/blade-system/tag-category/update", update)
	require.Equal(t, xerr.TagConflict, stale.Code)
	blocked := a.request(http.MethodPost, "/blade-system/tag-category/remove", map[string]string{"id": cat.ID, "lockVersion": "1"})
	require.Equal(t, xerr.TagCategoryNotEmpty, blocked.Code)
	tree := a.request(http.MethodGet, "/blade-system/tag/tree?categoryId="+cat.ID, nil)
	require.True(t, tree.Success, tree.Msg)
	require.Contains(t, string(tree.Data), child.ID)
	t.Log("真实 MySQL：标签父子树、防环、乐观锁及非空删除保护通过")
}

// TestIntegration_AcceptanceNavigation 验证分组与角色授权取交集，撤权经真实 MQ 失效第二网关缓存。
func TestIntegration_AcceptanceNavigation(t *testing.T) {
	a := newRuntimeAcceptance(t, "330001", 98001)
	require.NoError(t, a.db.Exec("INSERT INTO blade_role (id,tenant_id,role_name,role_alias,data_scope_type,is_deleted) VALUES (98004,'330001','分组普通','group_reader',1,0)").Error)
	require.NoError(t, a.db.Exec("INSERT INTO blade_user (id,tenant_id,account,password,name,role_id,status,is_deleted) VALUES (98005,'330001','group_reader','fixture','分组普通','98004',1,0)").Error)
	for i, code := range []string{"runtime_allowed", "runtime_denied"} {
		require.NoError(t, a.db.Exec("INSERT INTO blade_menu (id,parent_id,code,name,path,component,category,is_deleted) VALUES (?,0,?,?,?,'views/system/user',1,0)", 98010+i, code, code, "/"+code).Error)
	}
	var readMenuID string
	require.NoError(t, a.db.Table("blade_menu").Where("action='user:list' AND is_deleted=0").Limit(1).Pluck("id", &readMenuID).Error)
	require.NotEmpty(t, readMenuID)
	grant := a.request(http.MethodPost, "/blade-system/role/grant", map[string]any{"role_ids": []string{"98004"}, "menu_ids": []string{"98010", readMenuID}})
	require.True(t, grant.Success, grant.Msg)
	group := a.request(http.MethodPost, "/blade-system/topmenu/submit", map[string]any{"name": "验收分组", "code": "runtime_group", "source": "el-icon-monitor", "path": "/runtime_allowed", "sort": 1})
	require.True(t, group.Success, group.Msg)
	var data runtimePromptResult
	require.NoError(t, json.Unmarshal(group.Data, &data))
	grant = a.request(http.MethodPost, "/blade-system/topmenu/grant", map[string]any{"topMenuIds": []string{data.ID}, "menuIds": []string{"98010", "98011"}})
	require.True(t, grant.Success, grant.Msg)
	signer, err := jwt.NewJWTHandler("integration-secret-for-five-services", time.Hour, 24*time.Hour, "blade")
	require.NoError(t, err)
	tokens, err := signer.GenerateToken(jwt.TokenPayload{TenantID: a.tenant, UserID: 98005, RoleID: "98004", RoleName: "group_reader"})
	require.NoError(t, err)
	reader := *a
	reader.token = tokens.AccessToken
	second := reader
	second.base = os.Getenv("BLADE_TEST_GATEWAY_SECOND_URL")
	routes := reader.request(http.MethodGet, "/blade-system/menu/routes?topMenuId="+data.ID, nil)
	require.True(t, routes.Success, routes.Msg)
	require.Contains(t, string(routes.Data), "runtime_allowed")
	require.NotContains(t, string(routes.Data), "runtime_denied")
	for _, gateway := range []*runtimeAcceptance{&reader, &second} {
		warm := gateway.request(http.MethodGet, "/blade-system/user/list", nil)
		require.True(t, warm.Success, warm.Msg)
	}
	grant = a.request(http.MethodPost, "/blade-system/role/grant", map[string]any{"role_ids": []string{"98004"}, "menu_ids": []string{}})
	require.True(t, grant.Success, grant.Msg)
	require.Eventually(t, func() bool {
		denied := second.request(http.MethodGet, "/blade-system/user/list", nil)
		return !denied.Success && denied.Code == xerr.Forbidden
	}, 5*time.Second, 100*time.Millisecond)
	routes = second.request(http.MethodGet, "/blade-system/menu/routes?topMenuId="+data.ID, nil)
	require.True(t, routes.Success, routes.Msg)
	require.NotContains(t, string(routes.Data), "runtime_allowed")
	t.Log("真实分组授权交集、撤权后路由移除及双网关Redis缓存失效通过")
}
