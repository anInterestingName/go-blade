// Package test 验证 Batch 4A（工单 40, 41, 29, 42, 31）在真实 Gateway -> gRPC -> Auth / System / Resource 链路上的完整契约与负例。
package test

import (
	"bytes"
	"fmt"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"strings"
	"testing"
	"time"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	pkgcaptcha "github.com/go-blade/pkg/captcha"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestGateway_Batch4A_Ticket40_SelfProfileAndAvatar 验证工单 40：普通用户自助修改允许字段与头像持久化，拒绝越权提交角色/部门/状态或跨租户附件。
func TestGateway_Batch4A_Ticket40_SelfProfileAndAvatar(t *testing.T) {
	g := newRegressionGateway(t)
	ctx := regressionTenant(t, g, "100001")

	dept, err := g.system.SaveDept(ctx, &systemv1.SaveDeptRequest{DeptName: "研发一部"})
	require.NoError(t, err)
	role, err := g.system.SaveRole(ctx, &systemv1.SaveRoleRequest{RoleName: "普通员工", RoleAlias: "user", DataScopeType: 5})
	require.NoError(t, err)
	user, err := g.system.SaveUser(ctx, &systemv1.SaveUserRequest{
		Account:  "self_user",
		Name:     "原昵称",
		RealName: "原姓名",
		Email:    "old@example.com",
		Phone:    "13800138000",
		DeptId:   dept.Id,
		RoleId:   snowflake.ID(role.Id).String(),
		Status:   1,
	})
	require.NoError(t, err)

	tokens, err := g.jwt.GenerateToken(jwt.TokenPayload{
		TenantID: "100001",
		UserID:   user.Id,
		DeptID:   dept.Id,
		RoleID:   snowflake.ID(role.Id).String(),
		RoleName: "user",
		Account:  "self_user",
		UserName: "原昵称",
	})
	require.NoError(t, err)

	doAuthReq := func(method, path, contentType, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Blade-Auth", "bearer "+tokens.AccessToken)
		req.Header.Set("Blade-Tenant-Id", "100001")
		if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
		w := httptest.NewRecorder()
		g.server.ServeHTTP(w, req)
		return w
	}

	// 1. 普通用户上传头像至当前租户 Resource
	var uploadBody bytes.Buffer
	writer := multipart.NewWriter(&uploadBody)
	hdr := make(textproto.MIMEHeader)
	hdr.Set("Content-Disposition", `form-data; name="file"; filename="avatar.png"`)
	hdr.Set("Content-Type", "image/png")
	part, err := writer.CreatePart(hdr)
	require.NoError(t, err)
	pngBytes := []byte("\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01\x08\x06\x00\x00\x00\x1f\x15\xc4\x89\x00\x00\x00\nIDATx\x9cc\x00\x01\x00\x00\x05\x00\x01\r\n-\xb4\x00\x00\x00\x00IEND\xaeB`\x82")
	_, err = part.Write(pngBytes)
	require.NoError(t, err)
	require.NoError(t, writer.Close())

	upReq := httptest.NewRequest(http.MethodPost, "/blade-resource/oss/endpoint/put-file", &uploadBody)
	upReq.Header.Set("Blade-Auth", "bearer "+tokens.AccessToken)
	upReq.Header.Set("Blade-Tenant-Id", "100001")
	upReq.Header.Set("Content-Type", writer.FormDataContentType())
	upRec := httptest.NewRecorder()
	g.server.ServeHTTP(upRec, upReq)
	var upResp response.Response[struct {
		Link string `json:"link"`
		Name string `json:"name"`
	}]
	decodeRegressionResponse(t, upRec, &upResp)
	require.True(t, upResp.Success)
	require.NotEmpty(t, upResp.Data.Name)

	// 2. 尝试通过 update-info 越权修改 role_id / dept_id / status，必须被 403 拒绝
	for _, forbiddenPayload := range []string{
		`{"name":"越权昵称","role_id":"1"}`,
		`{"name":"越权昵称","dept_id":"1"}`,
		`{"name":"越权昵称","status":2}`,
	} {
		w := doAuthReq(http.MethodPost, "/blade-system/user/update-info", "application/json", forbiddenPayload)
		var resp response.Response[any]
		decodeRegressionResponse(t, w, &resp)
		require.False(t, resp.Success)
		require.Equal(t, 403, resp.Code)
	}

	// 3. 尝试引用其他租户的附件作为头像，必须被拒绝
	crossW := doAuthReq(http.MethodPost, "/blade-system/user/update-info", "application/json",
		`{"name":"新昵称","avatar":"/blade-resource/attach/content?key=100002/20261109/999_avatar.png"}`)
	var crossResp response.Response[any]
	decodeRegressionResponse(t, crossW, &crossResp)
	require.False(t, crossResp.Success)

	// 4. 正常保存个人白名单资料与当前租户头像
	okW := doAuthReq(http.MethodPost, "/blade-system/user/update-info", "application/json",
		fmt.Sprintf(`{"name":"新昵称","real_name":"新姓名","email":"new@example.com","phone":"13912345678","avatar":"%s"}`, upResp.Data.Link))
	var okResp response.Response[struct {
		ID       string `json:"id"`
		Name     string `json:"name"`
		RealName string `json:"real_name"`
		Email    string `json:"email"`
		Phone    string `json:"phone"`
		Avatar   string `json:"avatar"`
		RoleID   string `json:"role_id"`
		DeptID   string `json:"dept_id"`
	}]
	decodeRegressionResponse(t, okW, &okResp)
	require.True(t, okResp.Success)
	require.Equal(t, "新昵称", okResp.Data.Name)
	require.Equal(t, "新姓名", okResp.Data.RealName)
	require.Equal(t, "new@example.com", okResp.Data.Email)
	require.Equal(t, "13912345678", okResp.Data.Phone)
	require.Contains(t, okResp.Data.Avatar, "/blade-resource/attach/content?key=")
	require.Equal(t, snowflake.ID(role.Id).String(), okResp.Data.RoleID)
	require.Equal(t, snowflake.ID(dept.Id).String(), okResp.Data.DeptID)

	// 5. 从 /blade-system/user/info 回读确认持久化生效
	infoW := doAuthReq(http.MethodGet, "/blade-system/user/info", "", "")
	var infoResp response.Response[struct {
		User struct {
			Name   string `json:"name"`
			Avatar string `json:"avatar"`
		} `json:"user"`
	}]
	decodeRegressionResponse(t, infoW, &infoResp)
	require.True(t, infoResp.Success)
	require.Equal(t, "新昵称", infoResp.Data.User.Name)
	require.Equal(t, okResp.Data.Avatar, infoResp.Data.User.Avatar)
}

// TestGateway_Batch4A_Ticket41_AccountUnlock 验证工单 41：管理员解除登录失败锁，普通账号越权拦截、跨租户隔离，且冻结账号不会因解锁恢复登录。
func TestGateway_Batch4A_Ticket41_AccountUnlock(t *testing.T) {
	g := newRegressionGateway(t)
	ctx := regressionTenant(t, g, "100001")

	dept, err := g.system.SaveDept(ctx, &systemv1.SaveDeptRequest{DeptName: "安全部"})
	require.NoError(t, err)
	target, err := g.system.SaveUser(ctx, &systemv1.SaveUserRequest{
		Account:  "locked_target",
		Password: "CorrectPassword123",
		Name:     "锁定目标",
		DeptId:   dept.Id,
		Status:   1,
	})
	require.NoError(t, err)
	frozenTarget, err := g.system.SaveUser(ctx, &systemv1.SaveUserRequest{
		Account:  "frozen_target",
		Password: "CorrectPassword123",
		Name:     "冻结目标",
		DeptId:   dept.Id,
		Status:   2,
	})
	require.NoError(t, err)

	issueCaptcha := func() (string, string) {
		res, err := pkgcaptcha.GenerateCaptcha(t.Context(), 5*time.Minute)
		require.NoError(t, err)
		return res.Key, res.Code
	}

	attemptLogin := func(account, password string) int {
		ck, cc := issueCaptcha()
		body := fmt.Sprintf(`{"tenant_id":"100001","account":"%s","password":"%s","captcha_key":"%s","captcha_code":"%s"}`, account, password, ck, cc)
		req := httptest.NewRequest(http.MethodPost, "/blade-auth/oauth/token", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		g.server.ServeHTTP(w, req)
		var resp response.Response[any]
		decodeRegressionResponse(t, w, &resp)
		return resp.Code
	}

	// 1. 连续输错 5 次密码触发 40009 AccountLocked
	for i := 0; i < 4; i++ {
		require.Equal(t, 40005, attemptLogin("locked_target", "WrongPass"))
	}
	require.Equal(t, 40009, attemptLogin("locked_target", "WrongPass"))
	// 锁定期间即使输入正确密码也仍返回 40009
	require.Equal(t, 40009, attemptLogin("locked_target", "CorrectPassword123"))

	// 2. 普通无权限账号尝试调用 /blade-system/user/unlock 被 403 拦截
	unprivUser, err := g.system.SaveUser(ctx, &systemv1.SaveUserRequest{
		Account: "unpriv_user",
		Name:    "无权限用户",
		DeptId:  dept.Id,
		Status:  1,
	})
	require.NoError(t, err)
	unprivTok, err := g.jwt.GenerateToken(jwt.TokenPayload{TenantID: "100001", UserID: unprivUser.Id, Account: "unpriv_user"})
	require.NoError(t, err)
	unprivReq := httptest.NewRequest(http.MethodPost, "/blade-system/user/unlock", strings.NewReader(fmt.Sprintf(`{"ids":["%d"]}`, target.Id)))
	unprivReq.Header.Set("Blade-Auth", "bearer "+unprivTok.AccessToken)
	unprivReq.Header.Set("Blade-Tenant-Id", "100001")
	unprivReq.Header.Set("Content-Type", "application/json")
	unprivW := httptest.NewRecorder()
	g.server.ServeHTTP(unprivW, unprivReq)
	require.Equal(t, http.StatusForbidden, unprivW.Code)

	// 3. 跨租户管理员尝试解锁 100001 的用户被拒绝
	crossW := g.request(t, "100002", http.MethodPost, "/blade-system/user/unlock", "application/json", fmt.Sprintf(`{"ids":["%d"]}`, target.Id))
	var crossResp response.Response[any]
	decodeRegressionResponse(t, crossW, &crossResp)
	require.False(t, crossResp.Success)

	// 4. 当前租户管理员执行解锁（同时包含锁定目标与冻结目标）
	unlockW := g.request(t, "100001", http.MethodPost, "/blade-system/user/unlock", "application/json",
		fmt.Sprintf(`{"ids":["%d","%d"]}`, target.Id, frozenTarget.Id))
	var unlockResp response.Response[struct {
		Affected  int64    `json:"affected"`
		Unlocked  int64    `json:"unlocked"`
		FrozenIDs []string `json:"frozen_ids"`
	}]
	decodeRegressionResponse(t, unlockW, &unlockResp)
	require.True(t, unlockResp.Success)
	require.EqualValues(t, 2, unlockResp.Data.Affected)
	require.EqualValues(t, 1, unlockResp.Data.Unlocked)
	require.Equal(t, []string{snowflake.ID(frozenTarget.Id).String()}, unlockResp.Data.FrozenIDs)

	// 5. 解锁后锁定目标可用正确密码登录，冻结目标仍按冻结规则返回 403
	require.Equal(t, 200, attemptLogin("locked_target", "CorrectPassword123"))
	require.Equal(t, 403, attemptLogin("frozen_target", "CorrectPassword123"))
}

// TestGateway_Batch4A_Ticket29_ControlledRegistration 验证工单 29：受控注册配置、禁用拦截、验证码单次消费、最低普通角色分配与登录闭环。
func TestGateway_Batch4A_Ticket29_ControlledRegistration(t *testing.T) {
	g := newRegressionGateway(t)
	ctx := regressionTenant(t, g, "100001")
	platformCtx := regressionTenant(t, g, tenant.DefaultTenantID)

	_, denyErr := g.system.SaveTenant(ctx, &systemv1.SaveTenantRequest{
		TenantId:   "100001",
		TenantName: "开放租户",
		Status:     1,
	})
	require.Equal(t, codes.PermissionDenied, status.Code(denyErr))

	// 非平台租户通过 HTTP 网关调用平台独占接口必返 403。
	denyHTTP := g.request(t, "100001", http.MethodPost, "/blade-system/tenant/submit", "application/json", `{"tenant_id":"100001","tenant_name":"越权租户","status":1}`)
	require.Equal(t, http.StatusForbidden, denyHTTP.Code)

	_, err := g.system.SaveTenant(platformCtx, &systemv1.SaveTenantRequest{
		TenantId:   "100001",
		TenantName: "开放租户",
		Status:     1,
	})
	require.NoError(t, err)
	adminRole, err := g.system.SaveRole(ctx, &systemv1.SaveRoleRequest{
		RoleName:  "超级管理员",
		RoleAlias: "administrator",
		Sort:      1,
	})
	require.NoError(t, err)
	userRole, err := g.system.SaveRole(ctx, &systemv1.SaveRoleRequest{
		RoleName:  "普通用户",
		RoleAlias: "user",
		Sort:      2,
	})
	require.NoError(t, err)

	getConfig := func(tid string) (bool, string) {
		req := httptest.NewRequest(http.MethodGet, "/blade-auth/register/config?tenantId="+tid, nil)
		w := httptest.NewRecorder()
		g.server.ServeHTTP(w, req)
		var resp response.Response[struct {
			Enabled         bool   `json:"enabled"`
			DefaultTenantID string `json:"defaultTenantId"`
		}]
		decodeRegressionResponse(t, w, &resp)
		require.True(t, resp.Success)
		return resp.Data.Enabled, resp.Data.DefaultTenantID
	}

	// 1. 默认未开启 settings.auth.register.enabled 时 enabled=false，且直接提交注册被 48310 拒绝
	enabled, defTenant := getConfig("100001")
	require.False(t, enabled)
	require.Equal(t, "100001", defTenant)

	cap1, err := pkgcaptcha.GenerateCaptcha(t.Context(), 5*time.Minute)
	require.NoError(t, err)
	ck1, cc1 := cap1.Key, cap1.Code
	regDisabledReq := httptest.NewRequest(http.MethodPost, "/blade-auth/register", strings.NewReader(fmt.Sprintf(
		`{"tenantId":"100001","account":"guest01","name":"访客一","password":"Password123","confirmPassword":"Password123","captchaKey":"%s","captchaCode":"%s"}`,
		ck1, cc1,
	)))
	regDisabledReq.Header.Set("Content-Type", "application/json")
	regDisabledW := httptest.NewRecorder()
	g.server.ServeHTTP(regDisabledW, regDisabledReq)
	var regDisabledResp response.Response[any]
	decodeRegressionResponse(t, regDisabledW, &regDisabledResp)
	require.False(t, regDisabledResp.Success)
	require.Equal(t, xerr.AuthRegisterDisabled, regDisabledResp.Code)

	// 2. 管理员开启 100001 租户的 settings.auth.register.enabled = true
	require.NoError(t, g.db.Exec(
		"INSERT INTO blade_param (id,tenant_id,param_name,param_key,param_value,lock_version,status,is_deleted,create_time,update_time) VALUES (96101,'100001','开放自助注册','settings.auth.register.enabled','true',1,1,0,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP)",
	).Error)

	enabled, _ = getConfig("100001")
	require.True(t, enabled)
	// 不存在的租户 999999 仍为 false
	enabledInvalid, _ := getConfig("999999")
	require.False(t, enabledInvalid)

	// 3. 验证码重放（复用刚才已消费的 ck1/cc1）必须被拦截
	replayReq := httptest.NewRequest(http.MethodPost, "/blade-auth/register", strings.NewReader(fmt.Sprintf(
		`{"tenantId":"100001","account":"guest01","name":"访客一","password":"Password123","confirmPassword":"Password123","captchaKey":"%s","captchaCode":"%s"}`,
		ck1, cc1,
	)))
	replayReq.Header.Set("Content-Type", "application/json")
	replayW := httptest.NewRecorder()
	g.server.ServeHTTP(replayW, replayReq)
	var replayResp response.Response[any]
	decodeRegressionResponse(t, replayW, &replayResp)
	require.False(t, replayResp.Success)
	require.Equal(t, 40006, replayResp.Code)

	// 4. 使用图形码获取注册专用邮件码，再原子完成注册与邮箱绑定。
	cap2, err := pkgcaptcha.GenerateCaptcha(t.Context(), 5*time.Minute)
	require.NoError(t, err)
	ck2, cc2 := cap2.Key, cap2.Code
	codeReq := httptest.NewRequest(http.MethodPost, "/blade-auth/register/email/send", strings.NewReader(fmt.Sprintf(`{"tenant_id":"100001","account":"guest01","email":"guest01@example.test","captcha_key":"%s","captcha_code":"%s"}`, ck2, cc2)))
	codeReq.Header.Set("Content-Type", "application/json")
	codeReq.RemoteAddr = "192.0.2.12:5000"
	codeW := httptest.NewRecorder()
	g.server.ServeHTTP(codeW, codeReq)
	var registration response.Response[struct {
		Transaction string `json:"transaction"`
	}]
	decodeRegressionResponse(t, codeW, &registration)
	require.True(t, registration.Success, registration.Msg)
	regReq := httptest.NewRequest(http.MethodPost, "/blade-auth/register", strings.NewReader(fmt.Sprintf(
		`{"tenantId":"100001","account":"guest01","name":"访客一","password":"Password123","confirmPassword":"Password123","email":"guest01@example.test","emailCode":"%s","transaction":"%s"}`,
		g.registrationCode, registration.Data.Transaction,
	)))
	regReq.Header.Set("Content-Type", "application/json")
	regW := httptest.NewRecorder()
	g.server.ServeHTTP(regW, regReq)
	var regResp response.Response[struct {
		TenantID   string `json:"tenantId"`
		Account    string `json:"account"`
		NextAction string `json:"nextAction"`
	}]
	decodeRegressionResponse(t, regW, &regResp)
	require.True(t, regResp.Success)
	require.Equal(t, "100001", regResp.Data.TenantID)
	require.Equal(t, "guest01", regResp.Data.Account)
	require.Equal(t, "LOGIN", regResp.Data.NextAction)

	// 5. 使用新注册账号登录，验证仅获得普通角色 user，绝不获得 administrator
	cap3, err := pkgcaptcha.GenerateCaptcha(t.Context(), 5*time.Minute)
	require.NoError(t, err)
	ck3, cc3 := cap3.Key, cap3.Code
	loginResp, err := g.auth.Login(tenant.WithTenant(t.Context(), "100001"), &authv1.LoginRequest{
		TenantId:    "100001",
		Account:     "guest01",
		Password:    "Password123",
		CaptchaKey:  ck3,
		CaptchaCode: cc3,
	})
	require.NoError(t, err)
	claims, err := g.jwt.ParseToken(loginResp.GetTokenResult().GetAccessToken())
	require.NoError(t, err)
	require.Equal(t, "user", claims.RoleName)
	require.Equal(t, snowflake.ID(userRole.Id).String(), claims.RoleID)
	require.NotContains(t, claims.RoleID, snowflake.ID(adminRole.Id).String())
}

// TestGateway_Batch4A_Ticket42_UsualLogsAndClientReport 验证工单 42：前端受控上报脱敏、租户隔离与通用日志查询详情。
func TestGateway_Batch4A_Ticket42_UsualLogsAndClientReport(t *testing.T) {
	g := newRegressionGateway(t)

	// 1. 租户 100001 上报包含敏感凭据的日志记录
	reportPayload := `{"logs":[{"type":"error","message":"request failed with bearer secret-jwt-token-123 and password=MyPlainPassword123","stack":"Error: fail at http://localhost:5173/system/user?access_token=abc123456","info":{"token":"should_be_masked","component":"user.vue"},"url":"http://localhost:5173/system/user?token=leak_token_999","time":"2026-11-09 19:00:00"}]}`
	repW := g.request(t, "100001", http.MethodPost, "/blade-system/log/usual/report", "application/json", reportPayload)
	var repResp response.Response[struct {
		Accepted int64 `json:"accepted"`
	}]
	decodeRegressionResponse(t, repW, &repResp)
	require.True(t, repResp.Success)
	require.EqualValues(t, 1, repResp.Data.Accepted)

	// 2. 租户 100001 查询通用日志列表与详情，验证敏感凭据已被脱敏
	listW := g.request(t, "100001", http.MethodGet, "/blade-system/log/usual/list?current=1&size=10&serviceId=saber-web", "", "")
	var listResp response.Response[struct {
		Total   int `json:"total"`
		Records []struct {
			ID         string `json:"id"`
			ServiceID  string `json:"service_id"`
			LogLevel   string `json:"log_level"`
			RequestURI string `json:"request_uri"`
			LogData    string `json:"log_data"`
			Params     string `json:"params"`
		} `json:"records"`
	}]
	decodeRegressionResponse(t, listW, &listResp)
	require.True(t, listResp.Success)
	require.Equal(t, 1, listResp.Data.Total)
	row := listResp.Data.Records[0]
	require.Equal(t, "saber-web", row.ServiceID)
	require.Equal(t, "ERROR", row.LogLevel)
	require.NotContains(t, row.RequestURI, "leak_token_999")
	require.NotContains(t, row.LogData, "secret-jwt-token-123")
	require.NotContains(t, row.LogData, "MyPlainPassword123")
	require.NotContains(t, row.Params, "should_be_masked")
	require.NotContains(t, row.Params, "abc123456")

	detailW := g.request(t, "100001", http.MethodGet, "/blade-system/log/usual/detail?id="+row.ID, "", "")
	var detailResp response.Response[struct {
		ID     string `json:"id"`
		Params string `json:"params"`
	}]
	decodeRegressionResponse(t, detailW, &detailResp)
	require.True(t, detailResp.Success)
	require.Equal(t, row.ID, detailResp.Data.ID)

	// 3. 跨租户 100002 无法看到或读取 100001 的通用日志
	otherListW := g.request(t, "100002", http.MethodGet, "/blade-system/log/usual/list?current=1&size=10", "", "")
	decodeRegressionResponse(t, otherListW, &listResp)
	require.Zero(t, listResp.Data.Total)
	otherDetailW := g.request(t, "100002", http.MethodGet, "/blade-system/log/usual/detail?id="+row.ID, "", "")
	decodeRegressionResponse(t, otherDetailW, &detailResp)
	require.Equal(t, 404, detailResp.Code)
}

// TestGateway_Batch4A_Ticket31_TopMenuGroupsAndRBACIntersection 验证工单 31：顶部菜单分组 CRUD、授权回读，以及严格受角色已授菜单交集约束（撤权后分组不可绕过）。
func TestGateway_Batch4A_Ticket31_TopMenuGroupsAndRBACIntersection(t *testing.T) {
	g := newRegressionGateway(t)
	globalCtx := regressionTenant(t, g, "000000")
	tenantCtx := regressionTenant(t, g, "100001")

	// 1. 创建全局菜单树：工作台(/desk -> /desk/notice) 与 系统管理(/system -> /system/user)
	mDesk, err := g.system.SaveMenu(globalCtx, &systemv1.SaveMenuRequest{Code: "desk", Name: "工作台", Path: "/desk", Component: "Layout", Category: 1, Sort: 1})
	require.NoError(t, err)
	mNotice, err := g.system.SaveMenu(globalCtx, &systemv1.SaveMenuRequest{ParentId: mDesk.Id, Code: "notice", Name: "通知公告", Path: "/desk/notice", Component: "views/desk/notice", Category: 1, Sort: 1})
	require.NoError(t, err)
	mSystem, err := g.system.SaveMenu(globalCtx, &systemv1.SaveMenuRequest{Code: "system", Name: "系统管理", Path: "/system", Component: "Layout", Category: 1, Sort: 2})
	require.NoError(t, err)
	mUser, err := g.system.SaveMenu(globalCtx, &systemv1.SaveMenuRequest{ParentId: mSystem.Id, Code: "user", Name: "用户管理", Path: "/system/user", Component: "views/system/user", Category: 1, Sort: 1})
	require.NoError(t, err)

	// 2. 在租户 100001 创建普通角色 staff，仅授予 工作台 + 通知公告（未授予 系统管理 + 用户管理）
	role, err := g.system.SaveRole(tenantCtx, &systemv1.SaveRoleRequest{RoleName: "专员", RoleAlias: "staff", DataScopeType: 3})
	require.NoError(t, err)
	_, err = g.system.GrantRoleMenus(tenantCtx, &systemv1.GrantRoleMenusRequest{
		RoleIds: []int64{role.Id},
		MenuIds: []int64{mDesk.Id, mNotice.Id},
	})
	require.NoError(t, err)
	staffUser, err := g.system.SaveUser(tenantCtx, &systemv1.SaveUserRequest{
		Account: "staff01",
		Name:    "专员一",
		RoleId:  snowflake.ID(role.Id).String(),
		Status:  1,
	})
	require.NoError(t, err)

	// 3. 管理员在租户 100001 创建两个顶部菜单分组：协同分组(含工作台+系统管理) 与 纯系统分组(仅含系统管理)
	var saveG1, saveG2 response.Response[struct {
		ID string `json:"id"`
	}]
	decodeRegressionResponse(t, g.request(t, "100001", http.MethodPost, "/blade-system/topmenu/submit", "application/json",
		`{"name":"协同中心","code":"coop","source":"el-icon-monitor","path":"/desk/notice","sort":1}`), &saveG1)
	require.True(t, saveG1.Success)

	decodeRegressionResponse(t, g.request(t, "100001", http.MethodPost, "/blade-system/topmenu/submit", "application/json",
		`{"name":"系统后台","code":"sys_only","source":"el-icon-setting","path":"/system/user","sort":2}`), &saveG2)
	require.True(t, saveG2.Success)

	// 将协同中心关联全部 4 个菜单，将系统后台仅关联 系统管理+用户管理
	var grantResp response.Response[struct {
		Success bool `json:"success"`
	}]
	decodeRegressionResponse(t, g.request(t, "100001", http.MethodPost, "/blade-system/topmenu/grant", "application/json",
		fmt.Sprintf(`{"topMenuIds":["%s"],"menuIds":["%d","%d","%d","%d"]}`, saveG1.Data.ID, mDesk.Id, mNotice.Id, mSystem.Id, mUser.Id)), &grantResp)
	require.True(t, grantResp.Success)

	decodeRegressionResponse(t, g.request(t, "100001", http.MethodPost, "/blade-system/topmenu/grant", "application/json",
		fmt.Sprintf(`{"topMenuIds":["%s"],"menuIds":["%d","%d"]}`, saveG2.Data.ID, mSystem.Id, mUser.Id)), &grantResp)
	require.True(t, grantResp.Success)

	// 4. 回读 top-tree-keys 校验一致
	var keysResp response.Response[struct {
		Menu []string `json:"menu"`
	}]
	decodeRegressionResponse(t, g.request(t, "100001", http.MethodGet, "/blade-system/menu/top-tree-keys?topMenuIds="+saveG1.Data.ID, "", ""), &keysResp)
	require.True(t, keysResp.Success)
	require.Len(t, keysResp.Data.Menu, 4)

	// 5. 普通员工 staff01 请求 /blade-system/menu/top-menu 与 /blade-system/menu/routes?topMenuId=...
	staffTok, err := g.jwt.GenerateToken(jwt.TokenPayload{
		TenantID: "100001",
		UserID:   staffUser.Id,
		RoleID:   snowflake.ID(role.Id).String(),
		RoleName: "staff",
		Account:  "staff01",
	})
	require.NoError(t, err)
	staffGet := func(path string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("Blade-Auth", "bearer "+staffTok.AccessToken)
		req.Header.Set("Blade-Tenant-Id", "100001")
		w := httptest.NewRecorder()
		g.server.ServeHTTP(w, req)
		return w
	}

	// staff01 仅能看到与其已授权菜单有交集的“协同中心”，看不到无交集的“系统后台”
	var userTopResp response.Response[[]struct {
		ID   string `json:"id"`
		Code string `json:"code"`
	}]
	decodeRegressionResponse(t, staffGet("/blade-system/menu/top-menu"), &userTopResp)
	require.True(t, userTopResp.Success)
	require.Len(t, userTopResp.Data, 1)
	require.Equal(t, "coop", userTopResp.Data[0].Code)

	// 切换到“协同中心”时，只返回已授权的 工作台+通知公告，绝不泄露同分组下未授权的 系统管理+用户管理
	var routesResp response.Response[struct {
		Routes []struct {
			ID   string `json:"id"`
			Code string `json:"code"`
		} `json:"routes"`
	}]
	decodeRegressionResponse(t, staffGet("/blade-system/menu/routes?topMenuId="+saveG1.Data.ID), &routesResp)
	require.True(t, routesResp.Success)
	require.Len(t, routesResp.Data.Routes, 2)
	codes := []string{routesResp.Data.Routes[0].Code, routesResp.Data.Routes[1].Code}
	require.ElementsMatch(t, []string{"desk", "notice"}, codes)

	// 强制请求无交集的“系统后台”分组，返回空路由
	decodeRegressionResponse(t, staffGet("/blade-system/menu/routes?topMenuId="+saveG2.Data.ID), &routesResp)
	require.Empty(t, routesResp.Data.Routes)

	// 6. 撤销角色菜单授权后，分组也不可绕过
	_, err = g.system.GrantRoleMenus(tenantCtx, &systemv1.GrantRoleMenusRequest{
		RoleIds: []int64{role.Id},
		MenuIds: []int64{},
	})
	require.NoError(t, err)
	decodeRegressionResponse(t, staffGet("/blade-system/menu/routes?topMenuId="+saveG1.Data.ID), &routesResp)
	require.Empty(t, routesResp.Data.Routes)
}
