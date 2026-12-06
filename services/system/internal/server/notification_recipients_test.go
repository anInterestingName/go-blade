// Package server 验证 ResolveNotificationRecipients 的机器鉴权、租户隔离、精确动作与超管解析。
package server

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/glebarez/sqlite"
	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	v1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/contract"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/rpc/rpctest"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"github.com/go-blade/services/system/internal/svc"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

func setupNotificationRecipientServer(t *testing.T) (*SystemServer, *gorm.DB, *rpctest.TestMachineIssuer, func(service, scopeTenant string, withUser bool, req *v1.ResolveNotificationRecipientsRequest) (*v1.ResolveNotificationRecipientsResponse, error)) {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "notification_recipients.db")), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.Use(database.NewDataScopePlugin()))
	require.NoError(t, db.AutoMigrate(&model.Tenant{}, &model.User{}, &model.Role{}, &model.Menu{}, &model.RoleMenu{}))

	s := NewSystemServer(&svc.ServiceContext{DB: db})

	reg, err := contract.Load(v1.File_api_proto_system_v1_system_proto)
	require.NoError(t, err)
	rules, err := reg.CompileRPCPolicies(nil)
	require.NoError(t, err)

	// 额外构造测试规则，验证 handler 本身对非白名单服务（如 gateway）也执行纵深拦截。
	testRules := rpctest.TestMachineRulesFromContract(rules)
	testRules = append(testRules, rpctest.TestMachineRule{
		Target:   "system",
		Methods:  []string{v1.SystemService_ResolveNotificationRecipients_FullMethodName},
		Scope:    "blade.rpc.system.notification-recipients",
		Callers:  []string{"gateway"},
		Identity: "either",
	})

	issuer := rpctest.NewTestMachineIssuer(t, "commerce", "desk", "gateway", "system")
	srvInt := issuer.ServerInterceptor(t, "system", testRules)

	call := func(service, scopeTenant string, withUser bool, req *v1.ResolveNotificationRecipientsRequest) (*v1.ResolveNotificationRecipientsResponse, error) {
		tok := issuer.SignToken(t, service, "service-system", jwt.RPCMachineScope, "blade.rpc.system.notification-recipients", jwt.RPCTenantScope(scopeTenant))
		md := metadata.Pairs("authorization", "Bearer "+tok, rpc.MetadataTenantID, scopeTenant)
		inCtx := tenant.WithTenant(t.Context(), scopeTenant)
		if withUser {
			md.Set(rpc.MetadataUserID, "1001")
			inCtx = jwt.WithClaims(inCtx, &jwt.BladeClaims{TenantID: scopeTenant, UserID: 1001})
		}
		inCtx = metadata.NewIncomingContext(inCtx, md)
		resp, callErr := srvInt(inCtx, req, &grpc.UnaryServerInfo{FullMethod: v1.SystemService_ResolveNotificationRecipients_FullMethodName}, func(authCtx context.Context, r any) (any, error) {
			return s.ResolveNotificationRecipients(authCtx, r.(*v1.ResolveNotificationRecipientsRequest))
		})
		if callErr != nil {
			return nil, callErr
		}
		return resp.(*v1.ResolveNotificationRecipientsResponse), nil
	}
	return s, db, issuer, call
}

func TestResolveNotificationRecipients_AuthAndValidation(t *testing.T) {
	s, db, _, call := setupNotificationRecipientServer(t)
	require.NoError(t, db.Create(&model.Tenant{ID: 1, TenantID: "100001", TenantName: "商城租户", Status: 1}).Error)

	validReq := &v1.ResolveNotificationRecipientsRequest{
		TenantId:   "100001",
		Permission: commercev1.PermissionRechargeRefund,
	}

	// 1. 匿名直接调用拒绝
	_, err := s.ResolveNotificationRecipients(t.Context(), validReq)
	require.Equal(t, codes.Unauthenticated, status.Code(err))

	// 2. 用户态直接调用拒绝
	userCtx := jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{TenantID: "100001", UserID: 2})
	_, err = s.ResolveNotificationRecipients(userCtx, validReq)
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	userMDCtx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(rpc.MetadataTenantID, "100001", rpc.MetadataUserID, "2"))
	_, err = s.ResolveNotificationRecipients(userMDCtx, validReq)
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 3. 机器调用方白名单校验：gateway 拒绝，commerce / desk 放行
	_, err = call("gateway", "100001", false, validReq)
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 4. 即使拦截器放行 either，handler 也拒绝携带用户上下文的调用
	_, err = call("gateway", "100001", true, validReq)
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	for _, allowed := range []string{"commerce", "desk"} {
		resp, callErr := call(allowed, "100001", false, validReq)
		require.NoError(t, callErr)
		require.Empty(t, resp.GetUserIds())
	}

	// 5. 参数校验与跨租户上下文校验
	badCases := []struct {
		name string
		req  *v1.ResolveNotificationRecipientsRequest
		code codes.Code
	}{
		{name: "nil req", req: nil, code: codes.InvalidArgument},
		{name: "empty tenant", req: &v1.ResolveNotificationRecipientsRequest{Permission: commercev1.PermissionRechargeRefund}, code: codes.InvalidArgument},
		{name: "padded tenant", req: &v1.ResolveNotificationRecipientsRequest{TenantId: " 100001 ", Permission: commercev1.PermissionRechargeRefund}, code: codes.InvalidArgument},
		{name: "cross tenant", req: &v1.ResolveNotificationRecipientsRequest{TenantId: "100002", Permission: commercev1.PermissionRechargeRefund}, code: codes.PermissionDenied},
		{name: "empty permission", req: &v1.ResolveNotificationRecipientsRequest{TenantId: "100001"}, code: codes.InvalidArgument},
		{name: "padded permission", req: &v1.ResolveNotificationRecipientsRequest{TenantId: "100001", Permission: " " + commercev1.PermissionRechargeRefund}, code: codes.InvalidArgument},
		{name: "wildcard star", req: &v1.ResolveNotificationRecipientsRequest{TenantId: "100001", Permission: "*"}, code: codes.InvalidArgument},
		{name: "wildcard triple", req: &v1.ResolveNotificationRecipientsRequest{TenantId: "100001", Permission: "*:*:*"}, code: codes.InvalidArgument},
		{name: "overlong permission", req: &v1.ResolveNotificationRecipientsRequest{TenantId: "100001", Permission: strings.Repeat("a", 129)}, code: codes.InvalidArgument},
		{name: "negative target_dept_id", req: &v1.ResolveNotificationRecipientsRequest{TenantId: "100001", Permission: commercev1.PermissionRechargeRefund, TargetDeptId: -1}, code: codes.InvalidArgument},
		{name: "negative target_user_id", req: &v1.ResolveNotificationRecipientsRequest{TenantId: "100001", Permission: commercev1.PermissionRechargeRefund, TargetUserId: -1}, code: codes.InvalidArgument},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			_, callErr := call("commerce", "100001", false, tc.req)
			require.Equal(t, tc.code, status.Code(callErr))
		})
	}
}

func TestResolveNotificationRecipients_ResolutionAndIsolation(t *testing.T) {
	_, db, _, call := setupNotificationRecipientServer(t)

	require.NoError(t, db.Create(&[]model.Tenant{
		{ID: 1, TenantID: "100001", TenantName: "正常租户", Status: 1, IsDeleted: 0},
		{ID: 2, TenantID: "100002", TenantName: "其他正常租户", Status: 1, IsDeleted: 0},
		{ID: 3, TenantID: "100003", TenantName: "停用租户", Status: 2, IsDeleted: 0},
		{ID: 4, TenantID: "100004", TenantName: "删除租户", Status: 1, IsDeleted: 1},
	}).Error)

	t1Ctx := tenant.WithTenant(t.Context(), "100001")
	t2Ctx := tenant.WithTenant(t.Context(), "100002")

	// 菜单：精确按钮权限 + 干扰菜单（通配符、非按钮、停用、已删除、其他权限）
	require.NoError(t, db.Create(&[]model.Menu{
		{ID: 5001, Code: "refund_btn", Category: 2, Action: commercev1.PermissionRechargeRefund, Status: 1, IsDeleted: 0},
		{ID: 5002, Code: "refund_btn_dup", Category: 2, Action: commercev1.PermissionRechargeRefund, Status: 1, IsDeleted: 0},
		{ID: 5003, Code: "wildcard_star", Category: 2, Action: "*", Status: 1, IsDeleted: 0},
		{ID: 5004, Code: "wildcard_triple", Category: 2, Action: "*:*:*", Status: 1, IsDeleted: 0},
		{ID: 5005, Code: "disabled_btn", Category: 2, Action: commercev1.PermissionRechargeRefund, Status: 2, IsDeleted: 0},
		{ID: 5006, Code: "deleted_btn", Category: 2, Action: commercev1.PermissionRechargeRefund, Status: 1, IsDeleted: 1},
		{ID: 5007, Code: "nav_menu", Category: 1, Action: commercev1.PermissionRechargeRefund, Status: 1, IsDeleted: 0},
		{ID: 5008, Code: "buyer_btn", Category: 2, Action: commercev1.PermissionMyRecharge, Status: 1, IsDeleted: 0},
		{ID: 5009, Code: "view_btn", Category: 2, Action: commercev1.PermissionRechargeView, Status: 1, IsDeleted: 0},
	}).Error)

	// 角色：租户 100001 与租户 100002
	require.NoError(t, db.WithContext(t1Ctx).Create(&[]model.Role{
		{ID: 101, RoleName: "超管", RoleAlias: "administrator", Status: 1, IsDeleted: 0},
		{ID: 102, RoleName: "退款专员", RoleAlias: "refund_ops", Status: 1, IsDeleted: 0},
		{ID: 103, RoleName: "财务审核", RoleAlias: "finance_ops", Status: 1, IsDeleted: 0},
		{ID: 104, RoleName: "停用退款角色", RoleAlias: "disabled_ops", Status: 2, IsDeleted: 0},
		{ID: 105, RoleName: "已删退款角色", RoleAlias: "deleted_ops", Status: 1, IsDeleted: 1},
		{ID: 106, RoleName: "通配与查看角色", RoleAlias: "viewer_only", Status: 1, IsDeleted: 0},
		{ID: 107, RoleName: "普通买家", RoleAlias: "buyer", Status: 1, IsDeleted: 0},
		{ID: 108, RoleName: "停用菜单角色", RoleAlias: "stale_menu_ops", Status: 1, IsDeleted: 0},
	}).Error)
	require.NoError(t, db.WithContext(t2Ctx).Create(&[]model.Role{
		{ID: 201, RoleName: "租户2超管", RoleAlias: "administrator", Status: 1, IsDeleted: 0},
		{ID: 202, RoleName: "租户2退款专员", RoleAlias: "refund_ops", Status: 1, IsDeleted: 0},
	}).Error)

	require.NoError(t, db.Create(&[]model.RoleMenu{
		{ID: 6001, RoleID: 102, MenuID: 5001},
		{ID: 6002, RoleID: 103, MenuID: 5002},
		{ID: 6003, RoleID: 104, MenuID: 5001},
		{ID: 6004, RoleID: 105, MenuID: 5001},
		{ID: 6005, RoleID: 106, MenuID: 5003},
		{ID: 6006, RoleID: 106, MenuID: 5004},
		{ID: 6007, RoleID: 106, MenuID: 5007},
		{ID: 6008, RoleID: 106, MenuID: 5009},
		{ID: 6009, RoleID: 107, MenuID: 5008},
		{ID: 6010, RoleID: 108, MenuID: 5005},
		{ID: 6011, RoleID: 108, MenuID: 5006},
		{ID: 6012, RoleID: 202, MenuID: 5001},
	}).Error)

	// 用户：故意乱序插入，验证返回去重且按 ID 升序排列
	require.NoError(t, db.WithContext(t1Ctx).Create(&[]model.User{
		{ID: 1050, Account: "ops_dual", Name: "双权限去重", RoleID: "102,103", Status: 1, IsDeleted: 0},
		{ID: 1010, Account: "admin_only", Name: "未显式授权超管", RoleID: "101", Status: 1, IsDeleted: 0},
		{ID: 1030, Account: "ops_and_admin", Name: "超管兼运营", RoleID: "101,102", Status: 1, IsDeleted: 0},
		{ID: 1020, Account: "ops_mixed_disabled", Name: "含失效角色但仍持有有效角色", RoleID: "104,102", Status: 1, IsDeleted: 0},
		{ID: 1040, Account: "ops_disabled", Name: "停用运营", RoleID: "102", Status: 2, IsDeleted: 0},
		{ID: 1041, Account: "ops_deleted", Name: "已删运营", RoleID: "102", Status: 1, IsDeleted: 1},
		{ID: 1042, Account: "admin_disabled", Name: "停用超管", RoleID: "101", Status: 2, IsDeleted: 0},
		{ID: 1043, Account: "disabled_role_user", Name: "仅停用角色", RoleID: "104", Status: 1, IsDeleted: 0},
		{ID: 1044, Account: "deleted_role_user", Name: "仅已删角色", RoleID: "105", Status: 1, IsDeleted: 0},
		{ID: 1045, Account: "viewer_user", Name: "通配/菜单/查看角色", RoleID: "106", Status: 1, IsDeleted: 0},
		{ID: 1046, Account: "buyer_user", Name: "普通买家", RoleID: "107", Status: 1, IsDeleted: 0},
		{ID: 1047, Account: "no_role_user", Name: "无角色买家", RoleID: "", Status: 1, IsDeleted: 0},
		{ID: 1048, Account: "stale_menu_user", Name: "停用与删除菜单用户", RoleID: "108", Status: 1, IsDeleted: 0},
		{ID: 1049, Account: "cross_role_craft", Name: "引用租户2角色ID", RoleID: "201,202", Status: 1, IsDeleted: 0},
	}).Error)

	require.NoError(t, db.WithContext(t2Ctx).Create(&[]model.User{
		{ID: 2010, Account: "t2_admin", Name: "租户2超管", RoleID: "201", Status: 1, IsDeleted: 0},
		{ID: 2020, Account: "t2_ops", Name: "租户2运营", RoleID: "202", Status: 1, IsDeleted: 0},
	}).Error)

	// 1. 租户 100001：命中 1010, 1020, 1030, 1050（升序去重）
	resp, err := call("commerce", "100001", false, &v1.ResolveNotificationRecipientsRequest{
		TenantId:   "100001",
		Permission: commercev1.PermissionRechargeRefund,
	})
	require.NoError(t, err)
	require.Equal(t, []int64{1010, 1020, 1030, 1050}, resp.GetUserIds())

	// 2. 传入可选扩展字段 target_dept_id / target_user_id 时首期兼容返回全租户匹配结果
	respWithTarget, err := call("desk", "100001", false, &v1.ResolveNotificationRecipientsRequest{
		TenantId:     "100001",
		Permission:   commercev1.PermissionRechargeRefund,
		TargetDeptId: 100,
		TargetUserId: 1046,
	})
	require.NoError(t, err)
	require.Equal(t, []int64{1010, 1020, 1030, 1050}, respWithTarget.GetUserIds())

	// 3. 租户 100002：仅返回租户 2 活跃运营与超管
	respT2, err := call("commerce", "100002", false, &v1.ResolveNotificationRecipientsRequest{
		TenantId:   "100002",
		Permission: commercev1.PermissionRechargeRefund,
	})
	require.NoError(t, err)
	require.Equal(t, []int64{2010, 2020}, respT2.GetUserIds())

	// 4. 停用、已删除或不存在的租户必须拒绝
	for _, badTenant := range []string{"100003", "100004", "999999"} {
		_, callErr := call("commerce", badTenant, false, &v1.ResolveNotificationRecipientsRequest{
			TenantId:   badTenant,
			Permission: commercev1.PermissionRechargeRefund,
		})
		require.Equal(t, codes.PermissionDenied, status.Code(callErr), "tenant %s should be rejected", badTenant)
	}
}
