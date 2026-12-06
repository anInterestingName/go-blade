//go:build integration

package server

import (
	"context"
	"path/filepath"
	"testing"

	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	v1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/contract"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/migration/testkit"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/rpc/rpctest"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"github.com/go-blade/services/system/internal/svc"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// TestIntegration_ResolveNotificationRecipientsPostgreSQL 在真实 PostgreSQL 迁移库上验证接收人解析、
// blade_ci_ai 精确大小写边界、多角色去重、停用/删除/普通买家排除与跨租户隔离。
func TestIntegration_ResolveNotificationRecipientsPostgreSQL(t *testing.T) {
	db := testkit.PostgreSQLDatabase(t, filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations"))
	s := NewSystemServer(&svc.ServiceContext{DB: db})

	reg, err := contract.Load(v1.File_api_proto_system_v1_system_proto)
	require.NoError(t, err)
	rules, err := reg.CompileRPCPolicies(nil)
	require.NoError(t, err)
	contractInterceptor, err := NewSystemContractAuthInterceptor()
	require.NoError(t, err)

	issuer := rpctest.NewTestMachineIssuer(t, "commerce", "desk", "gateway", "system")
	machineInt := issuer.ServerInterceptor(t, "system", rpctest.TestMachineRulesFromContract(rules))

	call := func(service, tid string, req *v1.ResolveNotificationRecipientsRequest) (*v1.ResolveNotificationRecipientsResponse, error) {
		tok := issuer.SignToken(t, service, "service-system", jwt.RPCMachineScope, "blade.rpc.system.notification-recipients", jwt.RPCTenantScope(tid))
		md := metadata.Pairs("authorization", "Bearer "+tok, rpc.MetadataTenantID, tid)
		inCtx := metadata.NewIncomingContext(tenant.WithTenant(t.Context(), tid), md)
		resp, callErr := machineInt(inCtx, req, &grpc.UnaryServerInfo{FullMethod: v1.SystemService_ResolveNotificationRecipients_FullMethodName}, func(authCtx context.Context, r any) (any, error) {
			return contractInterceptor(authCtx, r, &grpc.UnaryServerInfo{FullMethod: v1.SystemService_ResolveNotificationRecipients_FullMethodName}, func(c context.Context, req2 any) (any, error) {
				return s.ResolveNotificationRecipients(c, req2.(*v1.ResolveNotificationRecipientsRequest))
			})
		})
		if callErr != nil {
			return nil, callErr
		}
		return resp.(*v1.ResolveNotificationRecipientsResponse), nil
	}

	// 1. 使用 000002 / 000013 迁移预置的 000000 租户、administrator 角色与 commerce:payment:refund 菜单
	const defaultTenant = "000000"
	const seededAdminRoleID = int64(1123598816738675201)
	const seededRefundMenuID = snowflake.ID(1123598815738681405)

	t0Ctx := tenant.WithTenant(t.Context(), defaultTenant)
	require.NoError(t, db.WithContext(t0Ctx).Create(&[]model.Role{
		{ID: 8801, TenantID: defaultTenant, RoleName: "PG退款审核员", RoleAlias: "pg_refund_ops", Status: 1, IsDeleted: 0},
		{ID: 8802, TenantID: defaultTenant, RoleName: "PG停用角色", RoleAlias: "pg_disabled_ops", Status: 2, IsDeleted: 0},
		{ID: 8803, TenantID: defaultTenant, RoleName: "PG买家", RoleAlias: "pg_buyer", Status: 1, IsDeleted: 0},
	}).Error)
	require.NoError(t, db.Create(&[]model.RoleMenu{
		{ID: 8901, RoleID: 8801, MenuID: seededRefundMenuID},
		{ID: 8902, RoleID: 8802, MenuID: seededRefundMenuID},
	}).Error)
	require.NoError(t, db.WithContext(t0Ctx).Create(&[]model.User{
		{ID: 9903, TenantID: defaultTenant, Account: "pg_ops_both", Name: "超管兼运营", RoleID: "1123598816738675201,8801", Status: 1, IsDeleted: 0},
		{ID: 9901, TenantID: defaultTenant, Account: "pg_admin", Name: "超管", RoleID: "1123598816738675201", Status: 1, IsDeleted: 0},
		{ID: 9902, TenantID: defaultTenant, Account: "pg_ops", Name: "运营", RoleID: "8801", Status: 1, IsDeleted: 0},
		{ID: 9904, TenantID: defaultTenant, Account: "pg_ops_disabled", Name: "停用运营", RoleID: "8801", Status: 2, IsDeleted: 0},
		{ID: 9905, TenantID: defaultTenant, Account: "pg_ops_deleted", Name: "已删运营", RoleID: "8801", Status: 1, IsDeleted: 1},
		{ID: 9906, TenantID: defaultTenant, Account: "pg_disabled_role_user", Name: "停用角色用户", RoleID: "8802", Status: 1, IsDeleted: 0},
		{ID: 9907, TenantID: defaultTenant, Account: "pg_buyer", Name: "普通买家", RoleID: "8803", Status: 1, IsDeleted: 0},
	}).Error)

	// 2. 创建大小写混合租户 CaseTenant 与相似小写租户，验证 blade_ci_ai 下不会误串租户或误匹配大小写不同权限
	require.NoError(t, db.Create(&model.Tenant{ID: 8701, TenantID: "CaseTenant", TenantName: "大小写租户", Status: 1, IsDeleted: 0}).Error)
	caseCtx := tenant.WithTenant(t.Context(), "CaseTenant")
	require.NoError(t, db.WithContext(caseCtx).Create(&model.Role{
		ID: 8811, TenantID: "CaseTenant", RoleName: "Case运营", RoleAlias: "case_ops", Status: 1, IsDeleted: 0,
	}).Error)
	require.NoError(t, db.Create(&model.RoleMenu{ID: 8911, RoleID: 8811, MenuID: seededRefundMenuID}).Error)
	require.NoError(t, db.WithContext(caseCtx).Create(&model.User{
		ID: 9911, TenantID: "CaseTenant", Account: "case_ops_user", Name: "Case运营", RoleID: "8811", Status: 1, IsDeleted: 0,
	}).Error)

	// 3. commerce / desk 调用返回去重升序结果，排除停用、删除、停用角色和买家，不泄露 CaseTenant 用户
	resp, err := call("commerce", defaultTenant, &v1.ResolveNotificationRecipientsRequest{
		TenantId:   defaultTenant,
		Permission: commercev1.PermissionRechargeRefund,
	})
	require.NoError(t, err)
	require.Equal(t, []int64{9901, 9902, 9903}, resp.GetUserIds())

	respDesk, err := call("desk", defaultTenant, &v1.ResolveNotificationRecipientsRequest{
		TenantId:     defaultTenant,
		Permission:   commercev1.PermissionRechargeRefund,
		TargetDeptId: 100,
		TargetUserId: 9907,
	})
	require.NoError(t, err)
	require.Equal(t, []int64{9901, 9902, 9903}, respDesk.GetUserIds())

	// 4. blade_ci_ai 大小写防误匹配：casetenant != CaseTenant，COMMERCE:PAYMENT:REFUND != commerce:payment:refund
	_, err = call("commerce", "casetenant", &v1.ResolveNotificationRecipientsRequest{
		TenantId:   "casetenant",
		Permission: commercev1.PermissionRechargeRefund,
	})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	respUpperPerm, err := call("commerce", "CaseTenant", &v1.ResolveNotificationRecipientsRequest{
		TenantId:   "CaseTenant",
		Permission: "COMMERCE:PAYMENT:REFUND",
	})
	require.NoError(t, err)
	require.Empty(t, respUpperPerm.GetUserIds())

	respCase, err := call("commerce", "CaseTenant", &v1.ResolveNotificationRecipientsRequest{
		TenantId:   "CaseTenant",
		Permission: commercev1.PermissionRechargeRefund,
	})
	require.NoError(t, err)
	require.Equal(t, []int64{9911}, respCase.GetUserIds())

	// 5. 验证预置 administrator 角色 ID 常量匹配
	var adminRole model.Role
	require.NoError(t, db.WithContext(t0Ctx).Where("id = ?", seededAdminRoleID).Take(&adminRole).Error)
	require.Equal(t, "administrator", adminRole.RoleAlias)
}
