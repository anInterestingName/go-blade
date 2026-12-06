// Package server 验证Commerce实时精确权限、多角色范围、目标身份和转发身份校验。
package server

import (
	"testing"

	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	v1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// TestCommerceBusinessAccess 验证旧admin声明、部分角色、实时撤权及目标有效性。
func TestCommerceBusinessAccess(t *testing.T) {
	s, db, ctx := securityServer(t)
	require.NoError(t, db.AutoMigrate(&model.Tenant{}))
	require.NoError(t, db.Create(&model.Tenant{ID: 900, TenantID: "100001", Status: 1}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&[]model.Dept{{ID: 100, DeptName: "root"}, {ID: 101, ParentID: 100, DeptName: "child"}}).Error)
	require.NoError(t, db.WithContext(ctx).Model(&model.User{}).Where("id=2").Update("role_id", "20,30,40").Error)
	require.NoError(t, db.Create(&model.Menu{ID: 901, Code: "commerce_asset_adjust", Category: 2, Action: "commerce:asset:adjust", Status: 1}).Error)
	require.NoError(t, db.Create(&model.RoleMenu{ID: 902, RoleID: 20, MenuID: 901}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&model.User{ID: 8, Account: "target", Status: 1, DeptID: 101}).Error)
	ctx = jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: "100001", UserID: 2, RoleName: "admin", DeptID: 999})
	req := &v1.ResolveBusinessAccessRequest{Permission: "commerce:asset:adjust", TargetUserId: 8}
	r, err := s.resolveBusinessAccess(ctx, req)
	require.NoError(t, err)
	require.False(t, r.AllData)
	require.ElementsMatch(t, []int64{100, 101}, r.DeptIds)
	require.True(t, r.IncludeSelf)
	require.EqualValues(t, 100, r.DeptId)
	require.True(t, r.TargetUserValid)
	require.EqualValues(t, 101, r.TargetDeptId)
	_, err = s.resolveBusinessAccess(ctx, &v1.ResolveBusinessAccessRequest{Permission: "commerce:inventory:import"})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	require.NoError(t, db.WithContext(ctx).Model(&model.User{}).Where("id=8").Update("status", 2).Error)
	_, err = s.resolveBusinessAccess(ctx, req)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	other := tenant.WithTenant(ctx, "other")
	_, err = s.resolveBusinessAccess(other, req)
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	require.NoError(t, db.Model(&model.Menu{}).Where("id=901").Update("status", 2).Error)
	_, err = s.resolveBusinessAccess(ctx, &v1.ResolveBusinessAccessRequest{Permission: "commerce:asset:adjust"})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	require.NoError(t, db.Model(&model.Menu{}).Where("id=901").Update("status", 1).Error)
	require.NoError(t, db.WithContext(ctx).Model(&model.Role{}).Where("id=20").Update("status", 2).Error)
	_, err = s.resolveBusinessAccess(ctx, &v1.ResolveBusinessAccessRequest{Permission: "commerce:asset:adjust"})
	require.Equal(t, codes.PermissionDenied, status.Code(err), "停用角色不能授予action")
	_, err = s.ResolveBusinessAccess(ctx, req)
	require.Equal(t, codes.Unauthenticated, status.Code(err), "缺少明确Metadata时不得调用内部授权")
}

// TestCommerceSelfServiceRoleAccess 验证买家授权沿用系统通配规则，并始终返回本人范围。
func TestCommerceSelfServiceRoleAccess(t *testing.T) {
	s, db, ctx := securityServer(t)
	require.NoError(t, db.AutoMigrate(&model.Tenant{}))
	require.NoError(t, db.Create(&model.Tenant{ID: 900, TenantID: "100001", Status: 1}).Error)
	require.NoError(t, db.WithContext(ctx).Model(&model.Role{}).Where("id = ?", 20).Update("data_scope_type", 0).Error)
	require.NoError(t, db.WithContext(ctx).Model(&model.User{}).Where("id = ?", 2).Update("role_id", "20").Error)
	require.NoError(t, db.Create(&model.Menu{ID: 901, Code: "commerce_test_action", Category: 2, Action: "*", Status: 1}).Error)
	require.NoError(t, db.Create(&model.RoleMenu{ID: 902, RoleID: 20, MenuID: 901}).Error)
	req := &v1.ResolveBusinessAccessRequest{Permission: commercev1.PermissionMyOrders}

	for _, action := range []string{"*", "*:*:*", commercev1.PermissionMyOrders} {
		require.NoError(t, db.Model(&model.Menu{}).Where("id = ?", 901).Update("action", action).Error)
		r, err := s.resolveBusinessAccess(ctx, req)
		require.NoError(t, err)
		require.EqualValues(t, 2, r.GetUserId())
		require.True(t, r.GetAllowed())
		require.True(t, r.GetIncludeSelf())
		require.False(t, r.GetAllData())
		require.Empty(t, r.GetDeptIds())
	}
	require.NoError(t, db.WithContext(ctx).Model(&model.User{}).Where("id = ?", 2).Update("status", 2).Error)
	_, err := s.resolveBusinessAccess(ctx, req)
	require.Equal(t, codes.Unauthenticated, status.Code(err))
}

// TestGenericRealtimePermissionResolve 验证移除硬编码前缀限制后任意注册服务的精确权限码均可复核。
func TestGenericRealtimePermissionResolve(t *testing.T) {
	s, db, ctx := securityServer(t)
	require.NoError(t, db.AutoMigrate(&model.Tenant{}))
	require.NoError(t, db.Create(&model.Tenant{ID: 900, TenantID: "100001", Status: 1}).Error)
	require.NoError(t, db.Create(&model.Menu{ID: 950, Code: "ai_prompt_view", Category: 2, Action: "ai:prompt:view", Status: 1}).Error)
	require.NoError(t, db.Create(&model.RoleMenu{ID: 951, RoleID: 20, MenuID: 950}).Error)

	ctx = jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: "100001", UserID: 2})
	ctx = metadata.NewIncomingContext(ctx, metadata.Pairs(rpc.MetadataTenantID, "100001", rpc.MetadataUserID, "2"))
	resp, err := s.ResolveBusinessAccess(ctx, &v1.ResolveBusinessAccessRequest{Permission: "ai:prompt:view"})
	require.NoError(t, err)
	require.True(t, resp.GetAllowed())

	for _, bad := range []string{"", "ai:prompt:*", "ai:prompt:view ", "ai prompt"} {
		_, err = s.ResolveBusinessAccess(ctx, &v1.ResolveBusinessAccessRequest{Permission: bad})
		require.Equal(t, codes.InvalidArgument, status.Code(err))
	}
}
