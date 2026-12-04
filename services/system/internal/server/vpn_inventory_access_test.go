package server

import (
	"context"
	"strconv"
	"testing"

	v1 "github.com/go-blade/api/proto/system/v1"
	vpnv1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// TestVPNAccountBusinessAccess 验证平台精确权限及跨租户关联校验。
func TestVPNAccountBusinessAccess(t *testing.T) {
	s, db, ordinary := securityServer(t)
	const platform = tenant.DefaultTenantID
	const target = "100001"
	require.NoError(t, db.AutoMigrate(&model.Tenant{}))
	require.NoError(t, db.Create(&[]model.Tenant{{ID: 900, TenantID: platform, Status: 1}, {ID: 901, TenantID: target, Status: 1}}).Error)
	platformCtx := tenant.WithTenant(t.Context(), platform)
	require.NoError(t, db.WithContext(platformCtx).Create(&model.Role{ID: 50, RoleAlias: "ops", Status: 1}).Error)
	require.NoError(t, db.WithContext(platformCtx).Create(&model.User{ID: 7, Account: "vpn-ops", RoleID: "50", Status: 1}).Error)
	require.NoError(t, db.Create(&[]model.Menu{
		{ID: 930, Code: "vpn_account_view", Action: vpnv1.PermissionAccountView, Category: 2, Status: 1},
		{ID: 931, Code: "vpn_account_bind", Action: vpnv1.PermissionAccountBind, Category: 2, Status: 1},
		{ID: 932, Code: "vpnAccounts", Path: vpnv1.AccountMenuPath, Category: 1, Status: 1},
		{ID: 933, Code: "vpn_account_create", Action: vpnv1.PermissionAccountCreate, Category: 2, Status: 1},
	}).Error)
	require.NoError(t, db.Create(&[]model.RoleMenu{
		{ID: 940, RoleID: 50, MenuID: 931}, {ID: 941, RoleID: 20, MenuID: 930}, {ID: 942, RoleID: 20, MenuID: 931},
		{ID: 943, RoleID: 20, MenuID: 932}, {ID: 944, RoleID: 20, MenuID: 933},
	}).Error)
	withIdentity := func(ctx context.Context, tid string, uid int64) context.Context {
		ctx = jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: tid, UserID: uid})
		return metadata.NewIncomingContext(ctx, metadata.Pairs(rpc.MetadataTenantID, tid, rpc.MetadataUserID, strconv.FormatInt(uid, 10)))
	}
	ordinary = withIdentity(ordinary, target, 2)
	platformCtx = withIdentity(platformCtx, platform, 7)
	lookup := &v1.ResolveBusinessAccessRequest{Permission: vpnv1.PermissionAccountBind}
	_, err := s.ResolveBusinessAccess(platformCtx, lookup)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	lookup.CheckPermissionOnly = true
	decision, err := s.ResolveBusinessAccess(platformCtx, lookup)
	require.NoError(t, err)
	require.True(t, decision.GetAllowed())
	require.False(t, decision.GetTargetUserValid())
	_, err = s.ResolveBusinessAccess(ordinary, lookup)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	lookup.TargetTenantId = target
	_, err = s.ResolveBusinessAccess(platformCtx, lookup)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = s.ResolveBusinessAccess(platformCtx, &v1.ResolveBusinessAccessRequest{
		Permission: vpnv1.PermissionAccountCreate, CheckPermissionOnly: true,
	})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	bind := &v1.ResolveBusinessAccessRequest{Permission: vpnv1.PermissionAccountBind, TargetTenantId: target, TargetUserId: 2}
	_, err = s.ResolveBusinessAccess(t.Context(), bind)
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	_, err = s.ResolveBusinessAccess(ordinary, bind)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	decision, err = s.ResolveBusinessAccess(platformCtx, bind)
	require.NoError(t, err)
	require.True(t, decision.GetAllowed() && decision.GetTargetUserValid())
	require.EqualValues(t, 100, decision.GetTargetDeptId())

	bind.TargetTenantId = platform
	_, err = s.ResolveBusinessAccess(platformCtx, bind)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	bind.TargetTenantId = target
	require.NoError(t, db.WithContext(ordinary).Model(&model.User{}).Where("id = ?", 2).Update("is_deleted", 1).Error)
	_, err = s.ResolveBusinessAccess(platformCtx, bind)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	require.NoError(t, db.WithContext(ordinary).Model(&model.User{}).Where("id = ?", 2).Update("is_deleted", 0).Error)

	view := &v1.ResolveBusinessAccessRequest{Permission: vpnv1.PermissionAccountView}
	decision, err = s.ResolveBusinessAccess(ordinary, view)
	require.NoError(t, err)
	require.True(t, decision.GetAllowed())
	require.False(t, decision.GetAllData())
	routes, err := s.GetUserRoutes(ordinary, &v1.GetUserRoutesRequest{UserId: 2})
	require.NoError(t, err)
	require.Contains(t, routes.GetButtons(), vpnv1.PermissionAccountView)
	require.NotContains(t, routes.GetButtons(), vpnv1.PermissionAccountBind)
	require.Len(t, routes.GetRoutes(), 1)
	require.Equal(t, vpnv1.AccountMenuPath, routes.GetRoutes()[0].GetPath())
	create := &v1.ResolveBusinessAccessRequest{Permission: vpnv1.PermissionAccountCreate, TargetUserId: 2}
	decision, err = s.ResolveBusinessAccess(ordinary, create)
	require.NoError(t, err)
	require.True(t, decision.GetTargetUserValid())
	require.EqualValues(t, 100, decision.GetTargetDeptId())
	create.TargetUserId = 7
	_, err = s.ResolveBusinessAccess(ordinary, create)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	create.TargetTenantId = platform
	_, err = s.ResolveBusinessAccess(ordinary, create)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = s.ResolveBusinessAccess(ordinary, &v1.ResolveBusinessAccessRequest{Permission: vpnv1.PermissionAccountQuota})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	view.TargetTenantId = platform
	_, err = s.ResolveBusinessAccess(ordinary, view)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

// TestVPNPlanBusinessAccess 验证普通 RPC 中的显式身份与当前租户精确目录授权。
func TestVPNPlanBusinessAccess(t *testing.T) {
	s, db, primary := securityServer(t)
	const tid = "100001"
	require.NoError(t, db.AutoMigrate(&model.Tenant{}))
	require.NoError(t, db.Create(&model.Tenant{ID: 901, TenantID: tid, Status: 1}).Error)
	require.NoError(t, db.Create(&[]model.Menu{
		{ID: 930, Code: "vpn_plan_view", Action: vpnv1.PermissionPlanView, Category: 2, Status: 1},
		{ID: 931, Code: "vpn_plan_wildcard", Action: "vpn:plan:*", Category: 2, Status: 1},
		{ID: 932, Code: "vpnPlans", Path: vpnv1.PlanMenuPath, Component: "views/vpn/plans", Category: 1, Status: 1},
	}).Error)
	require.NoError(t, db.Create(&[]model.RoleMenu{
		{ID: 940, RoleID: 20, MenuID: 930}, {ID: 941, RoleID: 20, MenuID: 931}, {ID: 942, RoleID: 20, MenuID: 932},
	}).Error)
	ctx := jwt.WithClaims(primary, &jwt.BladeClaims{TenantID: tid, UserID: 2})
	ctx = metadata.NewIncomingContext(ctx, metadata.Pairs(rpc.MetadataTenantID, tid, rpc.MetadataUserID, "2"))
	read := &v1.ResolveBusinessAccessRequest{Permission: vpnv1.PermissionPlanView}
	_, err := s.ResolveBusinessAccess(t.Context(), read)
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	out, err := s.ResolveBusinessAccess(ctx, read)
	require.NoError(t, err)
	require.True(t, out.GetAllowed() && out.GetAllData())
	require.EqualValues(t, 2, out.GetUserId())
	_, err = s.ResolveBusinessAccess(ctx, &v1.ResolveBusinessAccessRequest{Permission: vpnv1.PermissionPlanPublish})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	_, err = s.ResolveBusinessAccess(ctx, &v1.ResolveBusinessAccessRequest{Permission: vpnv1.PermissionPlanView, TargetTenantId: "000000"})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	nav, err := s.GetUserRoutes(ctx, &v1.GetUserRoutesRequest{UserId: 2})
	require.NoError(t, err)
	require.Len(t, nav.GetRoutes(), 1)
	require.Equal(t, vpnv1.PlanMenuPath, nav.GetRoutes()[0].GetPath())
	require.Contains(t, nav.GetButtons(), vpnv1.PermissionPlanView)
	require.NoError(t, db.Delete(&model.RoleMenu{ID: 940}).Error)
	nav, err = s.GetUserRoutes(ctx, &v1.GetUserRoutesRequest{UserId: 2})
	require.NoError(t, err)
	require.Empty(t, nav.GetRoutes())
}
