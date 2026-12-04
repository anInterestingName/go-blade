// Package server 验证平台面板权限和租户菜单隔离。
package server

import (
	"context"
	"strconv"
	"testing"

	systemv1 "github.com/go-blade/api/proto/system/v1"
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

// TestVPNPanelBusinessAccess 验证普通内部 RPC 授权及精确权限实时撤销。
func TestVPNPanelBusinessAccess(t *testing.T) {
	s, db, ordinary := securityServer(t)
	const platformTenant = tenant.DefaultTenantID
	platform := tenant.WithTenant(t.Context(), platformTenant)
	require.NoError(t, db.AutoMigrate(&model.Tenant{}))
	require.NoError(t, db.Create(&[]model.Tenant{{ID: 900, TenantID: platformTenant, Status: 1}, {ID: 901, TenantID: "100001", Status: 1}}).Error)
	require.NoError(t, db.WithContext(platform).Create(&model.Role{ID: 50, RoleAlias: "administrator", Status: 1}).Error)
	require.NoError(t, db.WithContext(platform).Create(&model.User{ID: 7, Account: "platform", RoleID: "50", Status: 1}).Error)
	require.NoError(t, db.Create(&[]model.Menu{
		{ID: 920, Code: "vpnPanel", Path: vpnv1.PanelMenuPath, Category: 1, Status: 1},
		{ID: 921, Code: "vpn_panel_view", Action: vpnv1.PermissionPanelView, Category: 2, Status: 1},
		{ID: 922, Code: "vpn_panel_plan_view", Action: vpnv1.PermissionPanelPlanView, Category: 2, Status: 1},
	}).Error)
	require.NoError(t, db.Create(&[]model.RoleMenu{
		{ID: 930, RoleID: 50, MenuID: 920}, {ID: 931, RoleID: 50, MenuID: 921},
		{ID: 932, RoleID: 20, MenuID: 920}, {ID: 933, RoleID: 20, MenuID: 921},
		{ID: 934, RoleID: 50, MenuID: 922}, {ID: 935, RoleID: 20, MenuID: 922},
	}).Error)

	withIdentity := func(ctx context.Context, tid string, uid int64) context.Context {
		ctx = jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: tid, UserID: uid})
		return metadata.NewIncomingContext(ctx, metadata.Pairs(rpc.MetadataTenantID, tid, rpc.MetadataUserID, strconv.FormatInt(uid, 10)))
	}
	platform = withIdentity(platform, platformTenant, 7)
	ordinary = withIdentity(ordinary, "100001", 2)
	req := &systemv1.ResolveBusinessAccessRequest{Permission: vpnv1.PermissionPanelView}
	_, err := s.ResolveBusinessAccess(t.Context(), req)
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	policy, err := s.ResolveBusinessAccess(platform, req)
	require.NoError(t, err)
	require.True(t, policy.GetAllowed() && policy.GetAllData())
	binding := &systemv1.ResolveBusinessAccessRequest{Permission: vpnv1.PermissionPanelPlanView, TargetTenantId: "100001"}
	policy, err = s.ResolveBusinessAccess(platform, binding)
	require.NoError(t, err)
	require.True(t, policy.GetAllowed() && policy.GetAllData())
	_, err = s.ResolveBusinessAccess(ordinary, binding)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	binding.Permission = vpnv1.PermissionPanelPlanEdit
	_, err = s.ResolveBusinessAccess(platform, binding)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	binding.Permission = vpnv1.PermissionPanelPlanView
	binding.TargetTenantId = ""
	_, err = s.ResolveBusinessAccess(platform, binding)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	binding.TargetTenantId = "inactive"
	_, err = s.ResolveBusinessAccess(platform, binding)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	_, err = s.ResolveBusinessAccess(ordinary, req)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	for _, action := range []string{vpnv1.PermissionPanelEdit, vpnv1.PermissionPanelProbe} {
		_, err = s.ResolveBusinessAccess(platform, &systemv1.ResolveBusinessAccessRequest{Permission: action})
		require.Equal(t, codes.PermissionDenied, status.Code(err))
	}
	routes, err := s.GetUserRoutes(platform, &systemv1.GetUserRoutesRequest{UserId: 7})
	require.NoError(t, err)
	require.Len(t, routes.GetRoutes(), 1)
	require.Equal(t, vpnv1.PanelMenuPath, routes.GetRoutes()[0].GetPath())
	routes, err = s.GetUserRoutes(ordinary, &systemv1.GetUserRoutesRequest{UserId: 2})
	require.NoError(t, err)
	require.Empty(t, routes.GetRoutes())
	require.NoError(t, db.Model(&model.Menu{}).Where("id = ?", 921).Update("action", "*").Error)
	_, err = s.ResolveBusinessAccess(platform, req)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	routes, err = s.GetUserRoutes(platform, &systemv1.GetUserRoutesRequest{UserId: 7})
	require.NoError(t, err)
	require.Empty(t, routes.GetRoutes())
}
