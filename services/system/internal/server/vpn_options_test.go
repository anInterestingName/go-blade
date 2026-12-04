// Package server 验证 VPN 选择项遵循动作权限、租户与数据范围。
package server

import (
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

// TestVPNSelectionOptions 验证候选项搜索及其授权边界。
func TestVPNSelectionOptions(t *testing.T) {
	s, db, current := securityServer(t)
	const primary = "100001"
	const platform = tenant.DefaultTenantID
	const frozen = "100002"
	platformCtx := tenant.WithTenant(t.Context(), platform)
	current = metadata.NewIncomingContext(current, metadata.Pairs(rpc.MetadataTenantID, primary, rpc.MetadataUserID, "2"))
	operator := jwt.WithClaims(platformCtx, &jwt.BladeClaims{TenantID: platform, UserID: 7})
	operator = metadata.NewIncomingContext(operator, metadata.Pairs(rpc.MetadataTenantID, platform, rpc.MetadataUserID, "7"))

	require.NoError(t, db.AutoMigrate(&model.Tenant{}))
	require.NoError(t, db.Create(&[]model.Tenant{
		{ID: 900, TenantID: platform, TenantName: "平台", Status: 1},
		{ID: 901, TenantID: primary, TenantName: "联调租户", Status: 1},
		{ID: 902, TenantID: frozen, TenantName: "冻结租户", Status: 2},
		{ID: 903, TenantID: "100003", TenantName: "删除租户", Status: 1, IsDeleted: 1},
	}).Error)
	require.NoError(t, db.WithContext(platformCtx).Create(&model.Role{ID: 50, RoleAlias: "ops", Status: 1}).Error)
	require.NoError(t, db.WithContext(platformCtx).Create(&model.User{ID: 7, Account: "peer_platform", RoleID: "50", DeptID: 100, Status: 1}).Error)
	require.NoError(t, db.WithContext(current).Create(&[]model.User{
		{ID: 3, Account: "peer_one", RealName: "陈小明", DeptID: 100, Status: 1},
		{ID: 4, Account: "peer_other_dept", DeptID: 200, Status: 1},
		{ID: 5, Account: "peer_deleted", DeptID: 100, Status: 1, IsDeleted: 1},
		{ID: 6, Account: "peer_frozen", DeptID: 100, Status: 2},
	}).Error)
	require.NoError(t, db.Create(&[]model.Menu{
		{ID: 930, Code: "vpn_create", Action: vpnv1.PermissionAccountCreate, Category: 2, Status: 1},
		{ID: 931, Code: "vpn_bind", Action: vpnv1.PermissionAccountBind, Category: 2, Status: 1},
		{ID: 932, Code: "vpn_panel_binding", Action: vpnv1.PermissionPanelPlanView, Category: 2, Status: 1},
	}).Error)
	require.NoError(t, db.Create(&[]model.RoleMenu{
		{ID: 940, RoleID: 20, MenuID: 930}, {ID: 941, RoleID: 50, MenuID: 931}, {ID: 942, RoleID: 50, MenuID: 932},
	}).Error)

	create := &v1.ListVPNOptionsRequest{Permission: vpnv1.PermissionAccountCreate, Keyword: "peer_"}
	_, err := s.ListVPNOptions(t.Context(), create)
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	result, err := s.ListVPNOptions(current, create)
	require.NoError(t, err)
	require.Len(t, result.GetUsers(), 1)
	require.EqualValues(t, 3, result.GetUsers()[0].GetId())
	require.Equal(t, "陈小明", result.GetUsers()[0].GetName())
	create.Keyword = "陈小"
	result, err = s.ListVPNOptions(current, create)
	require.NoError(t, err)
	require.Len(t, result.GetUsers(), 1)
	create.Keyword = "%"
	result, err = s.ListVPNOptions(current, create)
	require.NoError(t, err)
	require.Empty(t, result.GetUsers())
	create.TargetTenantId = platform
	_, err = s.ListVPNOptions(current, create)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	create.TargetTenantId, create.Keyword = "", ""
	require.NoError(t, db.WithContext(current).Model(&model.Role{}).Where("id = ?", 20).Update("data_scope_type", 5).Error)
	result, err = s.ListVPNOptions(current, create)
	require.NoError(t, err)
	require.Len(t, result.GetUsers(), 1)
	require.EqualValues(t, 2, result.GetUsers()[0].GetId())

	bind := &v1.ListVPNOptionsRequest{Permission: vpnv1.PermissionAccountBind, Keyword: "租户"}
	_, err = s.ListVPNOptions(current, bind)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	result, err = s.ListVPNOptions(operator, bind)
	require.NoError(t, err)
	require.Len(t, result.GetTenants(), 1)
	require.Equal(t, primary, result.GetTenants()[0].GetTenantId())
	bind.TargetTenantId, bind.Keyword = primary, "peer"
	result, err = s.ListVPNOptions(operator, bind)
	require.NoError(t, err)
	require.Len(t, result.GetUsers(), 2)
	require.Equal(t, "peer_other_dept", result.GetUsers()[1].GetAccount())
	bind.TargetTenantId = frozen
	_, err = s.ListVPNOptions(operator, bind)
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	panel := &v1.ListVPNOptionsRequest{Permission: vpnv1.PermissionPanelPlanView, Keyword: "联调"}
	result, err = s.ListVPNOptions(operator, panel)
	require.NoError(t, err)
	require.Len(t, result.GetTenants(), 1)
	_, err = s.ListVPNOptions(current, panel)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
}
