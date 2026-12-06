// Package server 验证商城用户目录的检索及访问边界。
package server

import (
	"context"
	"testing"

	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	v1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/rpc/rpctest"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// TestCommerceUserDirectory 覆盖最小投影、邮箱脱敏、按租户和部门限制的账号搜索。
func TestCommerceUserDirectory(t *testing.T) {
	s, db, actor := securityServer(t)
	const shop = "100001"
	actor = metadata.NewIncomingContext(actor, metadata.Pairs(rpc.MetadataTenantID, shop, rpc.MetadataUserID, "2"))
	require.NoError(t, db.AutoMigrate(&model.Tenant{}))
	require.NoError(t, db.Create(&model.Tenant{ID: 900, TenantID: shop, TenantName: "商城", Status: 1}).Error)
	require.NoError(t, db.WithContext(actor).Create(&[]model.User{
		{ID: 31, Account: "shop_alice", Email: "alice@example.test", Name: "Alice", DeptID: 100, Status: 1},
		{ID: 32, Account: "bob@example.test", Email: "bob@example.test", Name: "Bob", DeptID: 200, Status: 1},
		{ID: 33, Account: "shop_deleted", DeptID: 100, Status: 1, IsDeleted: 1},
	}).Error)
	require.NoError(t, db.WithContext(tenant.WithTenant(t.Context(), "other")).Create(&model.User{ID: 34, Account: "shop_other_tenant", DeptID: 100, Status: 1}).Error)
	require.NoError(t, db.Create(&model.Menu{ID: 930, Code: "commerce_asset_view", Action: commercev1.PermissionAssetView, Category: 2, Status: 1}).Error)
	require.NoError(t, db.Create(&model.RoleMenu{ID: 940, RoleID: 20, MenuID: 930}).Error)

	_, err := s.ListCommerceUsers(t.Context(), &v1.ListCommerceUsersRequest{})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	for _, keyword := range []string{"SHOP_", "ALICE@EXAMPLE.TEST"} {
		result, err := s.ListCommerceUsers(actor, &v1.ListCommerceUsersRequest{Keyword: keyword})
		require.NoError(t, err)
		require.Len(t, result.Users, 1)
		require.EqualValues(t, 31, result.Users[0].Id)
		require.Equal(t, "shop_alice", result.Users[0].Account)
	}
	result, err := s.ListCommerceUsers(actor, &v1.ListCommerceUsersRequest{Keyword: "bob@example.test"})
	require.NoError(t, err)
	require.Empty(t, result.Users)

	s.settingsCallers = map[string]rpc.ServiceCallerPolicy{
		"service-commerce": {Caller: "service-commerce", AllowedNamespaces: map[string]struct{}{"commerce-roster": {}}, AllowedTenants: map[string]struct{}{shop: {}}},
	}
	rosterRules := []rpctest.TestMachineRule{{
		Target:   "system",
		Methods:  []string{v1.SystemService_ListCommerceUsers_FullMethodName},
		Scope:    "blade.rpc.system.commerce-roster",
		Callers:  []string{"commerce", "other"},
		Identity: "either",
	}}
	issuer := rpctest.NewTestMachineIssuer(t, "commerce", "other", "system")
	srvInt := issuer.ServerInterceptor(t, "system", rosterRules)
	callAsMachine := func(service, tenantID string, req *v1.ListCommerceUsersRequest) (*v1.ListCommerceUsersResponse, error) {
		tok := ""
		if service != "" {
			tok = issuer.SignToken(t, service, "service-system", jwt.RPCMachineScope, "blade.rpc.system.commerce-roster", jwt.RPCTenantScope(tenantID))
		}
		md := metadata.Pairs(rpc.MetadataTenantID, tenantID)
		if tok != "" {
			md.Set("authorization", "Bearer "+tok)
		}
		inCtx := tenant.WithTenant(metadata.NewIncomingContext(t.Context(), md), tenantID)
		resp, callErr := srvInt(inCtx, req, &grpc.UnaryServerInfo{FullMethod: v1.SystemService_ListCommerceUsers_FullMethodName}, func(authCtx context.Context, r any) (any, error) {
			return s.ListCommerceUsers(authCtx, r.(*v1.ListCommerceUsersRequest))
		})
		if callErr != nil {
			return nil, callErr
		}
		return resp.(*v1.ListCommerceUsersResponse), nil
	}
	_, err = callAsMachine("", shop, &v1.ListCommerceUsersRequest{})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	_, err = callAsMachine("other", shop, &v1.ListCommerceUsersRequest{})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	_, err = callAsMachine("commerce", "other", &v1.ListCommerceUsersRequest{})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	result, err = callAsMachine("commerce", shop, &v1.ListCommerceUsersRequest{Keyword: "bob@example.test"})
	require.NoError(t, err)
	require.Len(t, result.Users, 1)
	require.EqualValues(t, 32, result.Users[0].Id)
	require.NotEqual(t, "bob@example.test", result.Users[0].Account)

	// 验证批量 OwnerIds 查询与按昵称前缀搜索
	batch, err := s.ListCommerceUsers(actor, &v1.ListCommerceUsersRequest{OwnerIds: []int64{31}})
	require.NoError(t, err)
	require.Len(t, batch.Users, 1)
	require.Equal(t, "Alice", batch.Users[0].Name)

	byName, err := s.ListCommerceUsers(actor, &v1.ListCommerceUsersRequest{Keyword: "ali"})
	require.NoError(t, err)
	require.Len(t, byName.Users, 1)
	require.EqualValues(t, 31, byName.Users[0].Id)

	_, err = s.ListCommerceUsers(actor, &v1.ListCommerceUsersRequest{OwnerIds: []int64{0}})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// 订单读取权限使用专用引用查询，不能读取积分目录。
	require.NoError(t, db.Where("menu_id = ?", 930).Delete(&model.RoleMenu{}).Error)
	require.NoError(t, db.Create(&model.Menu{ID: 931, Code: "commerce_order_view", Action: commercev1.PermissionOrderView, Category: 2, Status: 1}).Error)
	require.NoError(t, db.Create(&model.RoleMenu{ID: 941, RoleID: 20, MenuID: 931}).Error)
	_, err = s.ListCommerceUsers(actor, &v1.ListCommerceUsersRequest{OwnerIds: []int64{31}})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
}
