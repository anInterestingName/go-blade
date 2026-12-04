// Package server 验证商城用户目录的检索及访问边界。
package server

import (
	"context"
	"testing"

	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	v1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"github.com/stretchr/testify/require"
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
		"roster": {Credential: "synthetic-roster", AllowedNamespaces: map[string]struct{}{"commerce-roster": {}}, AllowedTenants: map[string]struct{}{shop: {}}},
	}
	machineCtx := func(tenantID, credential string) context.Context {
		outgoing := rpc.WithServiceCaller(tenant.WithTenant(t.Context(), tenantID), "roster", credential)
		md, _ := metadata.FromOutgoingContext(outgoing)
		md.Set(rpc.MetadataTenantID, tenantID)
		return metadata.NewIncomingContext(outgoing, md)
	}
	_, err = s.ListCommerceUsers(machineCtx(shop, "wrong"), &v1.ListCommerceUsersRequest{})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	_, err = s.ListCommerceUsers(machineCtx("other", "synthetic-roster"), &v1.ListCommerceUsersRequest{})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	result, err = s.ListCommerceUsers(machineCtx(shop, "synthetic-roster"), &v1.ListCommerceUsersRequest{Keyword: "bob@example.test"})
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
