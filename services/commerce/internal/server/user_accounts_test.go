// Package server 验证商城零积分自动建账及首次入账的部门范围。
package server

import (
	"context"
	"testing"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/services/commerce/internal/asset"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

type accountTestDirectory struct{ users []*systemv1.CommerceUser }

func (d *accountTestDirectory) ListCommerceUsers(_ context.Context, request *systemv1.ListCommerceUsersRequest, _ ...grpc.CallOption) (*systemv1.ListCommerceUsersResponse, error) {
	out := &systemv1.ListCommerceUsersResponse{}
	for _, user := range d.users {
		if user.Id > request.AfterId && (request.OwnerId == 0 || request.OwnerId == user.Id) {
			out.Users = append(out.Users, user)
		}
	}
	return out, nil
}

// TestCommerceUserAccounts 验证空账户可见、自动建账幂等和已有积分保留。
func TestCommerceUserAccounts(t *testing.T) {
	db := sqliteDB(t)
	s := service(t, db)
	directory := &accountTestDirectory{users: []*systemv1.CommerceUser{
		{Id: 8, DeptId: 0, Account: "learner", Name: "新用户", Status: 1},
		{Id: 9, DeptId: 90, Account: "second", Name: "其他部门", Status: 1},
	}}
	s.WithUserDirectory(asset.UserDirectory{Client: directory})
	page, err := s.ListAccounts(actor(7), &v1.AccountListRequest{Current: 1, Size: 1})
	require.NoError(t, err)
	require.EqualValues(t, 2, page.Total)
	require.Equal(t, "learner", page.Records[0].OwnerAccount)
	require.Equal(t, "0", page.Records[0].Available)
	require.Empty(t, page.Records[0].Id)
	for range 2 {
		require.NoError(t, s.asset.SyncUserAccounts(t.Context()))
	}
	page, err = s.ListAccounts(actor(7), &v1.AccountListRequest{OwnerId: "8"})
	require.NoError(t, err)
	require.Len(t, page.Records, 1)
	require.NotEmpty(t, page.Records[0].Id)
	require.Equal(t, "0", page.Records[0].Available)
	var entryCount int64
	require.NoError(t, db.WithContext(actor(7)).Model(&model.AssetEntry{}).Count(&entryCount).Error)
	require.Zero(t, entryCount)

	s.policy = testPolicy{scope: database.DataScope{Type: database.DataScopeDept, DeptID: 81}}
	_, err = s.SetAccountStatus(actor(7), &v1.SetAccountStatusRequest{Id: page.Records[0].Id, StateRevision: "1", Status: 2})
	require.Error(t, err)
	directory.users[0].DeptId = 81
	page, err = s.ListAccounts(actor(7), &v1.AccountListRequest{})
	require.NoError(t, err)
	require.EqualValues(t, 1, page.Total)
	_, err = s.AdjustPoints(actor(7), &v1.AdjustPointsRequest{OwnerId: "8", AssetType: "POINTS", Delta: "12", Reason: "synthetic", RequestId: "user_directory_sync_01"})
	require.NoError(t, err)
	directory.users[0].DeptId = 90
	directory.users = append(directory.users, &systemv1.CommerceUser{Id: 10, DeptId: 81, Account: "newly_created", Status: 1})
	require.NoError(t, s.asset.SyncUserAccounts(t.Context()))
	page, err = s.ListAccounts(actor(7), &v1.AccountListRequest{})
	require.NoError(t, err)
	require.EqualValues(t, 2, page.Total)
	require.Equal(t, "12", page.Records[0].Available)
	require.Equal(t, "0", page.Records[1].Available)
	require.NotEmpty(t, page.Records[1].Id)
	require.NoError(t, db.WithContext(actor(7)).Model(&model.AssetEntry{}).Count(&entryCount).Error)
	require.EqualValues(t, 1, entryCount)
}
