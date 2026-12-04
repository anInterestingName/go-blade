// Package server 验证客户端目录的基础元数据、幂等回放及可恢复删除。
package server

import (
	"testing"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/services/auth/internal/model"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestClientDirectoryPersistsBaseFields 验证客户端目录的元数据和原有可恢复操作兼容。
func TestClientDirectoryPersistsBaseFields(t *testing.T) {
	s, db, ctx, _, backend, _ := authFixture(t)
	require.NoError(t, db.Use(database.NewAuditPlugin()))
	ctx = jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: "100001", UserID: 1, DeptID: 101})
	req := &authv1.ClientMutationRequest{Action: "create", OperationKey: "client-base-create-001", Name: "machine", Kind: "machine", Scopes: []string{"blade.api.read"}}
	created, err := s.MutateClient(ctx, req)
	require.NoError(t, err)
	var before model.ClientRecord
	require.NoError(t, db.WithContext(ctx).First(&before, created.Client.Id).Error)
	require.Equal(t, snowflake.ID(1), before.CreateUser)
	require.Equal(t, snowflake.ID(101), before.CreateDept)
	require.Equal(t, snowflake.ID(1), before.UpdateUser)
	require.NotNil(t, before.CreateTime)
	require.NotNil(t, before.UpdateTime)
	require.False(t, before.CreateTime.IsZero())
	replayed, err := s.MutateClient(ctx, req)
	require.NoError(t, err)
	require.True(t, replayed.Replayed)
	var replay model.ClientRecord
	require.NoError(t, db.WithContext(ctx).First(&replay, before.ID).Error)
	require.True(t, before.UpdateTime.Equal(*replay.UpdateTime), "幂等回放不制造新的修改时间")

	ctx = jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: "100001", UserID: 2, DeptID: 202})
	rotated, err := s.MutateClient(ctx, &authv1.ClientMutationRequest{Action: "rotate", OperationKey: "client-base-rotate-001", Id: created.Client.Id, Revision: created.Client.Revision})
	require.NoError(t, err)
	var changed model.ClientRecord
	require.NoError(t, db.WithContext(ctx).First(&changed, before.ID).Error)
	require.Equal(t, snowflake.ID(2), changed.UpdateUser)
	require.Equal(t, before.CreateUser, changed.CreateUser)
	require.Equal(t, before.CreateDept, changed.CreateDept)
	require.True(t, before.CreateTime.Equal(*changed.CreateTime))

	remove := &authv1.ClientMutationRequest{Action: "delete", OperationKey: "client-base-delete-001", Id: rotated.Client.Id, Revision: rotated.Client.Revision}
	backend.failDelete = true
	_, err = s.MutateClient(ctx, remove)
	require.Equal(t, codes.Unavailable, status.Code(err))
	backend.failDelete = false
	_, err = s.MutateClient(ctx, remove)
	require.NoError(t, err)
	var deleted model.ClientRecord
	require.NoError(t, db.WithContext(ctx).First(&deleted, before.ID).Error)
	require.Equal(t, "deleted", deleted.State)
	require.Equal(t, snowflake.ID(2), deleted.UpdateUser)
	require.Equal(t, before.CreateDept, deleted.CreateDept)
	require.True(t, before.CreateTime.Equal(*deleted.CreateTime))
}
