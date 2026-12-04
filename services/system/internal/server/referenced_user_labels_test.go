// Package server 验证业务引用名称授权及投影边界。
package server

import (
	"testing"

	v1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// TestResolveReferencedUserLabels 验证转发身份、租户、批量上限与最小用户名称投影。
func TestResolveReferencedUserLabels(t *testing.T) {
	s, db, actor := securityServer(t)
	const tenantID = "100001"
	require.NoError(t, db.WithContext(actor).Create(&[]model.User{
		{ID: 9007199254740993, Account: "bob@example.test", Name: "Bob", Status: 2},
		{ID: 32, Account: "deleted", Name: "Deleted", IsDeleted: 1},
	}).Error)
	require.NoError(t, db.WithContext(tenant.WithTenant(t.Context(), "other")).Create(&model.User{ID: 33, Account: "other", Name: "Other"}).Error)
	req := &v1.ResolveReferencedUserLabelsRequest{
		Purpose: v1.ReferencedUserPurpose_REFERENCED_USER_PURPOSE_COMMERCE_ORDER_BUYER,
		UserIds: []string{"9007199254740993", "32", "33", "999"},
	}
	_, err := s.ResolveReferencedUserLabels(actor, req)
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	mismatchedTenant := metadata.NewIncomingContext(actor, metadata.Pairs(rpc.MetadataTenantID, "other", rpc.MetadataUserID, "2"))
	_, err = s.ResolveReferencedUserLabels(mismatchedTenant, req)
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	ctx := metadata.NewIncomingContext(actor, metadata.Pairs(rpc.MetadataTenantID, tenantID, rpc.MetadataUserID, "2"))
	// 查名只读用户投影，授权由读取主记录的业务服务完成。
	require.NoError(t, db.Migrator().DropTable(&model.Menu{}))
	res, err := s.ResolveReferencedUserLabels(ctx, req)
	require.NoError(t, err)
	require.Len(t, res.Users, 1)
	require.Equal(t, "9007199254740993", res.Users[0].Id)
	require.Equal(t, "Bob", res.Users[0].Name)
	require.NotContains(t, res.Users[0].Account, "bob@example.test")
	for _, keyword := range []string{"bo", "BOB@EXAMPLE.TEST"} {
		req.Keyword = keyword
		res, err = s.ResolveReferencedUserLabels(ctx, req)
		require.NoError(t, err)
		require.Len(t, res.Users, 1)
	}
	req.Keyword = "bob@"
	res, err = s.ResolveReferencedUserLabels(ctx, req)
	require.NoError(t, err)
	require.Empty(t, res.Users)
	req.UserIds = make([]string, 101)
	_, err = s.ResolveReferencedUserLabels(ctx, req)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	req.Purpose = v1.ReferencedUserPurpose_REFERENCED_USER_PURPOSE_UNSPECIFIED
	req.UserIds = []string{"9007199254740993"}
	_, err = s.ResolveReferencedUserLabels(ctx, req)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}
