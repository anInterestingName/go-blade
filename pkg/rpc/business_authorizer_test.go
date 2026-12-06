package rpc

import (
	"context"
	"testing"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/contract"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type stubBusinessAccessClient struct {
	calls int
	fn    func(context.Context, *systemv1.ResolveBusinessAccessRequest) (*systemv1.ResolveBusinessAccessResponse, error)
}

func (s *stubBusinessAccessClient) ResolveBusinessAccess(
	ctx context.Context,
	req *systemv1.ResolveBusinessAccessRequest,
	_ ...grpc.CallOption,
) (*systemv1.ResolveBusinessAccessResponse, error) {
	s.calls++
	return s.fn(ctx, req)
}

type stubUserIdentityClient struct {
	fn func(context.Context, *systemv1.GetUserRequest) (*systemv1.GetUserResponse, error)
}

func (s *stubUserIdentityClient) GetUser(
	ctx context.Context,
	req *systemv1.GetUserRequest,
	_ ...grpc.CallOption,
) (*systemv1.GetUserResponse, error) {
	return s.fn(ctx, req)
}

// TestBusinessAuthorizer_SnapshotAndModes 验证通用授权器的 ALL/ANY 组合、防伪造快照以及精确缓存复用。
func TestBusinessAuthorizer_SnapshotAndModes(t *testing.T) {
	ctx := jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{
		TenantID: "100001",
		UserID:   7,
		DeptID:   99,
		RoleName: "operator",
	})

	client := &stubBusinessAccessClient{
		fn: func(_ context.Context, req *systemv1.ResolveBusinessAccessRequest) (*systemv1.ResolveBusinessAccessResponse, error) {
			switch req.GetPermission() {
			case "p:skip":
				return nil, status.Error(codes.PermissionDenied, "denied")
			case "p:ok":
				return &systemv1.ResolveBusinessAccessResponse{
					Allowed:         true,
					UserId:          7,
					DeptId:          12,
					DeptIds:         []int64{12, 13},
					IncludeSelf:     true,
					TargetUserValid: true,
					TargetDeptId:    88,
				}, nil
			default:
				return nil, status.Error(codes.PermissionDenied, "denied")
			}
		},
	}

	authz := NewBusinessAuthorizer(BusinessAuthorizerOptions{
		Client:     client,
		DeptColumn: "owner_dept_id",
		UserColumn: "owner_user_id",
	})

	nextCtx, targetDept, err := authz.Authorize(ctx, []string{"p:skip", "p:ok", "p:unused"}, contract.PermissionModeAny, 22)
	require.NoError(t, err)
	require.Equal(t, 2, client.calls)
	require.Equal(t, snowflake.ID(88), targetDept)
	require.EqualValues(t, 12, jwt.FromClaims(nextCtx).DeptID)

	scope, ok := database.FromDataScope(nextCtx)
	require.True(t, ok)
	require.Equal(t, database.DataScopeUnion, scope.Type)
	require.Equal(t, "owner_dept_id", scope.DeptColumn)
	require.Equal(t, "owner_user_id", scope.UserColumn)

	// 仅命中真正通过的 p:ok 与对应 TargetUserId
	require.True(t, HasContractPermission(nextCtx, "p:ok", 22))
	require.False(t, HasContractPermission(nextCtx, "p:skip", 22))
	require.False(t, HasContractPermission(nextCtx, "p:unused", 22))
	require.False(t, HasContractPermission(nextCtx, "p:ok", 23))

	// 精确快照匹配：仅匹配相同参数，不越权命中其他参数
	cached, ok := ResolvedBusinessAccess(nextCtx, &systemv1.ResolveBusinessAccessRequest{
		Permission:   "p:ok",
		TargetUserId: 22,
	})
	require.True(t, ok)
	require.EqualValues(t, 88, cached.GetTargetDeptId())

	_, ok = ResolvedBusinessAccess(nextCtx, &systemv1.ResolveBusinessAccessRequest{
		Permission:     "p:ok",
		TargetTenantId: "000000",
		TargetUserId:   22,
	})
	require.False(t, ok)

	// 篡改租户或用户声明后快照立即失效
	tamperedTenant := tenant.WithTenant(nextCtx, "other")
	require.False(t, HasContractPermission(tamperedTenant, "p:ok", 22))
	_, ok = ResolvedBusinessAccess(tamperedTenant, &systemv1.ResolveBusinessAccessRequest{Permission: "p:ok", TargetUserId: 22})
	require.False(t, ok)

	tamperedUser := jwt.WithClaims(nextCtx, &jwt.BladeClaims{TenantID: "100001", UserID: 8})
	require.False(t, HasContractPermission(tamperedUser, "p:ok", 22))
}

// TestAuthorizeRealtimeUser 验证基于 System.GetUser 的共享实时身份与权限校验辅助函数。
func TestAuthorizeRealtimeUser(t *testing.T) {
	ctx := jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{
		TenantID: "100001",
		UserID:   7,
	})

	client := &stubUserIdentityClient{
		fn: func(_ context.Context, req *systemv1.GetUserRequest) (*systemv1.GetUserResponse, error) {
			require.EqualValues(t, 7, req.GetUserId())
			return &systemv1.GetUserResponse{
				User:           &systemv1.UserInfo{Id: 7, TenantId: "100001", Status: 1},
				Roles:          []string{"operator"},
				Permissions:    []string{"report:view"},
				DataScopeTypes: []int32{int32(database.DataScopeAll)},
			}, nil
		},
	}

	id, err := AuthorizeRealtimeUser(ctx, client, "report:view", "缺少报表操作权限")
	require.NoError(t, err)
	require.True(t, id.AllDataScope)
	require.False(t, id.IsSuperAdmin)
	require.True(t, id.HasPermission("report:view"))

	_, err = AuthorizeRealtimeUser(ctx, client, "report:edit", "缺少报表操作权限")
	require.Equal(t, codes.PermissionDenied, status.Code(err))
}
