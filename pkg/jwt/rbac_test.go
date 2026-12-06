package jwt

import (
	"context"
	"testing"

	"github.com/go-blade/pkg/tenant"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestIsSuperAdminRole(t *testing.T) {
	require.True(t, IsSuperAdminRole("administrator"))
	require.True(t, IsSuperAdminRole("admin"))
	require.True(t, IsSuperAdminRole("user, Administrator "))
	require.True(t, IsSuperAdminRole(" viewer , ADMIN "))

	require.False(t, IsSuperAdminRole(""))
	require.False(t, IsSuperAdminRole("   "))
	require.False(t, IsSuperAdminRole("superadmin,editor"))
	require.False(t, IsSuperAdminRole("admin-readonly"))
}

func TestPermissionsMatchingAndWildcards(t *testing.T) {
	for _, wildcard := range []string{"*", "*/*", "*:*", "*:*:*"} {
		perms := []string{" " + wildcard + " "}
		require.True(t, HasGlobalWildcardPermission(perms), "wildcard=%s", wildcard)
		require.True(t, HasPermission(perms, "system:user:add", "system:user:edit"), "wildcard=%s", wildcard)
		require.True(t, HasAnyPermission(perms, "system:user:add", "other:op"), "wildcard=%s", wildcard)
		require.False(t, HasExactPermission(perms, true, "system:user:add"), "exact mode must ignore wildcard=%s", wildcard)
		require.False(t, HasExactPermission(perms, false, "system:user:add"), "exact mode must ignore wildcard=%s", wildcard)
	}

	userPerms := []string{" system:user:view ", "system:user:add"}
	require.False(t, HasGlobalWildcardPermission(userPerms))
	require.True(t, HasPermission(userPerms, "system:user:view"))
	require.True(t, HasPermission(userPerms, "system:user:view", " system:user:add "))
	require.False(t, HasPermission(userPerms, "system:user:view", "system:user:delete"))
	require.True(t, HasAnyPermission(userPerms, "system:user:delete", "system:user:add"))
	require.False(t, HasAnyPermission(userPerms, "system:user:delete"))
	require.True(t, HasExactPermission(userPerms, true, "system:user:view", "system:user:add"))
	require.False(t, HasExactPermission(userPerms, true, "system:user:view", "system:user:delete"))

	// 空入参边界
	require.False(t, HasPermission(nil, "a:b"))
	require.False(t, HasPermission([]string{"*"}))
	require.False(t, HasPermission([]string{"*"}, "   "))
	require.False(t, HasAnyPermission([]string{"*"}))
	require.False(t, HasExactPermission([]string{"a:b"}, true))
}

func TestRequireTenantClaims(t *testing.T) {
	// 1. nil / 无 claims -> ErrMissingTenantClaims (Unauthenticated)
	_, err := RequireTenantClaims(nil)
	require.ErrorIs(t, err, ErrMissingTenantClaims)
	require.Equal(t, codes.Unauthenticated, status.Code(err))

	_, err = RequireTenantClaims(context.Background())
	require.ErrorIs(t, err, ErrMissingTenantClaims)
	require.Equal(t, codes.Unauthenticated, status.Code(err))

	// 2. UserID <= 0 或 TenantID 为空 -> ErrMissingTenantClaims
	_, err = RequireTenantClaims(WithClaims(context.Background(), &BladeClaims{UserID: 0, TenantID: "000000"}))
	require.ErrorIs(t, err, ErrMissingTenantClaims)

	_, err = RequireTenantClaims(WithClaims(context.Background(), &BladeClaims{UserID: 10, TenantID: "  "}))
	require.ErrorIs(t, err, ErrMissingTenantClaims)

	// 3. 跨租户不一致（含默认租户兜底 vs 声明租户不一致） -> ErrTenantMismatch (PermissionDenied)
	crossCtx := WithClaims(tenant.WithTenant(context.Background(), "100002"), &BladeClaims{UserID: 10, TenantID: "100001"})
	_, err = RequireTenantClaims(crossCtx)
	require.ErrorIs(t, err, ErrTenantMismatch)
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	defaultTenantMismatch := WithClaims(context.Background(), &BladeClaims{UserID: 10, TenantID: "100001"})
	_, err = RequireTenantClaims(defaultTenantMismatch)
	require.ErrorIs(t, err, ErrTenantMismatch)
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 4. Claims 与上下文租户一致 -> 成功返回 Claims
	okCtx := WithClaims(tenant.WithTenant(context.Background(), "100001"), &BladeClaims{UserID: 10, TenantID: "100001", Account: "alice"})
	claims, err := RequireTenantClaims(okCtx)
	require.NoError(t, err)
	require.Equal(t, int64(10), claims.UserID)
	require.Equal(t, "100001", claims.TenantID)

	// 5. 默认租户 "000000" 无显式上下文时与 Claims "000000" 一致
	defaultOK := WithClaims(context.Background(), &BladeClaims{UserID: 1, TenantID: tenant.DefaultTenantID})
	claims, err = RequireTenantClaims(defaultOK)
	require.NoError(t, err)
	require.Equal(t, tenant.DefaultTenantID, claims.TenantID)
}
