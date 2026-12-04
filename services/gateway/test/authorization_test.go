// Package test 验证旧令牌、管理员降权和账号冻结的真实 HTTP 授权流程。
package test

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/stretchr/testify/require"
)

// TestGateway_StaleAdministratorAndFrozenAccountAreRejected 验证有缓存、有 MQ 时旧管理员声明仍不能保留权限。
func TestGateway_StaleAdministratorAndFrozenAccountAreRejected(t *testing.T) {
	g := newRegressionGateway(t)
	ctx := regressionTenant(t, g, "100001")
	actor := jwt.FromClaims(ctx)
	role, err := g.system.SaveRole(ctx, &systemv1.SaveRoleRequest{RoleName: "降权员工", RoleAlias: "staff"})
	require.NoError(t, err)
	tokens, err := g.jwt.GenerateToken(jwt.TokenPayload{TenantID: "100001", UserID: actor.UserID, RoleID: actor.RoleID, RoleName: "administrator"})
	require.NoError(t, err)
	request := func(path string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{"role_name":"新角色","role_alias":"new_role"}`))
		r.Header.Set("Blade-Auth", tokens.AccessToken)
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		g.server.ServeHTTP(w, r)
		return w
	}
	require.Equal(t, http.StatusOK, request("/blade-system/role/submit").Code)
	require.NoError(t, g.db.Exec("UPDATE blade_user SET role_id = ? WHERE id = ?", strconv.FormatInt(role.Id, 10), actor.UserID).Error)
	require.Equal(t, http.StatusForbidden, request("/blade-system/role/submit").Code)
	require.NoError(t, g.db.Exec("UPDATE blade_user SET status = 2 WHERE id = ?", actor.UserID).Error)
	require.Equal(t, http.StatusForbidden, request("/blade-system/user/update-password").Code)
}
