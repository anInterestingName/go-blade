// Package handler 验证网关授权失败时不会执行写操作。
package handler

import (
	"net/http"
	"net/http/httptest"
	"regexp"
	"testing"

	"github.com/go-blade/api/openapi"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/jwt"
	pkgmiddleware "github.com/go-blade/pkg/middleware"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/rest"
	"gopkg.in/yaml.v3"
	"strings"
)

// TestWritePermission_EmptyRoleIsDenied 验证空角色身份不能绕过写接口权限。
func TestWritePermission_EmptyRoleIsDenied(t *testing.T) {
	r := httptest.NewRequest(http.MethodPost, "/write", nil)
	r = r.WithContext(pkgmiddleware.WithClaims(r.Context(), &jwt.BladeClaims{UserID: 1}))
	w := httptest.NewRecorder()
	called := false
	requireWritePerm("user:add")(func(http.ResponseWriter, *http.Request) { called = true })(w, r)
	require.False(t, called)
	require.Equal(t, http.StatusForbidden, w.Code)
}

// TestRouteAuthorization_ContractCoverage 验证每条路由明确声明访问策略，受保护路由确实拒绝无权限用户。
func TestRouteAuthorization_ContractCoverage(t *testing.T) {
	var doc struct {
		Paths map[string]map[string]struct {
			Access      string   `yaml:"x-access"`
			Permissions []string `yaml:"x-permissions"`
		} `yaml:"paths"`
	}
	require.NoError(t, yaml.Unmarshal(openapi.SpecYAML, &doc))
	server := rest.MustNewServer(rest.RestConf{Host: "127.0.0.1", Port: 0})
	t.Cleanup(server.Stop)
	service := &svc.ServiceContext{
		CommerceClient: &commerceMock{},
		SystemClient:   &commerceIdentity{},
	}
	service.Config.CommerceTenantID = "shop"
	RegisterHandlers(server, service)
	pathParameter := regexp.MustCompile(`/:([A-Za-z_][A-Za-z_0-9]*)`)
	for _, route := range server.Routes() {
		contractPath := pathParameter.ReplaceAllString(route.Path, "/{${1}}")
		policy := doc.Paths[contractPath][strings.ToLower(route.Method)]
		require.Contains(t, []string{"public", "authenticated", "permission"}, policy.Access, route.Path)
		if policy.Access != "permission" {
			continue
		}
		require.NotEmpty(t, policy.Permissions, route.Path)
		t.Run(route.Method+route.Path, func(t *testing.T) {
			r := httptest.NewRequest(route.Method, route.Path, nil)
			r = r.WithContext(jwt.WithClaims(tenant.WithTenant(r.Context(), "shop"), &jwt.BladeClaims{UserID: 7, RoleName: "staff", TenantID: "shop"}))
			w := httptest.NewRecorder()
			route.Handler(w, r)
			require.Equal(t, http.StatusForbidden, w.Code, route.Path)
		})
	}
}

// TestGetTenantBeforeInvoke_PlatformOnlyCrossTenant 验证非平台租户即使拥有 tenant:list 也不得通过网关跨租户查询其他租户。
func TestGetTenantBeforeInvoke_PlatformOnlyCrossTenant(t *testing.T) {
	ctx100001 := pkgmiddleware.WithPermissions(
		pkgmiddleware.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{UserID: 1, TenantID: "100001", RoleName: "administrator"}),
		[]string{"tenant:list"},
	)
	err := getTenantBeforeInvoke(ctx100001, nil, &systemv1.GetTenantRequest{TenantId: "000000"})
	var ce *xerr.CodeError
	require.ErrorAs(t, err, &ce)
	require.Equal(t, xerr.Forbidden, ce.GetCode())

	// 同租户查询仍放行。
	require.NoError(t, getTenantBeforeInvoke(ctx100001, nil, &systemv1.GetTenantRequest{TenantId: "100001"}))

	// 平台租户持有 tenant:list 时允许跨租户查询。
	ctx000000 := pkgmiddleware.WithPermissions(
		pkgmiddleware.WithClaims(tenant.WithTenant(t.Context(), tenant.DefaultTenantID), &jwt.BladeClaims{UserID: 1, TenantID: tenant.DefaultTenantID, RoleName: "operator"}),
		[]string{"tenant:list"},
	)
	require.NoError(t, getTenantBeforeInvoke(ctx000000, nil, &systemv1.GetTenantRequest{TenantId: "100001"}))
}
