// Package server 验证客户端令牌策略的授权和协议映射。
package server

import (
	"strings"
	"testing"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/auth/internal/hydra"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestClientTokenPolicy 验证已提交策略、存量继承、租户隔离和机器/Web 类型约束。
func TestClientTokenPolicy(t *testing.T) {
	s, _, ctx, _, backend, _ := authFixture(t)
	s.svcCtx.Config.Auth.ClientAudiences = []string{"service-vpn"}
	req := &authv1.ClientMutationRequest{
		Action: "create", OperationKey: "client-policy-test-1", Name: "machine", Kind: "machine", Scopes: []string{"blade.api.read"},
		TokenPolicy: &authv1.ClientTokenPolicy{Audiences: []string{"service-vpn"}, TenantIds: []string{"100002"}, AccessTokenSeconds: 90},
	}
	_, err := s.MutateClient(ctx, req)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	req.TokenPolicy.TenantIds[0] = "100001"
	backend.failCreate = true
	_, err = s.MutateClient(ctx, req)
	require.Equal(t, codes.Unavailable, status.Code(err))
	rows, err := s.ListClients(ctx, nil)
	require.NoError(t, err)
	require.Nil(t, rows.Records[0].TokenPolicy)
	pending, err := s.GetClient(ctx, &authv1.GetClientRequest{Id: rows.Records[0].Id})
	require.NoError(t, err)
	require.EqualValues(t, 90, pending.RecoveryRequest.GetTokenPolicy().GetAccessTokenSeconds())
	out, err := s.MutateClient(ctx, pending.RecoveryRequest)
	require.NoError(t, err)
	require.EqualValues(t, 90, out.Client.GetTokenPolicy().GetAccessTokenSeconds())
	remote := backend.clients[out.Client.ClientId]
	require.Equal(t, []string{"service-vpn"}, *remote.Audience)
	require.Equal(t, "90s", remote.MachineAccessLifespan)
	require.Contains(t, strings.Fields(remote.Scope), jwt.RPCTenantScope("100001"))
	require.Contains(t, strings.Fields(remote.Scope), jwt.RPCMachineScope)
	edit := &authv1.ClientMutationRequest{Action: "edit", OperationKey: "client-policy-test-2", Id: out.Client.Id, Revision: out.Client.Revision, Name: "updated", Kind: req.Kind, Scopes: req.Scopes}
	out, err = s.MutateClient(ctx, edit)
	require.NoError(t, err)
	require.EqualValues(t, 90, out.Client.GetTokenPolicy().GetAccessTokenSeconds())
	edit.OperationKey, edit.Revision = "client-policy-test-3", out.Client.Revision
	edit.TokenPolicy = &authv1.ClientTokenPolicy{RefreshTokenSeconds: 60}
	_, err = s.MutateClient(ctx, edit)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	body := hydra.ManagedClient{}
	applyProtocolPolicy(&body, &authv1.ClientInfo{Kind: "web", TokenPolicy: &authv1.ClientTokenPolicy{AccessTokenSeconds: 120, RefreshTokenSeconds: 3600}})
	require.Equal(t, "120s", body.CodeAccessLifespan)
	require.Equal(t, "120s", body.RefreshAccessLifespan)
	require.Equal(t, "3600s", body.CodeRefreshLifespan)
	require.Equal(t, "3600s", body.RefreshRefreshLifespan)
}

// TestClientTokenPolicyPlatformTenant 验证平台操作人仅能授予状态正常的目标租户。
func TestClientTokenPolicyPlatformTenant(t *testing.T) {
	s, _, ctx, actor, backend, _ := authFixture(t)
	s.svcCtx.Config.Auth.ClientAudiences = []string{"service-vpn"}
	actor.roles = []string{"administrator"}
	actor.tenantStatus = map[string]int32{"100002": 0}
	ctx = jwt.WithClaims(tenant.WithTenant(ctx, tenant.DefaultTenantID), &jwt.BladeClaims{TenantID: tenant.DefaultTenantID, UserID: 2})
	req := &authv1.ClientMutationRequest{
		Action: "create", OperationKey: "platform-policy-create", Name: "machine", Kind: "machine", Scopes: []string{"blade.api.read"},
		TokenPolicy: &authv1.ClientTokenPolicy{Audiences: []string{"service-vpn"}, TenantIds: []string{"100002"}},
	}
	_, err := s.MutateClient(ctx, req)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	actor.tenantStatus["100002"] = 1
	out, err := s.MutateClient(ctx, req)
	require.NoError(t, err)
	record := backend.clients[out.Client.ClientId]
	require.Equal(t, tenant.DefaultTenantID, record.Metadata["blade_tenant"])
	require.Contains(t, strings.Fields(record.Scope), jwt.RPCTenantScope("100002"))
	require.NotContains(t, strings.Fields(record.Scope), jwt.RPCTenantScope(tenant.DefaultTenantID))
}
