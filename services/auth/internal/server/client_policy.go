// Package server 校验并同步客户端目录的 OAuth2 策略。
package server

import (
	"context"
	"slices"
	"strconv"
	"strings"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/services/auth/internal/hydra"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *AuthServer) validateTokenPolicy(ctx context.Context, actor *clientOperator, req *authv1.ClientMutationRequest) error {
	p := req.TokenPolicy
	if p == nil {
		return nil
	}
	if p.AccessTokenSeconds < 0 || p.AccessTokenSeconds > 86400 || p.RefreshTokenSeconds < 0 || p.RefreshTokenSeconds > 31536000 {
		return status.Error(codes.InvalidArgument, "令牌有效期超出范围")
	}
	if req.Kind == "web" {
		if len(p.Audiences) != 0 || len(p.TenantIds) != 0 || (!req.RefreshEnabled && p.RefreshTokenSeconds != 0) {
			return status.Error(codes.InvalidArgument, "Web 客户端只支持访问令牌和已启用的刷新令牌有效期")
		}
		return nil
	}
	if p.RefreshTokenSeconds != 0 || len(p.Audiences) > 16 || len(p.TenantIds) > 64 ||
		(len(p.Audiences) == 0) != (len(p.TenantIds) == 0) {
		return status.Error(codes.InvalidArgument, "机器客户端必须同时配置受众和获准租户，且不支持刷新令牌")
	}
	for _, audience := range p.Audiences {
		if audience == "" || strings.ContainsAny(audience, " \t\r\n") || !slices.Contains(s.svcCtx.Config.Auth.ClientAudiences, audience) {
			return status.Error(codes.InvalidArgument, "令牌受众未列入部署白名单")
		}
	}
	checked := make(map[string]bool, len(p.TenantIds))
	for _, id := range p.TenantIds {
		if jwt.RPCTenantScope(id) == "" {
			return status.Error(codes.InvalidArgument, "获准租户格式无效")
		}
		if id == actor.TenantID || checked[id] {
			continue
		}
		if !actor.platform {
			return status.Error(codes.PermissionDenied, "跨租户授权需要平台管理员")
		}
		target, err := s.svcCtx.SystemClient.GetTenant(ctx, &systemv1.GetTenantRequest{TenantId: id})
		if err != nil {
			return err
		}
		if target.GetTenant().GetTenantId() != id || target.GetTenant().GetStatus() != 1 {
			return status.Error(codes.InvalidArgument, "获准租户不可用")
		}
		checked[id] = true
	}
	return nil
}

func clientProtocolScope(info *authv1.ClientInfo) string {
	scopes := slices.Clone(info.Scopes)
	if info.Kind == "machine" && len(info.GetTokenPolicy().GetAudiences()) > 0 {
		scopes = append(scopes, jwt.RPCMachineScope)
		for _, id := range info.TokenPolicy.TenantIds {
			scope := jwt.RPCTenantScope(id)
			if scope != "" && !slices.Contains(scopes, scope) {
				scopes = append(scopes, scope)
			}
		}
	}
	return strings.Join(scopes, " ")
}

func applyProtocolPolicy(body *hydra.ManagedClient, info *authv1.ClientInfo) {
	p := info.GetTokenPolicy()
	if info.Kind == "machine" {
		audiences := append([]string{}, p.GetAudiences()...)
		body.Audience = &audiences
		body.MachineAccessLifespan = secondsLifespan(p.GetAccessTokenSeconds())
		return
	}
	body.CodeAccessLifespan = secondsLifespan(p.GetAccessTokenSeconds())
	body.RefreshAccessLifespan = body.CodeAccessLifespan
	body.CodeRefreshLifespan = secondsLifespan(p.GetRefreshTokenSeconds())
	body.RefreshRefreshLifespan = body.CodeRefreshLifespan
}

func secondsLifespan(seconds int32) string {
	if seconds == 0 {
		return ""
	}
	return strconv.FormatInt(int64(seconds), 10) + "s"
}
