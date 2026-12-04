//go:build integration

// Package testkit 装配跨服务验收使用的内嵌 HTTP 网关。
package testkit

import (
	"context"
	"net/http"
	"testing"

	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/go-blade/services/gateway/internal/handler"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/zeromicro/go-zero/rest"
)

// CommerceVPNGateway 装配商城及 VPN 的真实 HTTP 路由、JWT 鉴权和 RPC 客户端。
func CommerceVPNGateway(t testing.TB, tenant, system, commerce, vpn string) (http.Handler, func(context.Context, jwt.TokenPayload) (string, error)) {
	t.Helper()
	disabled := false
	cfg := config.Config{CommerceTenantID: tenant, Auth: config.AuthConfig{AccessSecret: "renewal-fixture-key-for-isolated-tests"}}
	cfg.Redis.Enabled, cfg.MQ.Enabled = &disabled, &disabled
	cfg.Upstreams.System = rpc.ClientConfig{Target: system, DisableBreaker: true}
	cfg.Upstreams.Commerce = rpc.ClientConfig{Target: commerce, DisableBreaker: true}
	cfg.Upstreams.VPN = rpc.ClientConfig{Target: vpn, DisableBreaker: true}
	gateway := svc.NewServiceContext(cfg)
	t.Cleanup(gateway.Close)
	httpServer := rest.MustNewServer(rest.RestConf{Host: "127.0.0.1", Port: 0})
	handler.RegisterHandlers(httpServer, gateway)
	t.Cleanup(httpServer.Stop)
	return httpServer, func(ctx context.Context, payload jwt.TokenPayload) (string, error) {
		token, err := gateway.JWTHandler.GenerateTokenCtx(ctx, payload)
		if err != nil {
			return "", err
		}
		return token.AccessToken, nil
	}
}
