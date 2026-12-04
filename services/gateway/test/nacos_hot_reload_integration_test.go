//go:build integration

package test

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"testing"
	"time"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/serviceboot"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/go-blade/services/gateway/internal/handler"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/rest"
)

// TestIntegrationNacosGatewayHotReload 验证两个真实 DataID 的推送及通过逻辑名调用 System。
func TestIntegrationNacosGatewayHotReload(t *testing.T) {
	addr := os.Getenv("BLADE_TEST_NACOS_ADDR")
	if addr == "" {
		t.Skip("需要隔离 Nacos 的 BLADE_TEST_NACOS_ADDR")
	}
	host, rawPort, err := net.SplitHostPort(addr)
	require.NoError(t, err)
	port, err := strconv.ParseUint(rawPort, 10, 16)
	require.NoError(t, err)
	t.Setenv("NACOS_INSTANCE_IP", "")
	namespace := os.Getenv("BLADE_TEST_NACOS_NAMESPACE")
	if namespace == "" {
		namespace = pkgconfig.DefaultNamespace
	}
	nc := pkgconfig.NacosConfig{
		ServerConfigs: []pkgconfig.ServerConfig{{IPAddr: host, Port: port}},
		ClientConfig: pkgconfig.ClientConfig{
			NamespaceID: namespace, Username: os.Getenv(pkgconfig.EnvNacosUsername), Password: os.Getenv(pkgconfig.EnvNacosPassword),
			CacheDir: t.TempDir(),
		},
		Group:  fmt.Sprintf("BLADE_TEST_GATEWAY_%d", time.Now().UnixNano()),
		DataID: pkgconfig.ServiceDataID("gateway"), SharedConfigs: []string{pkgconfig.SharedServiceDataID},
	}
	store, err := pkgconfig.CreateNacosClient(nc)
	require.NoError(t, err)
	t.Cleanup(store.CloseClient)
	publish := func(id, content string) {
		t.Helper()
		param := vo.ConfigParam{DataId: id, Group: nc.Group, Content: content, Type: "yaml"}
		ok, err := store.PublishConfig(param)
		require.NoError(t, err)
		require.True(t, ok)
		t.Cleanup(func() { _, _ = store.DeleteConfig(param) })
		require.Eventually(t, func() bool {
			value, err := store.GetConfig(vo.ConfigParam{DataId: id, Group: nc.Group})
			return err == nil && value == content
		}, 8*time.Second, 100*time.Millisecond)
	}
	const shared = `Auth:
  AccessSecret: local-test-secret-for-gateway-only
Redis:
  Enabled: false
MQ:
  Enabled: false
RateLimit:
  Rate: %d
  Window: 30s
`
	const specific = `Name: gateway-api
Host: 127.0.0.1
Port: 8080
Auth:
  Whitelist: %s
`
	publish(pkgconfig.SharedServiceDataID, fmt.Sprintf(shared, 0))
	publish(nc.DataID, fmt.Sprintf(specific, "[]"))
	loader := pkgconfig.NewLoader(pkgconfig.WithClient(store))
	var cfg config.Config
	require.NoError(t, loader.LoadFromNacos(t.Context(), nc, &cfg))
	cfg.ConfigureNacosUpstreams()
	require.Empty(t, cfg.Upstreams.AI.Target)
	require.Empty(t, cfg.Upstreams.VPN.Target)

	registry, err := serviceboot.OpenDiscovery(nc)
	require.NoError(t, err)
	t.Cleanup(registry.Client().CloseClient)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	rpcServer := rpc.NewServer()
	systemv1.RegisterSystemServiceServer(rpcServer, &mockSystemServer{})
	health.RegisterGRPCHealthServer(rpcServer, health.NewChecker())
	go func() { _ = rpcServer.Serve(lis) }()
	t.Cleanup(rpcServer.Stop)
	instance, err := serviceboot.Instance("system", lis.Addr().String(), nc, nil)
	require.NoError(t, err)
	require.NoError(t, registry.Register(t.Context(), instance))
	t.Cleanup(func() { _ = registry.Deregister(context.WithoutCancel(t.Context()), instance) })

	gateway := svc.NewServiceContext(cfg)
	t.Cleanup(gateway.Close)
	require.NoError(t, gateway.StartConfigHotReload(t.Context()))
	server := rest.MustNewServer(cfg.RestConf)
	t.Cleanup(server.Stop)
	handler.RegisterHandlers(server, gateway)
	call := func(ip string) *httptest.ResponseRecorder {
		result := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/blade-system/tenant/info?tenant_id=000000", nil)
		req.RemoteAddr = net.JoinHostPort(ip, "12345")
		server.ServeHTTP(result, req)
		return result
	}
	require.Equal(t, http.StatusUnauthorized, call("10.20.0.1").Code)
	publish(nc.DataID, fmt.Sprintf(specific, "[/blade-system/tenant/info]"))
	require.Eventually(t, func() bool { return call("10.20.0.1").Code == http.StatusOK }, 12*time.Second, 100*time.Millisecond)

	publish(pkgconfig.SharedServiceDataID, fmt.Sprintf(shared, 2))
	ip := 2
	require.Eventually(t, func() bool {
		source := fmt.Sprintf("10.20.0.%d", ip)
		ip++
		return call(source).Code == http.StatusOK && call(source).Code == http.StatusOK && call(source).Code == http.StatusTooManyRequests
	}, 12*time.Second, 100*time.Millisecond)
}
