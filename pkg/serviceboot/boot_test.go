package serviceboot

import (
	"context"
	"errors"
	"net/http"
	"reflect"
	"testing"

	"github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/discovery"
	"github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/lifecycle"
)

type recordingRegistry struct {
	registered, removed discovery.Instance
	checker             *health.Checker
	drained             bool
}

func (registry *recordingRegistry) Register(_ context.Context, instance discovery.Instance) error {
	registry.registered = instance
	return nil
}

func (registry *recordingRegistry) Deregister(ctx context.Context, instance discovery.Instance) error {
	registry.removed = instance
	_, err := registry.checker.Check(ctx)
	registry.drained = err != nil
	return nil
}

// TestServeDrainsAndDeregisters 验证任一传退出会先摘流注销，再释放传输层。
func TestServeDrainsAndDeregisters(t *testing.T) {
	t.Setenv(instanceIPEnv, "")
	checks := health.NewChecker()
	manager := NewLifecycle(checks)
	registry := &recordingRegistry{checker: checks}
	instance, err := Instance("test", "[::]:9000", config.NacosConfig{
		Group: "test", ServerConfigs: []config.ServerConfig{{IPAddr: "127.0.0.1"}},
	}, map[string]string{"protocol": "grpc"})
	if err != nil {
		t.Fatal(err)
	}
	if instance.IP != "127.0.0.1" || instance.Port != 9000 {
		t.Fatalf("实例必须在单机网络发布实际端口：%+v", instance)
	}
	if err := Register(t.Context(), manager, registry, instance); err != nil {
		t.Fatal(err)
	}
	stopped := make(chan struct{})
	manager.Register("transport", lifecycle.PhaseServerStop, func(context.Context) error {
		close(stopped)
		return nil
	})
	transportErr := errors.New("transport failed")
	if err := Serve(t.Context(), manager, func() error { return transportErr }, func() error { <-stopped; return nil }); !errors.Is(err, transportErr) {
		t.Fatalf("传输错误未保留：%v", err)
	}
	if !registry.drained || !reflect.DeepEqual(registry.registered, instance) || !reflect.DeepEqual(registry.removed, instance) {
		t.Fatal("应先使探针未就绪，再注销同一实例")
	}
}

// TestNacosInstanceAddress 验证通配监听只从部署网络取得可发布地址。
func TestNacosInstanceAddress(t *testing.T) {
	local := []config.ServerConfig{{IPAddr: "localhost"}}
	remote := []config.ServerConfig{{IPAddr: "nacos.internal"}}
	for _, tc := range []struct {
		name     string
		listener string
		supplied string
		servers  []config.ServerConfig
		wantIP   string
	}{
		{name: "本机通配监听", listener: "0.0.0.0:9002", servers: local, wantIP: "127.0.0.1"},
		{name: "本机 IPv6", listener: "[::]:9002", servers: []config.ServerConfig{{IPAddr: "::1"}}, wantIP: "::1"},
		{name: "平台提供 Pod IP", listener: "[::]:9002", supplied: "10.0.2.9", servers: remote, wantIP: "10.0.2.9"},
		{name: "平台地址优先于本机注册中心", listener: ":9002", supplied: "10.0.2.9", servers: local, wantIP: "10.0.2.9"},
		{name: "绑定具体地址", listener: "[fd12::1]:9002", servers: remote, wantIP: "fd12::1"},
		{name: "绑定地址和实例地址一致", listener: "10.0.2.9:9002", supplied: "10.0.2.9", servers: remote, wantIP: "10.0.2.9"},
		{name: "禁止发布通配地址", listener: ":9002", supplied: "0.0.0.0", servers: remote},
		{name: "远程注册缺少实例地址", listener: "[::]:9002", servers: remote},
		{name: "混合注册地址不推断单机", listener: ":9002", servers: []config.ServerConfig{{IPAddr: "127.0.0.1"}, {IPAddr: "nacos.internal"}}},
		{name: "禁止监听范围之外的地址", listener: "127.0.0.1:9002", supplied: "10.0.2.9", servers: remote},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(instanceIPEnv, tc.supplied)
			instance, err := Instance("system", tc.listener, config.NacosConfig{ServerConfigs: tc.servers}, nil)
			if tc.wantIP == "" {
				if err == nil {
					t.Fatalf("缺少可注册地址，应拒绝注册：%+v", instance)
				}
				return
			}
			if err != nil || instance.IP != tc.wantIP || instance.Port != 9002 {
				t.Fatalf("instance=%+v，err=%v，期望 %s:9002", instance, err, tc.wantIP)
			}
		})
	}
}

// TestConfigureRPC_LocalModeSkipsExternalLoad 验证离线本地模式（无 Nacos 节点）安全跳过外部加载，且不再读取任何 BLADE_RPC_* 环境变量。
func TestConfigureRPC_LocalModeSkipsExternalLoad(t *testing.T) {
	t.Setenv("BLADE_RPC_CA_FILE", "/nonexistent/ca.pem")
	t.Setenv("BLADE_RPC_ISSUER", "http://invalid-issuer")
	if err := ConfigureRPC(t.Context(), config.NacosConfig{}, "gateway", false); err != nil {
		t.Fatalf("本地离线模式不应触发外部 RPC 安全加载或环境变量读取: %v", err)
	}
}

// TestHealthProbeRoutesAndProbeRoutes 验证 HealthProbeRoutes 仅暴露健康探针且 ProbeRoutes 保持完整 3 条路由。
func TestHealthProbeRoutesAndProbeRoutes(t *testing.T) {
	checker := health.NewChecker()

	healthRoutes := HealthProbeRoutes(checker)
	if len(healthRoutes) != 2 {
		t.Fatalf("HealthProbeRoutes 期望 2 条路由，实际=%d", len(healthRoutes))
	}
	wantHealth := []struct {
		method string
		path   string
	}{
		{method: http.MethodGet, path: "/healthz/live"},
		{method: http.MethodGet, path: "/healthz/ready"},
	}
	for i, want := range wantHealth {
		if healthRoutes[i].Method != want.method || healthRoutes[i].Path != want.path || healthRoutes[i].Handler == nil {
			t.Fatalf("HealthProbeRoutes[%d] = %+v，期望 %s %s", i, healthRoutes[i], want.method, want.path)
		}
	}

	probeRoutes := ProbeRoutes(checker)
	if len(probeRoutes) != 3 {
		t.Fatalf("ProbeRoutes 期望 3 条路由，实际=%d", len(probeRoutes))
	}
	wantProbe := append(wantHealth, struct {
		method string
		path   string
	}{method: http.MethodGet, path: "/metrics"})
	for i, want := range wantProbe {
		if probeRoutes[i].Method != want.method || probeRoutes[i].Path != want.path || probeRoutes[i].Handler == nil {
			t.Fatalf("ProbeRoutes[%d] = %+v，期望 %s %s", i, probeRoutes[i], want.method, want.path)
		}
	}
}
