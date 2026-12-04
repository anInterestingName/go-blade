//go:build integration

package serviceboot

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/pkg/rpc"
	"google.golang.org/grpc/codes"
	grpchealth "google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

// TestIntegrationNacosInstanceReplacement 验证同一个 RPC 客户端按真实 Nacos 通知切换到新实例。
func TestIntegrationNacosInstanceReplacement(t *testing.T) {
	address := os.Getenv("BLADE_TEST_NACOS_ADDR")
	if address == "" {
		t.Skip("需要提供开发或测试环境的 BLADE_TEST_NACOS_ADDR")
	}
	host, portText, err := net.SplitHostPort(address)
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.ParseUint(portText, 10, 16)
	if err != nil {
		t.Fatal(err)
	}
	namespace := os.Getenv("BLADE_TEST_NACOS_NAMESPACE")
	if namespace == "" {
		namespace = "public"
	}
	cache := t.TempDir()
	nc := config.NacosConfig{
		ServerConfigs: []config.ServerConfig{{IPAddr: host, Port: port}},
		ClientConfig: config.ClientConfig{
			NamespaceID: namespace, Username: os.Getenv(config.EnvNacosUsername), Password: os.Getenv(config.EnvNacosPassword),
			LogDir: filepath.Join(os.TempDir(), "nacos", "log"), CacheDir: cache,
		},
		Group: fmt.Sprintf("BLADE_TEST_DISCOVERY_%d", time.Now().UnixNano()),
	}
	registry, err := OpenDiscovery(nc)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(registry.Client().CloseClient)
	t.Setenv(instanceIPEnv, "")

	const service = "system"
	const probe = "instance"
	register := func(serving healthpb.HealthCheckResponse_ServingStatus) *lifecycle.Manager {
		t.Helper()
		listener := serveInstanceHealth(t, probe, serving)
		manager := NewLifecycle(health.NewChecker())
		if err := RegisterAddress(t.Context(), manager, registry, service, listener.Addr().String(), nc, nil); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := manager.Shutdown(context.Background()); err != nil {
				t.Error(err)
			}
		})
		return manager
	}
	first := register(healthpb.HealthCheckResponse_SERVING)

	dialConfig := (rpc.ClientConfig{Timeout: 500, DisableBreaker: true}).ForService(service)
	conn, err := rpc.DialUpstream(dialConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	client := healthpb.NewHealthClient(conn)
	awaitInstanceHealth(t, client, probe, codes.OK, healthpb.HealthCheckResponse_SERVING)
	t.Log("首次通过服务名访问已注册实例")
	otherConn, err := rpc.DialUpstream(dialConfig)
	if err != nil {
		t.Fatal(err)
	}
	other := healthpb.NewHealthClient(otherConn)
	awaitInstanceHealth(t, other, probe, codes.OK, healthpb.HealthCheckResponse_SERVING)
	if err := otherConn.Close(); err != nil {
		t.Fatal(err)
	}

	if container := os.Getenv("BLADE_TEST_NACOS_RESTART_CONTAINER"); container != "" {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		if out, err := exec.CommandContext(ctx, "docker", "restart", "--", container).CombinedOutput(); err != nil {
			t.Fatalf("重启指定的 Nacos 测试容器失败: %v\n%s", err, out)
		}
		for !registry.Client().ServerHealthy() {
			select {
			case <-ctx.Done():
				t.Fatal("Nacos Naming SDK 重连超时")
			case <-time.After(100 * time.Millisecond):
			}
		}
		t.Log("Nacos 重新启动，继续验证已有客户端接收实例变化")
	}

	if err := first.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	awaitInstanceHealth(t, client, probe, codes.Unavailable, healthpb.HealthCheckResponse_UNKNOWN)
	t.Log("注销后原监听仍可接受连接，服务名已无可用实例")

	register(healthpb.HealthCheckResponse_NOT_SERVING)
	awaitInstanceHealth(t, client, probe, codes.OK, healthpb.HealthCheckResponse_NOT_SERVING)
	t.Log("同一个 RPC 客户端收到 Nacos 通知并调用了新端口")
}

func serveInstanceHealth(t *testing.T, probe string, serving healthpb.HealthCheckResponse_ServingStatus) net.Listener {
	t.Helper()
	listener, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		t.Fatal(err)
	}
	server := rpc.NewServer()
	healthServer := grpchealth.NewServer()
	healthServer.SetServingStatus(probe, serving)
	healthpb.RegisterHealthServer(server, healthServer)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	return listener
}

func awaitInstanceHealth(t *testing.T, client healthpb.HealthClient, probe string, code codes.Code, serving healthpb.HealthCheckResponse_ServingStatus) {
	t.Helper()
	var response *healthpb.HealthCheckResponse
	var err error
	for until := time.Now().Add(12 * time.Second); time.Now().Before(until); {
		response, err = client.Check(t.Context(), &healthpb.HealthCheckRequest{Service: probe})
		if status.Code(err) == code && (code != codes.OK || response.GetStatus() == serving) {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("等待服务状态 %v/%v，实际为 %v/%v", code, serving, err, response.GetStatus())
}
