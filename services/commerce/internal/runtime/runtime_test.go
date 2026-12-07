// Package runtime 验证真实探针、依赖故障及生命周期取消。
package runtime

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/discovery"
	"github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/services/commerce/internal/config"
	"github.com/go-blade/services/commerce/internal/servicefulfillment"
	"github.com/go-blade/services/commerce/internal/svc"
	"google.golang.org/grpc/health/grpc_health_v1"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

type recordingRegistry struct {
	registered   chan discovery.Instance
	deregistered chan discovery.Instance
}

// Register 记录待发现的 RPC 实例。
func (r recordingRegistry) Register(_ context.Context, instance discovery.Instance) error {
	r.registered <- instance
	return nil
}

// Deregister 记录停机时注销的实例。
func (r recordingRegistry) Deregister(_ context.Context, instance discovery.Instance) error {
	r.deregistered <- instance
	return nil
}

// TestRuntimeReadinessAndGracefulCancellation 验证对应边界的成功、拒绝或恢复行为。
func TestRuntimeReadinessAndGracefulCancellation(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := lis.Addr().(*net.TCPAddr).Port
	lis.Close()
	c := config.Config{BaseServiceConfig: pkgconfig.BaseServiceConfig{Nacos: pkgconfig.NacosConfig{Group: "commerce-test"}}}
	c.Host = "127.0.0.1"
	c.Port = port
	c.RpcServer.ListenOn = "127.0.0.1:0"
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	pool, _ := db.DB()
	defer pool.Close()
	h := health.NewChecker()
	h.Register("postgres", pool.PingContext)
	s := &svc.ServiceContext{Config: c, DB: db, Health: h}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	registry := recordingRegistry{registered: make(chan discovery.Instance, 1), deregistered: make(chan discovery.Instance, 1)}
	go func() { done <- serve(ctx, s, registry) }()
	var registered discovery.Instance
	select {
	case registered = <-registry.registered:
		if registered.ServiceName != discovery.ServiceName(ServiceName) || registered.Group != "commerce-test" || registered.IP != "127.0.0.1" || registered.Port == 0 || registered.Port == uint64(port) || registered.Metadata["security"] != "" || registered.Metadata["protocol"] != "grpc" {
			t.Fatalf("unexpected Nacos instance: %#v", registered)
		}
	case err := <-done:
		t.Fatalf("exited before registration: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("Nacos registration timeout")
	}
	conn, err := rpc.DialUpstream(rpc.ClientConfig{Target: net.JoinHostPort(registered.IP, strconv.Itoa(int(registered.Port)))})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	call, callCancel := context.WithTimeout(ctx, time.Second)
	defer callCancel()
	state, err := grpc_health_v1.NewHealthClient(conn).Check(call, &grpc_health_v1.HealthCheckRequest{})
	if err != nil || state.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("plain RPC health check failed: %v, %v", state, err)
	}
	url := "http://127.0.0.1:" + strconv.Itoa(port)
	client := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(5 * time.Second)
	for {
		resp, err := client.Get(url + "/healthz/ready")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode != 200 {
				t.Fatal(resp.StatusCode)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	pool.Close()
	resp, err := client.Get(url + "/healthz/ready")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 503 {
		t.Fatal(resp.StatusCode)
	}
	resp, err = client.Get(url + "/healthz/live")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatal(resp.StatusCode)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("graceful stop timed out")
	}
	select {
	case instance := <-registry.deregistered:
		if instance.ServiceName != registered.ServiceName || instance.Group != registered.Group || instance.IP != registered.IP || instance.Port != registered.Port {
			t.Fatalf("deregistered a different instance: %#v", instance)
		}
	default:
		t.Fatal("instance not deregistered on shutdown")
	}
}

// TestNacosDoesNotRegisterUnreadyCommerce 验证缺少依赖时不会发布不可用的商城实例。
func TestNacosDoesNotRegisterUnreadyCommerce(t *testing.T) {
	checker := health.NewChecker()
	checker.Register("inventory-keys", func(context.Context) error { return errors.New("sensitive detail") })
	if _, err := registration(context.Background(), &svc.ServiceContext{Health: checker}, "127.0.0.1:9006"); err == nil || err.Error() != "commerce not ready for Nacos registration: inventory-keys" {
		t.Fatalf("unexpected startup error: %v", err)
	}
}

// TestServeDoesNotStartWorkerWhenRegistrationFails 验证就绪校验或注册失败时不会提前启动履约 Worker，也不会阻塞停机退出。
func TestServeDoesNotStartWorkerWhenRegistrationFails(t *testing.T) {
	logCap := logger.CaptureForTest(t)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := lis.Addr().(*net.TCPAddr).Port
	lis.Close()

	c := config.Config{OperatingTenantID: "000000", BaseServiceConfig: pkgconfig.BaseServiceConfig{Nacos: pkgconfig.NacosConfig{Group: "commerce-test"}}}
	c.Host = "127.0.0.1"
	c.Port = port
	c.RpcServer.ListenOn = "127.0.0.1:0"

	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{Logger: database.NewGormLogger(0, gormlogger.Error)})
	if err != nil {
		t.Fatal(err)
	}
	pool, _ := db.DB()
	defer pool.Close()

	unhealthy := health.NewChecker()
	unhealthy.Register("commerce-schema", func(ctx context.Context) error {
		select {
		case <-time.After(1100 * time.Millisecond):
			return errors.New("commerce schema unavailable")
		case <-ctx.Done():
			return ctx.Err()
		}
	})

	s := &svc.ServiceContext{
		Config:    c,
		DB:        db,
		Health:    unhealthy,
		Providers: servicefulfillment.Providers{"vpn": {}},
	}
	registry := recordingRegistry{
		registered:   make(chan discovery.Instance, 1),
		deregistered: make(chan discovery.Instance, 1),
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- serve(ctx, s, registry) }()

	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "commerce not ready for Nacos registration: commerce-schema") {
			t.Fatalf("unexpected serve error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("serve hung or timed out when registration failed")
	}

	select {
	case inst := <-registry.registered:
		t.Fatalf("unexpected Nacos registration on unhealthy service: %#v", inst)
	default:
	}
	for _, entry := range logCap.Entries() {
		if entry[logger.FieldEvent] == "db.error" ||
			entry[logger.FieldEvent] == "commerce.fulfillment.task_failed" ||
			entry[logger.FieldMessage] == "商城持久履约任务处理失败" {
			t.Fatalf("worker ran before readiness registration succeeded: %s", logCap.Raw())
		}
	}
}
