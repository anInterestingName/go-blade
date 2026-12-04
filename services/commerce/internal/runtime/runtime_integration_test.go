//go:build integration

// Package runtime 验证真实 PostgreSQL、普通 RPC System 依赖及 Linux SIGTERM 退出。
package runtime

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	stdruntime "runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/migration/testkit"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/services/commerce/internal/config"
	"github.com/go-blade/services/commerce/internal/svc"
	"gorm.io/driver/postgres"
)

type systemServer struct {
	systemv1.UnimplementedSystemServiceServer
}

// GetUser 实现隔离测试所需的契约响应。
func (*systemServer) GetUser(_ context.Context, req *systemv1.GetUserRequest) (*systemv1.GetUserResponse, error) {
	return &systemv1.GetUserResponse{User: &systemv1.UserInfo{Id: req.UserId, TenantId: "shop", DeptId: 81, Status: 1}}, nil
}

func freePort(t *testing.T) int {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := lis.Addr().(*net.TCPAddr).Port
	lis.Close()
	return port
}

func minimalConfig(t *testing.T) config.Config {
	t.Helper()
	root := os.Getenv("COMMERCE_TEST_REPO")
	if root == "" {
		root = filepath.Join("..", "..", "..", "..")
	}
	db := testkit.PostgreSQLDatabase(t, filepath.Join(root, "deploy", "sql", "postgresql", "migrations"))
	sys := rpc.NewServer()
	systemv1.RegisterSystemServiceServer(sys, &systemServer{})
	health.RegisterGRPCHealthServer(sys, health.NewChecker())
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go sys.Serve(lis)
	t.Cleanup(sys.Stop)
	c := config.Config{OperatingTenantID: "shop"}
	c.CardActiveKeyVersion = "test-v1"
	c.CardKeys = map[string]string{"test-v1": "a2tra2tra2tra2tra2tra2tra2tra2tra2tra2tra2s="}
	c.CardHashKey = "aGhoaGhoaGhoaGhoaGhoaGhoaGhoaGhoaGhoaGhoaGg="
	c.Host = "127.0.0.1"
	c.Port = freePort(t)
	c.RpcServer.ListenOn = net.JoinHostPort("127.0.0.1", strconv.Itoa(freePort(t)))
	c.DB.DSN = db.Dialector.(*postgres.Dialector).DSN
	c.DB.LogLevel = "silent"
	c.System.Target = lis.Addr().String()
	return c
}

func waitReady(t *testing.T, port int) {
	t.Helper()
	client := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(10 * time.Second)
	for {
		resp, err := client.Get("http://127.0.0.1:" + strconv.Itoa(port) + "/healthz/ready")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == 200 {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("runtime did not become ready", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestPostgreSQLMinimalRuntimeAndDependencyLoss 验证对应边界的成功、拒绝或恢复行为。
func TestPostgreSQLMinimalRuntimeAndDependencyLoss(t *testing.T) {
	c := minimalConfig(t)
	s, err := svc.NewServiceContext(context.Background(), c)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(context.Background())
	if s.Broker != nil || s.Relay != nil {
		t.Fatal("minimal mode initialized MQ")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- serve(ctx, s, nil) }()
	waitReady(t, c.Port)
	pool, _ := s.DB.DB()
	pool.Close()
	resp, err := http.Get("http://127.0.0.1:" + strconv.Itoa(c.Port) + "/healthz/ready")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 503 {
		t.Fatal(resp.StatusCode)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown timed out")
	}
}

// TestPostgreSQLMinimalRuntimeAndSignal 验证对应边界的成功、拒绝或恢复行为。
func TestPostgreSQLMinimalRuntimeAndSignal(t *testing.T) {
	if stdruntime.GOOS == "windows" {
		t.Skip("SIGTERM is exercised by the Linux test binary in an isolated container")
	}
	c := minimalConfig(t)
	data, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(file, data, 0600); err != nil {
		t.Fatal(err)
	}
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(executable, "-test.run=^TestCommerceSignalHelper$")
	cmd.Env = append(os.Environ(), "COMMERCE_SIGNAL_CONFIG="+file)
	var output strings.Builder
	cmd.Stdout = &output
	cmd.Stderr = &output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	waitReady(t, c.Port)
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal("SIGTERM did not exit gracefully", err, output.String())
		}
	case <-time.After(10 * time.Second):
		t.Fatal("SIGTERM stop timed out")
	}
	t.Log("SIGTERM: ready service drained and exited normally")
}

// TestCommerceSignalHelper 验证对应边界的成功、拒绝或恢复行为。
func TestCommerceSignalHelper(t *testing.T) {
	file := os.Getenv("COMMERCE_SIGNAL_CONFIG")
	if file == "" {
		return
	}
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	var c config.Config
	if err := json.Unmarshal(data, &c); err != nil {
		t.Fatal(err)
	}
	if err := Run(context.Background(), c); err != nil {
		t.Fatal(err)
	}
}
