// Package main 验证 VPN 统一启动、探针、服务发现和可信 RPC 调用。
package main

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"flag"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/serviceboot"
	"github.com/go-blade/pkg/tenant"
	vpnconfig "github.com/go-blade/services/vpn/internal/config"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"
	"github.com/zeromicro/go-zero/core/conf"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type systemAccess struct {
	systemv1.UnimplementedSystemServiceServer
}

func (s systemAccess) ResolveBusinessAccess(ctx context.Context, req *systemv1.ResolveBusinessAccessRequest) (*systemv1.ResolveBusinessAccessResponse, error) {
	if actor := jwt.FromClaims(ctx); req.GetPermission() == v1.PermissionPanelView && actor != nil &&
		actor.UserID == 7 && actor.TenantID == tenant.DefaultTenantID {
		return &systemv1.ResolveBusinessAccessResponse{Allowed: true, AllData: true, UserId: actor.UserID}, nil
	}
	return nil, status.Error(codes.PermissionDenied, "fixture denied")
}

// TestVPNProcess 通过子进程运行真实入口及其配置参数解析。
func TestVPNProcess(t *testing.T) {
	if os.Getenv("BLADE_VPN_TEST_PROCESS") != "1" {
		return
	}
	os.Args = append(os.Args[:1], flag.Args()...)
	flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
	main()
}

// TestVPNBootstrap 验证本地、关闭和可选的隔离 Nacos 启动模式。
func TestVPNBootstrap(t *testing.T) {
	t.Run("disabled", func(t *testing.T) {
		cfg := jsonFile(t, t.TempDir(), "disabled.yaml", map[string]any{"Name": "vpn-api", "Port": 8894})
		cmd := vpnProcess(t, "-f", cfg, "-config-mode", "local")
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("disabled service: %v\n%s", err, output)
		}
	})
	t.Run("local", func(t *testing.T) { verifyVPN(t, "") })
	t.Run("nacos", func(t *testing.T) {
		address := os.Getenv("BLADE_TEST_VPN_NACOS_ADDR")
		if address == "" {
			t.Skip("BLADE_TEST_VPN_NACOS_ADDR requires an isolated Nacos instance")
		}
		verifyVPN(t, address)
	})
}

func verifyVPN(t *testing.T, nacosAddress string) {
	dir := t.TempDir()
	systemListener := listen(t)
	systemRPC := rpc.NewServer()
	systemv1.RegisterSystemServiceServer(systemRPC, systemAccess{})
	health.RegisterGRPCHealthServer(systemRPC, health.NewChecker())
	go func() { _ = systemRPC.Serve(systemListener) }()
	t.Cleanup(systemRPC.Stop)

	var panelMode atomic.Int32
	panel := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/admin/token":
			fmt.Fprint(w, `{"access_token":"eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJmaXh0dXJlIiwiYWNjZXNzIjoiYWRtaW4ifQ.signature","token_type":"bearer"}`)
		case r.Method == http.MethodGet && r.URL.Path == "/api/system" && r.Header.Get("Authorization") != "":
			switch panelMode.Load() {
			case 1:
				<-r.Context().Done()
			case 2:
				w.WriteHeader(http.StatusUnauthorized)
				fmt.Fprint(w, "sensitive fixture diagnostic")
			default:
				fmt.Fprint(w, `{"version":"0.8.4","secret":"unprojected"}`)
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(panel.Close)
	panelCA := pemFile(t, dir, "panel-ca.pem", "CERTIFICATE", panel.Certificate().Raw)
	secret := jsonFile(t, dir, "panel.json", map[string]string{"username": "fixture", "password": "fixture"})

	restAddr, rpcAddr := availableAddress(t), availableAddress(t)
	_, port, _ := net.SplitHostPort(restAddr)
	restPort, _ := strconv.Atoi(port)
	systemTarget, vpnTarget := systemListener.Addr().String(), rpcAddr
	var nc pkgconfig.NacosConfig
	if nacosAddress != "" {
		host, port, err := net.SplitHostPort(nacosAddress)
		if err != nil {
			t.Fatal(err)
		}
		nacosPort, _ := strconv.ParseUint(port, 10, 64)
		namespace := os.Getenv("BLADE_TEST_NACOS_NAMESPACE")
		if namespace == "" {
			namespace = "public"
		}
		nc = pkgconfig.NacosConfig{
			ServerConfigs: []pkgconfig.ServerConfig{{IPAddr: host, Port: nacosPort}},
			ClientConfig: pkgconfig.ClientConfig{
				NamespaceID: namespace, LogDir: filepath.Join(os.TempDir(), "nacos", "log"), CacheDir: dir,
				Username: os.Getenv(pkgconfig.EnvNacosUsername), Password: os.Getenv(pkgconfig.EnvNacosPassword),
			},
			DataID: "vpn-api.yaml", Group: fmt.Sprintf("VPN_TEST_%d", time.Now().UnixNano()),
			SharedConfigs: []string{},
		}
		registry, err := serviceboot.OpenDiscovery(nc)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(registry.Client().CloseClient)
		instance, err := serviceboot.Instance("system", systemTarget, nc, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := registry.Register(t.Context(), instance); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = registry.Deregister(context.Background(), instance) })
		systemTarget, vpnTarget = "nacos:///service-system", "nacos:///service-vpn"
	}
	upstreams := map[string]any{"System": map[string]any{"Target": systemTarget, "Timeout": 1200}}
	config := map[string]any{
		"Name": "vpn-api", "Host": "127.0.0.1", "Port": restPort, "Enabled": true,
		"RpcServer": map[string]string{"ListenOn": rpcAddr},
		"Upstreams": upstreams,
		"Redis":     map[string]any{"Enabled": false},
		"Panel":     map[string]string{"Origin": panel.URL, "CAFile": panelCA, "CredentialsFile": secret},
	}
	var args []string
	if nacosAddress == "" {
		file := jsonFile(t, dir, "local.yaml", config)
		var decoded vpnconfig.Config
		if err := conf.Load(file, &decoded); err != nil {
			t.Fatalf("local fixture config: %v", err)
		}
		args = []string{"-config-mode", "local", "-f", file}
	} else {
		client, err := pkgconfig.CreateNacosClient(nc)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(client.CloseClient)
		data, _ := json.Marshal(config)
		param := vo.ConfigParam{DataId: nc.DataID, Group: nc.Group, Content: string(data), Type: "yaml"}
		if ok, err := client.PublishConfig(param); !ok || err != nil {
			t.Fatalf("publish fixture: %v", err)
		}
		t.Cleanup(func() { _, _ = client.DeleteConfig(param) })
		bootstrap := nc
		bootstrap.ClientConfig.Username = ""
		bootstrap.ClientConfig.Password = ""
		args = []string{"-f", jsonFile(t, dir, "nacos.yaml", map[string]any{"Name": "vpn-api", "Nacos": bootstrap})}
	}

	logPath := filepath.Join(dir, "vpn-process.log")
	logFile, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	cmd := vpnProcess(t, args...)
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if err := cmd.Start(); err != nil {
		logFile.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		_ = logFile.Close()
		if t.Failed() {
			output, _ := os.ReadFile(logPath)
			t.Logf("isolated VPN process: %s", output)
		}
	})

	web := &http.Client{Timeout: 500 * time.Millisecond}
	for until := time.Now().Add(20 * time.Second); ; {
		resp, err := web.Get("http://" + restAddr + "/healthz/ready")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(until) {
			t.Fatal("VPN readiness did not become healthy")
		}
		time.Sleep(100 * time.Millisecond)
	}
	client := vpnClient(t, vpnTarget)
	ctx := jwt.WithClaims(tenant.WithTenant(t.Context(), tenant.DefaultTenantID), &jwt.BladeClaims{UserID: 7, TenantID: tenant.DefaultTenantID})
	got, err := client.GetPanelStatus(ctx, &v1.GetPanelStatusRequest{})
	if err != nil || got.GetStatus() != v1.GetPanelStatusResponse_PANEL_STATUS_CONNECTED || got.GetVersion() != "0.8.4" {
		t.Fatalf("sample response = %v, error = %v", got, err)
	}
	if _, err := time.Parse(time.RFC3339Nano, got.GetSampledAt()); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		ctx  context.Context
		want codes.Code
	}{
		{"missing identity", t.Context(), codes.Unauthenticated},
		{"ordinary tenant", jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{UserID: 7, TenantID: "100001"}), codes.PermissionDenied},
		{"no platform permission", jwt.WithClaims(tenant.WithTenant(t.Context(), tenant.DefaultTenantID), &jwt.BladeClaims{UserID: 8, TenantID: tenant.DefaultTenantID}), codes.PermissionDenied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := client.GetPanelStatus(tc.ctx, &v1.GetPanelStatusRequest{})
			if status.Code(err) != tc.want {
				t.Fatalf("want %v, got %v", tc.want, err)
			}
		})
	}
	for _, want := range []v1.GetPanelStatusResponse_PanelStatus{
		v1.GetPanelStatusResponse_PANEL_STATUS_UNREACHABLE,
		v1.GetPanelStatusResponse_PANEL_STATUS_AUTH_FAILED,
	} {
		panelMode.Add(1)
		got, err := client.GetPanelStatus(ctx, &v1.GetPanelStatusRequest{})
		if err != nil || got.GetStatus() != want || got.GetVersion() != "" || got.GetSampledAt() == "" {
			t.Fatalf("want %s, sample = %v, error = %v", want, got, err)
		}
		resp, err := web.Get("http://" + restAddr + "/healthz/ready")
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("panel failure changed VPN readiness: %d", resp.StatusCode)
		}
	}
}

func vpnClient(t *testing.T, target string) v1.VPNServiceClient {
	t.Helper()
	conn, err := rpc.DialUpstream(rpc.ClientConfig{Target: target, Timeout: 5000})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return v1.NewVPNServiceClient(conn)
}

func vpnProcess(t *testing.T, args ...string) *exec.Cmd {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), os.Args[0], append([]string{"-test.run=^TestVPNProcess$", "--"}, args...)...)
	cmd.Env = append(os.Environ(), "BLADE_VPN_TEST_PROCESS=1")
	return cmd
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	return listener
}

func availableAddress(t *testing.T) string {
	listener := listen(t)
	address := listener.Addr().String()
	_ = listener.Close()
	return address
}

func jsonFile(t *testing.T, dir, name string, value any) string {
	t.Helper()
	blob, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, blob, 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func pemFile(t *testing.T, dir, name, label string, der []byte) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: label, Bytes: der}), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}
