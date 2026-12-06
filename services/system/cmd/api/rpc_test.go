// Package main 验证 System 的内网 RPC 监听。
package main

import (
	"context"
	"net"
	"strconv"
	"testing"
	"time"

	mailv1 "github.com/go-blade/api/proto/mail/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/health"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/services/system/internal/config"
	"github.com/go-blade/services/system/internal/server"
	"github.com/go-blade/services/system/internal/svc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// TestPrimaryRPCRemainsCompatible 验证现有服务名、普通 RPC 健康探针及服务端契约鉴权拦截器挂载。
func TestPrimaryRPCRemainsCompatible(t *testing.T) {
	t.Setenv("NACOS_INSTANCE_IP", "")
	var cfg config.Config
	cfg.RpcServer.ListenOn = "0.0.0.0:0"
	endpoint, err := openSystemRPC(cfg, systemv1.UnimplementedSystemServiceServer{}, health.NewChecker())
	if err != nil {
		t.Fatal(err)
	}
	defer endpoint.listener.Close()
	defer endpoint.server.Stop()
	instance, err := endpoint.instance(pkgconfig.NacosConfig{
		Group: "test-group", ServerConfigs: []pkgconfig.ServerConfig{{IPAddr: "127.0.0.1"}},
	})
	if err != nil || instance.ServiceName != "service-system" || instance.Group != "test-group" || instance.IP != "127.0.0.1" || instance.Port == 0 {
		t.Fatalf("unexpected Nacos instance: %#v, %v", instance, err)
	}
	go endpoint.server.Serve(endpoint.listener)
	address := net.JoinHostPort(instance.IP, strconv.FormatUint(instance.Port, 10))
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	response, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
	if err != nil || response.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("registered address health check failed: %v, %v", response, err)
	}

	// 验证 openSystemRPC 已对 SystemService 启用服务端契约拦截器（缺用户身份被拒绝而非透传）
	sysClient := systemv1.NewSystemServiceClient(conn)
	noUserCtx := metadata.NewOutgoingContext(ctx, metadata.Pairs(pkgrpc.MetadataTenantID, "000000"))
	_, err = sysClient.ListUsers(noUserCtx, &systemv1.ListUsersRequest{})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated from contract auth interceptor on SystemService.ListUsers, got %v", err)
	}
}

// TestOpenSystemRPCMountsMailService 验证 openSystemRPC 自动挂载 MailService 并启用契约鉴权拦截。
func TestOpenSystemRPCMountsMailService(t *testing.T) {
	var cfg config.Config
	cfg.RpcServer.ListenOn = "127.0.0.1:0"
	endpoint, err := openSystemRPC(cfg, server.NewSystemServer(&svc.ServiceContext{}), health.NewChecker())
	if err != nil {
		t.Fatal(err)
	}
	defer endpoint.listener.Close()
	defer endpoint.server.Stop()

	go endpoint.server.Serve(endpoint.listener)
	conn, err := grpc.NewClient(endpoint.listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	mailClient := mailv1.NewMailServiceClient(conn)
	noUserCtx := metadata.NewOutgoingContext(ctx, metadata.Pairs(pkgrpc.MetadataTenantID, "000000"))

	if _, err := mailClient.GetMailOverview(noUserCtx, &mailv1.GetMailOverviewRequest{}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated on MailService.GetMailOverview without user identity, got %v", err)
	}
	if _, err := mailClient.SendMail(noUserCtx, &mailv1.SendMailRequest{TenantId: "000000", SceneCode: "auth.login_code", To: "u@example.com"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied on MailService.SendMail without machine auth, got %v", err)
	}
}
