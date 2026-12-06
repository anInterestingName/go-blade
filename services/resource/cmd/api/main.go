// Package main 是资源与附件管理微服务的启动入口。
package main

import (
	"context"
	"fmt"
	"log"

	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/pkg/oss"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/serviceboot"
	"github.com/go-blade/services/resource/internal/config"
	"github.com/go-blade/services/resource/internal/server"
	"github.com/go-blade/services/resource/internal/svc"
	"google.golang.org/grpc"
)

const serviceName = "resource"

func main() {
	ctx := context.Background()
	var c config.Config
	if err := pkgconfig.LoadService(ctx, serviceName, &c); err != nil {
		log.Fatalf("load resource config failed: %v", err)
	}
	if err := svc.EnsureCryptoReady(c); err != nil {
		log.Fatalf("init resource crypto failed: %v", err)
	}
	err := serviceboot.RunRPCService(ctx, serviceName, c.BaseServiceConfig, func(_ context.Context, checks *health.Checker, _ *lifecycle.Manager) (serviceboot.RPCEndpoint, serviceboot.RPCServiceHooks, error) {
		svcCtx := svc.NewServiceContext(c)
		hooks := serviceboot.RPCServiceHooks{
			DB:           svcCtx.DB,
			DBDriverName: c.DB.DriverName(),
			RedisEnabled: c.Redis.IsEnabled(),
			MQBroker:     svcCtx.MQBroker,
		}
		authInterceptor, err := server.NewResourceContractAuthInterceptor()
		if err != nil {
			return serviceboot.RPCEndpoint{}, hooks, fmt.Errorf("初始化资源契约鉴权拦截器失败: %w", err)
		}
		grpcServer := pkgrpc.NewServer(
			grpc.MaxRecvMsgSize(int(oss.DefaultMaxFileSize)+4096),
			grpc.ChainUnaryInterceptor(authInterceptor),
		)
		resourcev1.RegisterResourceServiceServer(grpcServer, server.NewResourceServer(svcCtx))
		health.RegisterGRPCHealthServer(grpcServer, checks)
		listener, err := serviceboot.ListenRPC(c.RpcServer.ListenOn, "0.0.0.0:9004")
		if err != nil {
			return serviceboot.RPCEndpoint{}, hooks, err
		}
		return serviceboot.RPCEndpoint{Server: grpcServer, Listener: listener}, hooks, nil
	})
	if err != nil {
		log.Fatal(err)
	}
}
