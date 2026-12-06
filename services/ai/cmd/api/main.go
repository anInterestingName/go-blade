// Package main 是 AI 提示词管理与渲染微服务的启动入口。
package main

import (
	"context"
	"fmt"
	"log"

	aiv1 "github.com/go-blade/api/proto/ai/v1"
	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/lifecycle"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/serviceboot"
	"github.com/go-blade/services/ai/internal/config"
	"github.com/go-blade/services/ai/internal/server"
	"github.com/go-blade/services/ai/internal/svc"
	"google.golang.org/grpc"
)

const serviceName = "ai"

func main() {
	ctx := context.Background()
	var c config.Config
	if err := pkgconfig.LoadService(ctx, serviceName, &c); err != nil {
		log.Fatalf("load ai config failed: %v", err)
	}
	err := serviceboot.RunRPCService(ctx, serviceName, c.BaseServiceConfig, func(_ context.Context, checks *health.Checker, _ *lifecycle.Manager) (serviceboot.RPCEndpoint, serviceboot.RPCServiceHooks, error) {
		svcCtx := svc.NewServiceContext(c)
		hooks := serviceboot.RPCServiceHooks{
			DB:           svcCtx.DB,
			DBDriverName: c.DB.DriverName(),
			RedisEnabled: c.Redis.IsEnabled(),
			MQBroker:     svcCtx.MQBroker,
			Cleanup:      svcCtx.Close,
		}
		aiAuth, err := server.NewAIContractAuthInterceptor()
		if err != nil {
			return serviceboot.RPCEndpoint{}, hooks, fmt.Errorf("初始化 AI 契约鉴权拦截器失败: %w", err)
		}
		grpcServer := pkgrpc.NewServer(grpc.ChainUnaryInterceptor(aiAuth))
		aiv1.RegisterAIServiceServer(grpcServer, server.NewAIServer(svcCtx))
		health.RegisterGRPCHealthServer(grpcServer, checks)
		listener, err := serviceboot.ListenRPC(c.RpcServer.ListenOn, "0.0.0.0:9005")
		if err != nil {
			return serviceboot.RPCEndpoint{}, hooks, err
		}
		return serviceboot.RPCEndpoint{Server: grpcServer, Listener: listener}, hooks, nil
	})
	if err != nil {
		log.Fatal(err)
	}
}
