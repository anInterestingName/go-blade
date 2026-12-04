// Package main 是 AI 提示词管理与渲染微服务的启动入口。
package main

import (
	"context"
	"fmt"
	"net"

	aiv1 "github.com/go-blade/api/proto/ai/v1"
	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/pkg/redis"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/serviceboot"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/trace"
	"github.com/go-blade/services/ai/internal/config"
	"github.com/go-blade/services/ai/internal/server"
	"github.com/go-blade/services/ai/internal/svc"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
)

const serviceName = "ai"

func main() {
	var c config.Config
	if err := pkgconfig.LoadService(context.Background(), serviceName, &c); err != nil {
		panic(fmt.Sprintf("load ai config failed: %v", err))
	}
	if err := c.DB.Validate(); err != nil {
		panic(err)
	}

	traceServiceName := c.Telemetry.Name
	if traceServiceName == "" {
		traceServiceName = "service-ai"
	}
	tpHolder, traceErr := trace.InitTracer(trace.Config{
		ServiceName: traceServiceName,
		Endpoint:    c.Telemetry.Endpoint,
		Sampler:     c.Telemetry.Sampler,
	})
	if traceErr != nil {
		logx.Errorf("init ai tracer failed: %v", traceErr)
	}

	if err := serviceboot.ConfigureRPC(context.Background(), c.Nacos, serviceName, true); err != nil {
		panic(err)
	}
	nacosRegistry, err := serviceboot.OpenDiscovery(c.Nacos)
	if err != nil {
		panic(fmt.Errorf("初始化 Nacos Naming 失败: %w", err))
	}
	if nacosRegistry != nil {
		defer nacosRegistry.Client().CloseClient()
	}

	svcCtx := svc.NewServiceContext(c)
	defer svcCtx.Close()
	if _, err := snowflake.InitAutoNode(context.Background(), "service-ai"); err != nil {
		logx.Errorf("init snowflake auto node failed: %v", err)
	}

	healthChecker := health.NewChecker()
	if svcCtx.DB != nil {
		healthChecker.Register(c.DB.DriverName(), func(ctx context.Context) error {
			sqlDB, err := svcCtx.DB.DB()
			if err != nil {
				return err
			}
			return sqlDB.PingContext(ctx)
		})
	}
	if c.Redis.IsEnabled() {
		healthChecker.Register("redis", redis.PingContext)
	}

	httpServer := rest.MustNewServer(c.RestConf)
	httpServer.AddRoutes(serviceboot.ProbeRoutes(healthChecker))

	aiAuth, err := server.NewAIContractAuthInterceptor()
	if err != nil {
		panic(fmt.Errorf("初始化 AI 契约鉴权拦截器失败: %w", err))
	}
	grpcServer := pkgrpc.NewServer(grpc.ChainUnaryInterceptor(aiAuth))
	aiGrpcServer := server.NewAIServer(svcCtx)
	aiv1.RegisterAIServiceServer(grpcServer, aiGrpcServer)
	health.RegisterGRPCHealthServer(grpcServer, healthChecker)

	rpcListenOn := c.RpcServer.ListenOn
	if rpcListenOn == "" {
		rpcListenOn = "0.0.0.0:9005"
	}
	listener, err := net.Listen("tcp", rpcListenOn)
	if err != nil {
		panic(fmt.Errorf("监听 gRPC 失败: %w", err))
	}
	defer listener.Close()

	lc := serviceboot.NewLifecycle(healthChecker)
	if err := serviceboot.RegisterAddress(context.Background(), lc, nacosRegistry, serviceName, listener.Addr().String(), c.Nacos, nil); err != nil {
		panic(err)
	}
	lc.Register("mq-broker-close", lifecycle.PhaseMessageQueue, func(ctx context.Context) error {
		if svcCtx.MQBroker != nil {
			return svcCtx.MQBroker.Close(ctx)
		}
		return nil
	})
	lc.Register("tracer-shutdown", lifecycle.PhaseObservability, func(ctx context.Context) error {
		if tpHolder != nil {
			return tpHolder.Shutdown(ctx)
		}
		return nil
	})

	if err := serviceboot.ServeREST(context.Background(), lc, httpServer, grpcServer, listener); err != nil {
		logx.Errorf("服务停止: %v", err)
	}
}
