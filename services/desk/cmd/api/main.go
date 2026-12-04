// Package main 是协同工作台微服务的启动入口。
package main

import (
	"context"
	"fmt"
	reportv1 "github.com/go-blade/api/proto/report/v1"
	"net"

	deskv1 "github.com/go-blade/api/proto/desk/v1"
	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/pkg/redis"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/serviceboot"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/trace"
	"github.com/go-blade/services/desk/internal/config"
	"github.com/go-blade/services/desk/internal/server"
	"github.com/go-blade/services/desk/internal/svc"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
)

const serviceName = "desk"

func main() {
	var c config.Config
	if err := pkgconfig.LoadService(context.Background(), serviceName, &c); err != nil {
		panic(fmt.Sprintf("load desk config failed: %v", err))
	}
	if err := c.DB.Validate(); err != nil {
		panic(err)
	}

	// 1. 初始化 OpenTelemetry Tracer、ServiceContext 与动态雪花算法节点
	traceServiceName := c.Telemetry.Name
	if traceServiceName == "" {
		traceServiceName = "service-desk"
	}
	tpHolder, traceErr := trace.InitTracer(trace.Config{
		ServiceName: traceServiceName,
		Endpoint:    c.Telemetry.Endpoint,
		Sampler:     c.Telemetry.Sampler,
	})
	if traceErr != nil {
		logx.Errorf("init desk tracer failed: %v", traceErr)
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
	if _, err := snowflake.InitAutoNode(context.Background(), "service-desk"); err != nil {
		logx.Errorf("init snowflake auto node failed: %v", err)
	}

	// 2. 初始化健康检查探针与 HTTP Rest Server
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

	// 3. 初始化 gRPC Server 并注册健康检查服务
	deskAuth, err := server.NewDeskContractAuthInterceptor()
	if err != nil {
		panic(fmt.Errorf("初始化 Desk 契约鉴权拦截器失败: %w", err))
	}
	grpcServer := pkgrpc.NewServer(grpc.ChainUnaryInterceptor(deskAuth))
	deskGrpcServer := server.NewDeskServer(svcCtx)
	deskv1.RegisterDeskServiceServer(grpcServer, deskGrpcServer)
	reportv1.RegisterReportServiceServer(grpcServer, svcCtx.Reports)
	health.RegisterGRPCHealthServer(grpcServer, healthChecker)

	rpcListenOn := c.RpcServer.ListenOn
	if rpcListenOn == "" {
		rpcListenOn = "0.0.0.0:9003"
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
	lc.Register("report-upstreams-close", lifecycle.PhaseObservability, func(ctx context.Context) error { svcCtx.CloseReportDependencies(); return nil })
	lc.Register("outbox-relay-stop", lifecycle.PhaseBackgroundWorker, func(ctx context.Context) error {
		svcCtx.StopOutboxRelay()
		return nil
	})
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
