// Package main 是认证微服务的启动入口。
package main

import (
	"context"
	"fmt"
	"net"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/pkg/redis"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/serviceboot"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/trace"
	"github.com/go-blade/services/auth/internal/config"
	"github.com/go-blade/services/auth/internal/handler"
	"github.com/go-blade/services/auth/internal/logic"
	"github.com/go-blade/services/auth/internal/server"
	"github.com/go-blade/services/auth/internal/svc"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
)

const serviceName = "auth"

func main() {
	var c config.Config
	if err := pkgconfig.LoadService(context.Background(), serviceName, &c); err != nil {
		panic(fmt.Sprintf("load config failed: %v", err))
	}
	if err := c.DB.Validate(); err != nil {
		panic(err)
	}

	// 1. 初始化 OpenTelemetry Tracer、Redis 组件与动态雪花算法节点
	traceServiceName := c.Telemetry.Name
	if traceServiceName == "" {
		traceServiceName = "service-auth"
	}
	tpHolder, traceErr := trace.InitTracer(trace.Config{
		ServiceName: traceServiceName,
		Endpoint:    c.Telemetry.Endpoint,
		Sampler:     c.Telemetry.Sampler,
	})
	if traceErr != nil {
		logx.Errorf("init auth tracer failed: %v", traceErr)
	}

	var redisEnabled bool
	if c.Redis.IsEnabled() {
		if _, err := redis.InitRedis(c.Redis); err != nil {
			panic(fmt.Sprintf("init auth redis failed: %v", err))
		} else {
			redisEnabled = true
		}
	}
	if _, err := snowflake.InitAutoNode(context.Background(), "service-auth"); err != nil {
		logx.Errorf("init snowflake auto node failed: %v", err)
	}

	// 2. 初始化核心 ServiceContext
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

	// 3. 构建健康检查探针与 HTTP Rest Server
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
	if redisEnabled {
		healthChecker.Register("redis", redis.PingContext)
	}

	httpServer := rest.MustNewServer(c.RestConf)
	handler.RegisterHandlers(httpServer, svcCtx)
	httpServer.AddRoutes(serviceboot.ProbeRoutes(healthChecker))

	// 4. 构建 gRPC Server 并注册契约分级鉴权拦截器与健康检查服务
	authAuth, err := server.NewAuthContractAuthInterceptor()
	if err != nil {
		panic(fmt.Errorf("初始化 Auth 契约鉴权拦截器失败: %w", err))
	}
	grpcServer := pkgrpc.NewServer(grpc.ChainUnaryInterceptor(authAuth))
	authGrpcServer := server.NewAuthServer(svcCtx)
	authv1.RegisterAuthServiceServer(grpcServer, authGrpcServer)
	health.RegisterGRPCHealthServer(grpcServer, healthChecker)

	rpcListenOn := c.RpcServer.ListenOn
	if rpcListenOn == "" {
		rpcListenOn = "0.0.0.0:9001"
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
	if _, err := logic.StartBrowserSessionCleanupScheduler(context.Background(), svcCtx, lc); err != nil {
		panic(fmt.Errorf("初始化浏览器会话过期清理调度器失败: %w", err))
	}
	lc.Register("email-delivery-drain", lifecycle.PhaseBackgroundWorker, func(ctx context.Context) error {
		if svcCtx.MailQueue != nil {
			return svcCtx.MailQueue.Close(ctx)
		}
		return nil
	})
	lc.Register("upstreams-close", lifecycle.PhaseObservability, func(ctx context.Context) error { svcCtx.Close(); return nil })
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
