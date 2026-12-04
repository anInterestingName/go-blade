// Package main 是系统微服务的启动入口。
package main

import (
	"context"
	"fmt"

	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/serviceboot"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/trace"
	"github.com/go-blade/services/system/internal/config"
	"github.com/go-blade/services/system/internal/server"
	"github.com/go-blade/services/system/internal/svc"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/rest"
)

const serviceName = "system"

func main() {
	var c config.Config
	if err := pkgconfig.LoadService(context.Background(), serviceName, &c); err != nil {
		panic(fmt.Sprintf("load system config failed: %v", err))
	}
	if err := c.DB.Validate(); err != nil {
		panic(err)
	}

	// 1. 初始化 OpenTelemetry Tracer、ServiceContext 与动态雪花算法节点
	traceServiceName := c.Telemetry.Name
	if traceServiceName == "" {
		traceServiceName = "service-system"
	}
	tpHolder, traceErr := trace.InitTracer(trace.Config{
		ServiceName: traceServiceName,
		Endpoint:    c.Telemetry.Endpoint,
		Sampler:     c.Telemetry.Sampler,
	})
	if traceErr != nil {
		logx.Errorf("init system tracer failed: %v", traceErr)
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
	if _, err := snowflake.InitAutoNode(context.Background(), "service-system"); err != nil {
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

	// 3. 在标准 System RPC 端口启用配置指定的传输协议。
	endpoint, err := openSystemRPC(c, server.NewSystemServer(svcCtx), healthChecker)
	if err != nil {
		panic(err)
	}
	defer endpoint.listener.Close()

	lc := serviceboot.NewLifecycle(healthChecker)
	if nacosRegistry != nil {
		instance, err := endpoint.instance(c.Nacos)
		if err != nil {
			panic(err)
		}
		if err := serviceboot.Register(context.Background(), lc, nacosRegistry, instance); err != nil {
			panic(err)
		}
	}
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

	if err := serviceboot.ServeREST(context.Background(), lc, httpServer, endpoint.server, endpoint.listener); err != nil {
		logx.Errorf("服务停止: %v", err)
	}
}
