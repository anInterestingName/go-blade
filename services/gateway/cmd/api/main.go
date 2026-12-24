// Package main 是统一微服务网关服务的启动入口。
package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"

	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/pkg/serviceboot"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/trace"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/go-blade/services/gateway/internal/handler"
	"github.com/go-blade/services/gateway/internal/svc"
)

const serviceName = "gateway"

func main() {
	ctx := context.Background()
	if err := run(ctx); err != nil {
		logger.Error(ctx, "gateway service exited with error",
			logger.Event("gateway.exit.failed"),
			logger.Err(err),
		)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	var c config.Config
	if err := pkgconfig.LoadService(ctx, serviceName, &c); err != nil {
		if initErr := logger.Init(logger.Config{
			Service: "service-gateway",
			Env:     os.Getenv(pkgconfig.EnvAppEnv),
			Level:   os.Getenv(pkgconfig.EnvLogLevel),
			Format:  os.Getenv(pkgconfig.EnvLogFormat),
		}); initErr != nil {
			_ = logger.Init(logger.Config{
				Service: "service-gateway",
				Env:     os.Getenv(pkgconfig.EnvAppEnv),
			})
		}
		return fmt.Errorf("load gateway config failed: %w", err)
	}

	// 1. 第一时间初始化统一运行日志内核（四路出口接管），确保启动期首条日志即按标准格式输出
	if err := serviceboot.InitLogger(serviceName, c.BaseServiceConfig); err != nil {
		return fmt.Errorf("init gateway logger failed: %w", err)
	}

	// 2. 初始化 OpenTelemetry Tracer、服务上下文与动态雪花算法节点
	traceServiceName := serviceboot.ResolveTraceServiceName(c.Telemetry.Name, serviceName)
	tpHolder, traceErr := trace.InitTracer(trace.Config{
		ServiceName: traceServiceName,
		Endpoint:    c.Telemetry.Endpoint,
		Sampler:     c.Telemetry.Sampler,
		Disabled:    c.Telemetry.Disabled,
	})
	if traceErr != nil {
		logger.Error(ctx, "init gateway tracer failed",
			logger.Event("tracer.init.failed"),
			logger.Err(traceErr),
		)
	}

	if err := serviceboot.ConfigureRPC(ctx, c.Nacos, serviceName, false); err != nil {
		return err
	}
	nacosRegistry, err := serviceboot.OpenDiscovery(c.Nacos)
	if err != nil {
		return fmt.Errorf("初始化 Nacos Naming 失败: %w", err)
	}
	if nacosRegistry != nil {
		defer nacosRegistry.Client().CloseClient()
	}

	svcCtx := svc.NewServiceContext(c)
	// Close 为幂等操作：此处兜底 ServeREST 前启动失败分支，正常停机由 lifecycle 的 gateway-mq-close 阶段执行一次。
	defer svcCtx.Close()
	if _, err := snowflake.InitAutoNode(ctx, "service-gateway"); err != nil {
		logger.Error(ctx, "init snowflake auto node failed",
			logger.Event("snowflake.init.failed"),
			logger.Err(err),
		)
	}
	if len(c.Nacos.ServerConfigs) > 0 {
		if err := svcCtx.StartConfigHotReload(ctx); err != nil {
			logger.Error(ctx, "start gateway nacos config hot reload failed",
				logger.Event("gateway.config.hot_reload.failed"),
				logger.Err(err),
			)
		}
	}

	// 3. 初始化网关 HTTP Server（关闭重复且破坏 ResponseController 的 go-zero 原生包装中间件，并规范化 SSE 路由 Accept 头）
	handler.ConfigureGatewayRestConf(&c.RestConf)
	if !c.ShouldExposeMetrics() && strings.TrimSpace(c.Prometheus.Host) != "" && c.Prometheus.Port > 0 {
		if err := metrics.RegisterToDefaultPrometheus(); err != nil {
			logger.Component("gateway.metrics").Warn(ctx, "register blade metrics to default prometheus registerer failed",
				logger.Event("gateway.metrics.bridge.failed"),
				logger.Err(err),
			)
		}
	}
	server := serviceboot.MustNewRESTServer(c.RestConf, handler.WithGatewaySSERouter())

	// 4. 注册统一路由
	handler.RegisterHandlers(server, svcCtx)

	lc := serviceboot.NewLifecycle(svcCtx.HealthChecker)
	address := net.JoinHostPort(c.Host, strconv.Itoa(c.Port))
	if err := serviceboot.RegisterAddress(ctx, lc, nacosRegistry, serviceName, address, c.Nacos, nil); err != nil {
		return err
	}
	registerLifecycleHooks(lc, svcCtx, tpHolder)

	if err := serviceboot.ServeREST(ctx, lc, server, nil, nil); err != nil {
		logger.Error(ctx, "gateway service stopped with error",
			logger.Event("gateway.serve.stopped"),
			logger.Err(err),
		)
	}
	return nil
}

func registerLifecycleHooks(lc *lifecycle.Manager, svcCtx *svc.ServiceContext, tpHolder *trace.TracerProviderHolder) {
	// 同阶段 LIFO 执行：先注册 log-pipelines-drain，后注册 config-listener-stop，确保先停热更新再排空异步日志缓冲。
	lc.Register("log-pipelines-drain", lifecycle.PhaseBackgroundWorker, func(ctx context.Context) error {
		return svcCtx.DrainLogPipelines(ctx)
	})
	lc.Register("config-listener-stop", lifecycle.PhaseBackgroundWorker, func(ctx context.Context) error {
		svcCtx.StopConfigHotReload()
		return nil
	})
	lc.Register("gateway-mq-close", lifecycle.PhaseMessageQueue, func(ctx context.Context) error {
		return svcCtx.CloseWithContext(ctx)
	})
	lc.Register("tracer-shutdown", lifecycle.PhaseObservability, func(ctx context.Context) error {
		if tpHolder != nil {
			return tpHolder.Shutdown(ctx)
		}
		return nil
	})
}
