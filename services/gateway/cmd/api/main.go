// Package main 是统一微服务网关服务的启动入口。
package main

import (
	"context"
	"fmt"
	"net"
	"strconv"

	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/pkg/serviceboot"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/trace"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/go-blade/services/gateway/internal/handler"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/zeromicro/go-zero/core/logx"
)

const serviceName = "gateway"

func main() {
	var c config.Config
	if err := pkgconfig.LoadService(context.Background(), serviceName, &c); err != nil {
		panic(fmt.Sprintf("load gateway config failed: %v", err))
	}

	// 1. 初始化 OpenTelemetry Tracer、服务上下文与动态雪花算法节点
	traceServiceName := c.Telemetry.Name
	if traceServiceName == "" {
		traceServiceName = "service-gateway"
	}
	tpHolder, traceErr := trace.InitTracer(trace.Config{
		ServiceName: traceServiceName,
		Endpoint:    c.Telemetry.Endpoint,
		Sampler:     c.Telemetry.Sampler,
		Disabled:    c.Telemetry.Disabled,
	})
	if traceErr != nil {
		logx.Errorf("init gateway tracer failed: %v", traceErr)
	}

	if err := serviceboot.ConfigureRPC(context.Background(), c.Nacos, serviceName, false); err != nil {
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
	// Close 为幂等操作：此处兜底 ServeREST 前启动失败分支，正常停机由 lifecycle 的 gateway-mq-close 阶段执行一次。
	defer svcCtx.Close()
	if _, err := snowflake.InitAutoNode(context.Background(), "service-gateway"); err != nil {
		logx.Errorf("init snowflake auto node failed: %v", err)
	}
	if len(c.Nacos.ServerConfigs) > 0 {
		if err := svcCtx.StartConfigHotReload(context.Background()); err != nil {
			logx.Errorf("start gateway nacos config hot reload failed: %v", err)
		}
	}

	// 2. 初始化网关 HTTP Server
	// go-zero原生日志会在慢请求/错误时复制正文，详细模式还会复制响应；仅保留本工程安全审计和指标。
	c.Middlewares.Log = false
	server := serviceboot.MustNewRESTServer(c.RestConf)

	// 3. 注册统一路由
	handler.RegisterHandlers(server, svcCtx)

	lc := serviceboot.NewLifecycle(svcCtx.HealthChecker)
	address := net.JoinHostPort(c.Host, strconv.Itoa(c.Port))
	if err := serviceboot.RegisterAddress(context.Background(), lc, nacosRegistry, serviceName, address, c.Nacos, nil); err != nil {
		panic(err)
	}
	registerLifecycleHooks(lc, svcCtx, tpHolder)

	if err := serviceboot.ServeREST(context.Background(), lc, server, nil, nil); err != nil {
		logx.Errorf("服务停止: %v", err)
	}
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
