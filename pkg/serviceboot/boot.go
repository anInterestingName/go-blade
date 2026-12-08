// Package serviceboot 统一服务发现、探针与传输层的启动和停机装配。
package serviceboot

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/discovery"
	"github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/pkg/rpc"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
)

// InitLogger 根据逻辑服务名与基础服务配置初始化统一运行日志内核并完成四路日志出口接管。
// 应在配置加载完成后第一时间调用，确保启动期首条日志即按统一格式输出且不被后续 MustNewRESTServer 覆写。
func InitLogger(serviceName string, base config.BaseServiceConfig) error {
	return logger.Init(logger.Config{
		Service:   ResolveTraceServiceName(base.Telemetry.Name, serviceName),
		Env:       resolveLogEnv(base),
		Level:     base.Logging.Level,
		Format:    base.Logging.Format,
		AddSource: base.Logging.AddSource,
	})
}

func resolveLogEnv(base config.BaseServiceConfig) string {
	if len(base.Nacos.ServerConfigs) > 0 || strings.TrimSpace(base.Nacos.Profile) != "" {
		return base.Nacos.EffectiveProfile()
	}
	if rawEnv := strings.TrimSpace(os.Getenv(config.EnvAppEnv)); rawEnv != "" {
		if parsed, err := config.ParseProfile(rawEnv); err == nil {
			return parsed
		}
	}
	switch strings.ToLower(strings.TrimSpace(base.Mode)) {
	case "dev":
		return config.ProfileDev
	case "test", "rt", "pre":
		return config.ProfileTest
	default:
		return config.ProfileProd
	}
}

// ConfigureRPC 按逻辑服务名从 Nacos BLADE_RPC 分组内存装配内网 RPC 安全配置。
// 处于 -config-mode local 离线模式（未配置 Nacos 节点或未配置 RPCSecurityGroup）时安全跳过外部加载。
func ConfigureRPC(ctx context.Context, nc config.NacosConfig, service string, servesRPC bool) error {
	if len(nc.ServerConfigs) == 0 {
		return nil
	}
	shared, credential, err := config.LoadRPCSecurity(ctx, nc, service)
	if err != nil {
		return err
	}
	if shared == nil {
		return nil
	}
	return rpc.ConfigureNacosSecurity(nc.EffectiveProfile(), service, servesRPC, shared, credential)
}

// OpenDiscovery 创建每个进程唯一的 Nacos Naming 客户端，并安装上游解析器。
func OpenDiscovery(nc config.NacosConfig) (*discovery.NacosRegistry, error) {
	if len(nc.ServerConfigs) == 0 {
		return nil, nil
	}
	registry, err := discovery.NewNacosRegistry(nc)
	if err != nil {
		return nil, err
	}
	discovery.RegisterNacosResolver(registry.Client(), nc.Group)
	return registry, nil
}

// NewLifecycle 在统一的摘流阶段先将就绪探针切换为未就绪。
func NewLifecycle(checker *health.Checker) *lifecycle.Manager {
	var draining atomic.Bool
	checker.Register("lifecycle", func(context.Context) error {
		if draining.Load() {
			return errors.New("draining")
		}
		return nil
	})
	manager := lifecycle.NewManager()
	manager.Register("readiness-drain", lifecycle.PhaseTrafficDrain, func(context.Context) error {
		draining.Store(true)
		return nil
	})
	return manager
}

// Register 在启动阶段注册实例，并在停机阶段注销同一个实例。
func Register(ctx context.Context, manager *lifecycle.Manager, registry discovery.Registry, instance discovery.Instance) error {
	if err := registry.Register(ctx, instance); err != nil {
		return err
	}
	manager.Register("nacos-deregister", lifecycle.PhaseTrafficDrain+1, func(ctx context.Context) error {
		return registry.Deregister(ctx, instance)
	})
	return nil
}

// RegisterAddress 注册可选 Nacos 实例；未启用 Nacos 的本地模式不注册。
func RegisterAddress(ctx context.Context, manager *lifecycle.Manager, registry *discovery.NacosRegistry, logicalName, address string, nc config.NacosConfig, metadata map[string]string) error {
	if registry == nil {
		return nil
	}
	instance, err := Instance(logicalName, address, nc, metadata)
	if err != nil {
		return err
	}
	return Register(ctx, manager, registry, instance)
}

// HealthProbeRoutes 返回仅包含存活与就绪健康探针的路由（不含 /metrics），适用于业务口需按环境关闭指标的场景。
func HealthProbeRoutes(checker *health.Checker) []rest.Route {
	return []rest.Route{
		{Method: http.MethodGet, Path: "/healthz/live", Handler: checker.LiveHandler()},
		{Method: http.MethodGet, Path: "/healthz/ready", Handler: checker.ReadyHandler()},
	}
}

// ProbeRoutes 返回统一的健康及指标路由，可在业务路由之外独立注册。
func ProbeRoutes(checker *health.Checker) []rest.Route {
	routes := HealthProbeRoutes(checker)
	return append(routes, rest.Route{Method: http.MethodGet, Path: "/metrics", Handler: metrics.MetricsHandler()})
}

// StopGRPC 优雅关闭 gRPC；停机预算耗尽时强制终止遗留调用。
func StopGRPC(ctx context.Context, server *grpc.Server) {
	done := make(chan struct{})
	go func() {
		server.GracefulStop()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		server.Stop()
	}
}

// MustNewRESTServer 创建禁用 go-zero 内置 trace.StartAgent 的 HTTP 服务端，
// 避免与 pkg/trace.InitTracer 重复初始化或覆盖全局 OpenTelemetry TracerProvider，
// 并防止 go-zero 将完整 OTLP URL（含协议头或路径）误传给 otlptracehttp.WithEndpoint。
func MustNewRESTServer(conf rest.RestConf, opts ...rest.RunOption) *rest.Server {
	conf.Telemetry.Disabled = true
	return rest.MustNewServer(conf, opts...)
}

// ServeREST 使用 go-zero 的路由和超时装配，统一 HTTP/gRPC 服务的启动及停机编排。
// 无 gRPC 监听的进程传入 nil server 和 nil listener。
func ServeREST(ctx context.Context, manager *lifecycle.Manager, web *rest.Server, server *grpc.Server, listener net.Listener) error {
	httpReady := make(chan *http.Server, 1)
	httpStopped := make(chan struct{})
	manager.Register("servers-stop", lifecycle.PhaseServerStop, func(ctx context.Context) error {
		defer close(httpStopped)
		if server != nil {
			grpcStopped := make(chan struct{})
			go func() {
				StopGRPC(ctx, server)
				close(grpcStopped)
			}()
			defer func() { <-grpcStopped }()
		}
		select {
		case httpServer := <-httpReady:
			if err := httpServer.Shutdown(ctx); err != nil {
				_ = httpServer.Close()
				return err
			}
		case <-ctx.Done():
			return ctx.Err()
		}
		return nil
	})
	defer web.Stop()
	processes := []func() error{func() error {
		started := make(chan struct{})
		go func() {
			defer close(started)
			web.StartWithOpts(func(server *http.Server) { httpReady <- server })
		}()
		select {
		case <-started:
		case <-httpStopped:
		}
		return nil
	}}
	if server != nil {
		defer server.Stop()
		processes = append(processes, func() error { return server.Serve(listener) })
	}
	return Serve(ctx, manager, processes...)
}

// Serve 运行给定传输，监听退出信号、上下文取消或任一传输退出，并统一执行关停。
func Serve(ctx context.Context, manager *lifecycle.Manager, processes ...func() error) error {
	serveCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	results := make(chan error, len(processes))
	for _, serve := range processes {
		go func() {
			results <- serve()
			cancel()
		}()
	}
	shutdownErr := manager.WaitForSignal(serveCtx)
	settle := time.NewTimer(time.Second)
	defer settle.Stop()
	for range processes {
		select {
		case err := <-results:
			if err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, grpc.ErrServerStopped) {
				shutdownErr = errors.Join(shutdownErr, err)
			}
		case <-settle.C:
			return errors.Join(shutdownErr, errors.New("传输层未在关停后退出"))
		}
	}
	return shutdownErr
}
