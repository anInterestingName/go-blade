package serviceboot

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"

	"github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/discovery"
	"github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/trace"
	"google.golang.org/grpc"
	"gorm.io/gorm"
)

// RPCEndpoint 描述已绑定监听端口并完成服务端注册的 gRPC 实例。
type RPCEndpoint struct {
	// Server 已注册业务接口与健康检查的 gRPC 服务端实例。
	Server *grpc.Server
	// Listener 已绑定的 TCP 监听器；RunRPCService 退出时会自动关闭。
	Listener net.Listener
	// Instance 可选自定义服务发现实例；为 nil 时按 Listener 地址自动生成标准实例。
	Instance *discovery.Instance
}

// RPCServiceHooks 定义业务服务接入 RunRPCService 时需要挂载的探针、队列与停机清理钩子。
type RPCServiceHooks struct {
	// DB 可选业务数据库连接；非空时自动注册数据库就绪探针并在停机末期关闭底层连接池。
	DB *gorm.DB
	// DBDriverName 数据库驱动名称（用于健康检查标识，缺省为 "db"）。
	DBDriverName string
	// RedisEnabled 是否向就绪探针注册 Redis Ping 检查。
	RedisEnabled bool
	// MQBroker 可选消息队列 Broker；非空时自动在 PhaseMessageQueue 阶段优雅排空关闭。
	MQBroker mq.Broker
	// Cleanup 可选额外资源清理函数（如关闭上游 gRPC 连接或缓存句柄）。
	Cleanup func()
}

// ResolveTraceServiceName 返回生效的 OpenTelemetry 服务名称，未显式配置时统一回退为 "service-" + logicalService。
func ResolveTraceServiceName(telemetryName, logicalService string) string {
	if trimmed := strings.TrimSpace(telemetryName); trimmed != "" {
		return trimmed
	}
	return discovery.ServiceName(logicalService)
}

// ListenRPC 按配置的 gRPC 监听地址创建 TCP 监听器，为空时回退至 defaultListenOn。
func ListenRPC(listenOn, defaultListenOn string) (net.Listener, error) {
	addr := strings.TrimSpace(listenOn)
	if addr == "" {
		addr = defaultListenOn
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("监听 gRPC 失败: %w", err)
	}
	return listener, nil
}

// RegisterDBHealth 向健康检查器注册数据库连接池 Ping 检查（db 为 nil 时安全跳过）。
func RegisterDBHealth(checks *health.Checker, driverName string, db *gorm.DB) {
	if checks == nil || db == nil {
		return
	}
	name := strings.TrimSpace(driverName)
	if name == "" {
		name = "db"
	}
	checks.Register(name, func(ctx context.Context) error {
		sqlDB, err := db.DB()
		if err != nil {
			return err
		}
		return sqlDB.PingContext(ctx)
	})
}

// CloseSQLDB 安全关闭 GORM 底层 *sql.DB 连接池（db 为 nil 时直接返回 nil）。
func CloseSQLDB(db *gorm.DB) error {
	if db == nil {
		return nil
	}
	sqlDB, err := db.DB()
	if err != nil {
		return err
	}
	return sqlDB.Close()
}

// RunRPCService 统一编排标准后端 RPC 微服务的完整生命周期：
// 1. 第一时间初始化统一运行日志内核（InitLogger），接管 pkg/logger、go-zero/logx、stdlib log 与 River slog；
// 2. 初始化 OpenTelemetry Tracer（Telemetry.Name 统一回退 "service-"+serviceName）；
// 3. 装配 Nacos RPC 安全策略（ConfigureRPC）、打开服务发现（OpenDiscovery）并初始化动态雪花节点；
// 4. 调用 build 回调装配业务 ServiceContext、gRPC Server 与额外生命周期钩子；
// 5. 自动挂载 DB/Redis 就绪探针、/healthz/* 与 /metrics 探针路由、Nacos 实例注册/注销、MQ 排空、Tracer 刷盘与 sqlDB.Close()。
func RunRPCService(
	ctx context.Context,
	serviceName string,
	base config.BaseServiceConfig,
	build func(ctx context.Context, checks *health.Checker, lc *lifecycle.Manager) (RPCEndpoint, RPCServiceHooks, error),
) error {
	if build == nil {
		return errors.New("serviceboot: build callback cannot be nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	if err := InitLogger(serviceName, base); err != nil {
		return fmt.Errorf("初始化运行日志失败: %w", err)
	}

	tpHolder, traceErr := trace.InitTracer(trace.Config{
		ServiceName: ResolveTraceServiceName(base.Telemetry.Name, serviceName),
		Endpoint:    base.Telemetry.Endpoint,
		Sampler:     base.Telemetry.Sampler,
		Disabled:    base.Telemetry.Disabled,
	})
	if traceErr != nil {
		logger.Error(ctx, "init tracer failed",
			logger.Event("tracer.init.failed"),
			logger.String("target_service", serviceName),
			logger.Err(traceErr),
		)
	}

	if err := ConfigureRPC(ctx, base.Nacos, serviceName, true); err != nil {
		if tpHolder != nil {
			_ = tpHolder.Shutdown(context.Background())
		}
		return err
	}

	nacosRegistry, err := OpenDiscovery(base.Nacos)
	if err != nil {
		if tpHolder != nil {
			_ = tpHolder.Shutdown(context.Background())
		}
		return fmt.Errorf("初始化 Nacos Naming 失败: %w", err)
	}
	if nacosRegistry != nil {
		defer nacosRegistry.Client().CloseClient()
	}

	if _, err := snowflake.InitAutoNode(ctx, discovery.ServiceName(serviceName)); err != nil {
		logger.Error(ctx, "init snowflake auto node failed",
			logger.Event("snowflake.init.failed"),
			logger.String("target_service", serviceName),
			logger.Err(err),
		)
	}

	checks := health.NewChecker()
	lc := NewLifecycle(checks)

	endpoint, hooks, err := build(ctx, checks, lc)
	if err != nil {
		if endpoint.Listener != nil {
			_ = endpoint.Listener.Close()
		}
		if hooks.Cleanup != nil {
			hooks.Cleanup()
		}
		_ = CloseSQLDB(hooks.DB)
		if tpHolder != nil {
			_ = tpHolder.Shutdown(context.Background())
		}
		return err
	}

	if endpoint.Listener != nil {
		defer endpoint.Listener.Close()
	}
	if hooks.DB != nil {
		defer func() {
			if closeErr := CloseSQLDB(hooks.DB); closeErr != nil {
				logger.Error(ctx, "close sql db failed",
					logger.Event("db.close.failed"),
					logger.String("target_service", serviceName),
					logger.Err(closeErr),
				)
			}
		}()
	}
	if hooks.Cleanup != nil {
		defer hooks.Cleanup()
	}

	RegisterDBHealth(checks, hooks.DBDriverName, hooks.DB)
	if hooks.RedisEnabled {
		checks.Register("redis", redis.PingContext)
	}

	httpServer := MustNewRESTServer(base.RestConf)
	httpServer.AddRoutes(ProbeRoutes(checks))

	if endpoint.Instance != nil {
		if nacosRegistry != nil {
			if err := Register(ctx, lc, nacosRegistry, *endpoint.Instance); err != nil {
				return err
			}
		}
	} else if endpoint.Listener != nil {
		if err := RegisterAddress(ctx, lc, nacosRegistry, serviceName, endpoint.Listener.Addr().String(), base.Nacos, nil); err != nil {
			return err
		}
	}

	if hooks.MQBroker != nil {
		broker := hooks.MQBroker
		lc.Register("mq-broker-close", lifecycle.PhaseMessageQueue, func(ctx context.Context) error {
			return broker.Close(ctx)
		})
	}
	if tpHolder != nil {
		lc.Register("tracer-shutdown", lifecycle.PhaseObservability, func(ctx context.Context) error {
			return tpHolder.Shutdown(ctx)
		})
	}

	return ServeREST(ctx, lc, httpServer, endpoint.Server, endpoint.Listener)
}
