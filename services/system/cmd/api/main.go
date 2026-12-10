// Package main 是系统微服务的启动入口。
package main

import (
	"context"
	"fmt"
	"os"
	"sync"

	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/discovery"
	"github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/serviceboot"
	"github.com/go-blade/services/system/internal/config"
	"github.com/go-blade/services/system/internal/logic"
	"github.com/go-blade/services/system/internal/server"
	"github.com/go-blade/services/system/internal/svc"
	"github.com/jackc/pgx/v5/pgxpool"
)

const serviceName = "system"

func main() {
	ctx := context.Background()
	var c config.Config
	if err := pkgconfig.LoadService(ctx, serviceName, &c); err != nil {
		initBootstrapLogger()
		logger.Error(ctx, "load system config failed",
			logger.Event("system.config.load.failed"),
			logger.Err(err),
		)
		os.Exit(1)
	}
	err := serviceboot.RunRPCService(ctx, serviceName, c.BaseServiceConfig, func(runCtx context.Context, checks *health.Checker, lc *lifecycle.Manager) (serviceboot.RPCEndpoint, serviceboot.RPCServiceHooks, error) {
		svcCtx := svc.NewServiceContext(c)
		var riverPool *pgxpool.Pool
		var closeRiverPoolOnce sync.Once
		closeRiverPool := func() {
			closeRiverPoolOnce.Do(func() {
				if riverPool != nil {
					riverPool.Close()
				}
			})
		}

		hooks := serviceboot.RPCServiceHooks{
			DB:           svcCtx.DB,
			DBDriverName: c.DB.DriverName(),
			RedisEnabled: c.Redis.IsEnabled(),
			MQBroker:     svcCtx.MQBroker,
			Cleanup: func() {
				_ = svcCtx.CloseLogConsumers(context.Background())
				closeRiverPool()
			},
		}
		endpoint, err := openSystemRPC(c, server.NewSystemServer(svcCtx), checks)
		if err != nil {
			return serviceboot.RPCEndpoint{}, hooks, err
		}
		var instPtr *discovery.Instance
		if len(c.Nacos.ServerConfigs) > 0 {
			inst, err := endpoint.instance(c.Nacos)
			if err != nil {
				return serviceboot.RPCEndpoint{Listener: endpoint.listener}, hooks, err
			}
			instPtr = &inst
		}
		if svcCtx.DB != nil && svcCtx.DB.Dialector != nil && svcCtx.DB.Dialector.Name() == database.DriverPostgres && logic.HasEnabledSystemBackgroundJobs(c) {
			pool, poolErr := database.OpenPGXPool(runCtx, c.DB, c.River.PGXPoolOptions()...)
			if poolErr != nil {
				return serviceboot.RPCEndpoint{Listener: endpoint.listener}, hooks, fmt.Errorf("初始化 System River 独立 PGX 连接池失败: %w", poolErr)
			}
			riverPool = pool
			lc.Register("system-river-pgx-pool-close", lifecycle.PhaseObservability, func(context.Context) error {
				closeRiverPool()
				return nil
			})
		}
		if _, err := logic.StartSystemBackgroundJobs(runCtx, svcCtx, riverPool, lc); err != nil {
			return serviceboot.RPCEndpoint{Listener: endpoint.listener}, hooks, fmt.Errorf("初始化 System 后台周期任务运行时失败: %w", err)
		}
		lc.Register("outbox-relay-stop", lifecycle.PhaseBackgroundWorker, func(context.Context) error {
			svcCtx.StopOutboxRelay()
			return nil
		})
		lc.Register("system-log-consumers-close", lifecycle.PhaseBackgroundWorker, func(stopCtx context.Context) error {
			return svcCtx.CloseLogConsumers(stopCtx)
		})
		return serviceboot.RPCEndpoint{Server: endpoint.server, Listener: endpoint.listener, Instance: instPtr}, hooks, nil
	})
	if err != nil {
		logger.Error(ctx, "system service exited with error",
			logger.Event("system.exit.failed"),
			logger.Err(err),
		)
		os.Exit(1)
	}
}

func initBootstrapLogger() {
	if err := logger.Init(logger.Config{
		Service: "service-" + serviceName,
		Env:     os.Getenv(pkgconfig.EnvAppEnv),
		Level:   os.Getenv(pkgconfig.EnvLogLevel),
		Format:  os.Getenv(pkgconfig.EnvLogFormat),
	}); err != nil {
		_ = logger.Init(logger.Config{
			Service: "service-" + serviceName,
			Env:     os.Getenv(pkgconfig.EnvAppEnv),
		})
	}
}
