// Package main 是认证微服务的启动入口。
package main

import (
	"context"
	"fmt"
	"os"
	"sync"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/pkg/logger"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/serviceboot"
	"github.com/go-blade/services/auth/internal/config"
	"github.com/go-blade/services/auth/internal/logic"
	"github.com/go-blade/services/auth/internal/server"
	"github.com/go-blade/services/auth/internal/svc"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
)

const serviceName = "auth"

func main() {
	ctx := context.Background()
	var c config.Config
	if err := pkgconfig.LoadService(ctx, serviceName, &c); err != nil {
		initBootstrapLogger()
		logger.Error(ctx, "load auth config failed",
			logger.Event("auth.config.load.failed"),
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
			RedisEnabled: svcCtx.Redis != nil,
			Cleanup: func() {
				closeRiverPool()
				svcCtx.Close()
			},
		}
		authAuth, err := server.NewAuthContractAuthInterceptor()
		if err != nil {
			return serviceboot.RPCEndpoint{}, hooks, fmt.Errorf("初始化 Auth 契约鉴权拦截器失败: %w", err)
		}
		grpcServer := pkgrpc.NewServer(grpc.ChainUnaryInterceptor(authAuth))
		authv1.RegisterAuthServiceServer(grpcServer, server.NewAuthServer(svcCtx))
		health.RegisterGRPCHealthServer(grpcServer, checks)
		listener, err := serviceboot.ListenRPC(c.RpcServer.ListenOn, "0.0.0.0:9001")
		if err != nil {
			return serviceboot.RPCEndpoint{}, hooks, err
		}

		if svcCtx.DB != nil && svcCtx.DB.Dialector != nil && svcCtx.DB.Dialector.Name() == database.DriverPostgres && logic.HasEnabledAuthBackgroundJobs(c) {
			pool, poolErr := database.OpenPGXPool(runCtx, c.DB, c.River.PGXPoolOptions()...)
			if poolErr != nil {
				return serviceboot.RPCEndpoint{Listener: listener}, hooks, fmt.Errorf("初始化 Auth River 独立 PGX 连接池失败: %w", poolErr)
			}
			riverPool = pool
			lc.Register("auth-river-pgx-pool-close", lifecycle.PhaseObservability, func(context.Context) error {
				closeRiverPool()
				return nil
			})
		}

		if _, err := logic.StartAuthBackgroundJobs(runCtx, svcCtx, riverPool, lc); err != nil {
			return serviceboot.RPCEndpoint{Listener: listener}, hooks, fmt.Errorf("初始化 Auth 后台周期任务运行时失败: %w", err)
		}
		lc.Register("email-delivery-drain", lifecycle.PhaseBackgroundWorker, func(ctx context.Context) error {
			if svcCtx.MailQueue != nil {
				return svcCtx.MailQueue.Close(ctx)
			}
			return nil
		})
		return serviceboot.RPCEndpoint{Server: grpcServer, Listener: listener}, hooks, nil
	})
	if err != nil {
		logger.Error(ctx, "auth service exited with error",
			logger.Event("auth.exit.failed"),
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
