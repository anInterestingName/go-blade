// Package main 是协同工作台微服务的启动入口。
package main

import (
	"context"
	"fmt"
	"log"
	"sync"

	deskv1 "github.com/go-blade/api/proto/desk/v1"
	reportv1 "github.com/go-blade/api/proto/report/v1"
	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/lifecycle"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/serviceboot"
	"github.com/go-blade/services/desk/internal/config"
	"github.com/go-blade/services/desk/internal/logic"
	"github.com/go-blade/services/desk/internal/server"
	"github.com/go-blade/services/desk/internal/svc"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
)

const serviceName = "desk"

func main() {
	ctx := context.Background()
	var c config.Config
	if err := pkgconfig.LoadService(ctx, serviceName, &c); err != nil {
		log.Fatalf("load desk config failed: %v", err)
	}
	if err := c.Validate(); err != nil {
		log.Fatalf("validate desk config failed: %v", err)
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
				closeRiverPool()
				svcCtx.CloseReportDependencies()
			},
		}
		deskAuth, err := server.NewDeskContractAuthInterceptor()
		if err != nil {
			return serviceboot.RPCEndpoint{}, hooks, fmt.Errorf("初始化 Desk 契约鉴权拦截器失败: %w", err)
		}
		grpcServer := pkgrpc.NewServer(grpc.ChainUnaryInterceptor(deskAuth))
		deskv1.RegisterDeskServiceServer(grpcServer, server.NewDeskServer(svcCtx))
		reportv1.RegisterReportServiceServer(grpcServer, svcCtx.Reports)
		health.RegisterGRPCHealthServer(grpcServer, checks)
		listener, err := serviceboot.ListenRPC(c.RpcServer.ListenOn, "0.0.0.0:9003")
		if err != nil {
			return serviceboot.RPCEndpoint{}, hooks, err
		}
		if svcCtx.DB != nil && svcCtx.DB.Dialector != nil && svcCtx.DB.Dialector.Name() == database.DriverPostgres && logic.HasEnabledDeskBackgroundJobs(c) {
			pool, poolErr := database.OpenPGXPool(runCtx, c.DB, c.River.PGXPoolOptions()...)
			if poolErr != nil {
				return serviceboot.RPCEndpoint{Listener: listener}, hooks, fmt.Errorf("初始化 Desk River 独立 PGX 连接池失败: %w", poolErr)
			}
			riverPool = pool
			lc.Register("desk-river-pgx-pool-close", lifecycle.PhaseObservability, func(context.Context) error {
				closeRiverPool()
				return nil
			})
		}
		if _, err := logic.StartDeskBackgroundJobs(runCtx, svcCtx, riverPool, lc); err != nil {
			return serviceboot.RPCEndpoint{Listener: listener}, hooks, fmt.Errorf("初始化 Desk 后台周期任务运行时失败: %w", err)
		}
		lc.Register("outbox-relay-stop", lifecycle.PhaseBackgroundWorker, func(context.Context) error {
			svcCtx.StopOutboxRelay()
			return nil
		})
		return serviceboot.RPCEndpoint{Server: grpcServer, Listener: listener}, hooks, nil
	})
	if err != nil {
		log.Fatal(err)
	}
}
