// Package main 启动可选 VPN 服务的 gRPC、探针和服务发现。
package main

import (
	"context"
	"errors"
	"net"
	"os"
	"time"

	fulfillmentv1 "github.com/go-blade/api/proto/fulfillment/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/pkg/logger"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/serviceboot"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/trace"
	"github.com/go-blade/services/vpn/internal/config"
	"github.com/go-blade/services/vpn/internal/marzban"
	"github.com/go-blade/services/vpn/internal/server"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"google.golang.org/grpc"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"gorm.io/gorm"
)

const serviceName = "vpn"

func main() {
	ctx := context.Background()
	var cfg config.Config
	if err := pkgconfig.LoadService(ctx, serviceName, &cfg); err != nil {
		initFallbackLogger()
		logger.Error(ctx, "VPN 配置加载失败",
			logger.Event("vpn.config.load.failed"),
			logger.Err(err),
		)
		os.Exit(1)
	}
	if err := serviceboot.InitLogger(serviceName, cfg.BaseServiceConfig); err != nil {
		initFallbackLogger()
		logger.Error(ctx, "VPN 运行日志初始化失败",
			logger.Event("vpn.logger.init.failed"),
			logger.Err(err),
		)
		os.Exit(1)
	}
	if !cfg.Enabled {
		logger.Info(ctx, "VPN 服务未启用",
			logger.Event("vpn.service.disabled"),
		)
		return
	}
	if err := run(ctx, cfg); err != nil {
		logger.Error(ctx, "VPN 服务异常退出",
			logger.Event("vpn.exit.failed"),
			logger.Err(err),
		)
		os.Exit(1)
	}
}

func initFallbackLogger() {
	if err := logger.Init(logger.Config{
		Service: "service-vpn",
		Env:     os.Getenv(pkgconfig.EnvAppEnv),
		Level:   os.Getenv(pkgconfig.EnvLogLevel),
		Format:  os.Getenv(pkgconfig.EnvLogFormat),
	}); err != nil {
		_ = logger.Init(logger.Config{
			Service: "service-vpn",
			Env:     os.Getenv(pkgconfig.EnvAppEnv),
		})
	}
}

func run(ctx context.Context, cfg config.Config) error {
	var panel *marzban.Client
	var err error
	if cfg.PanelStore == nil {
		panel, err = marzban.NewClient(cfg.Panel)
		if err != nil {
			return err
		}
		defer panel.Close()
	}

	if err := serviceboot.ConfigureRPC(ctx, cfg.Nacos, serviceName, true); err != nil {
		return err
	}
	registry, err := serviceboot.OpenDiscovery(cfg.Nacos)
	if err != nil {
		return err
	}
	if registry != nil {
		defer registry.Client().CloseClient()
	}
	system, err := rpc.DialUpstream(cfg.Upstreams.System)
	if err != nil {
		return err
	}
	defer system.Close()

	listener, err := net.Listen("tcp", cfg.RpcServer.ListenOn)
	if err != nil {
		return err
	}
	defer listener.Close()
	checks := health.NewChecker()
	var rds *zeroredis.Redis
	if cfg.Redis.IsEnabled() {
		rds, err = pkgredis.InitRedis(cfg.Redis)
		if err != nil {
			return err
		}
		checks.Register("redis", pkgredis.PingContext)
	}
	var db *gorm.DB
	if cfg.InventoryEnabled || cfg.PanelStore != nil {
		db, err = database.InitGorm(cfg.DB)
		if err != nil {
			return errors.New("VPN 账户数据库初始化失败")
		}
		sqlDB, err := db.DB()
		if err != nil {
			return errors.New("VPN 账户数据库连接池不可用")
		}
		defer sqlDB.Close()
		serviceboot.RegisterDBHealth(checks, cfg.DB.DriverName(), db)
		if _, err := snowflake.InitAutoNode(ctx, "service-vpn"); err != nil {
			return err
		}
	}
	systemHealth := healthv1.NewHealthClient(system)
	checks.Register("upstream-system", func(ctx context.Context) error {
		probe, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		result, err := systemHealth.Check(probe, &healthv1.HealthCheckRequest{})
		if err != nil || result.GetStatus() != healthv1.HealthCheckResponse_SERVING {
			return errors.New("System gRPC 未就绪")
		}
		return nil
	})
	var legacy server.Panel
	if panel != nil {
		legacy = panel
	}
	systemClient := systemv1.NewSystemServiceClient(system)
	vpnServer := server.NewServer(systemClient, legacy, db, rds)
	if cfg.PanelStore != nil {
		if err := vpnServer.EnablePanelStore(*cfg.PanelStore, cfg.InventoryEnabled); err != nil {
			return err
		}
		defer vpnServer.ClosePanelStore()
	}
	if cfg.AccountWritesEnabled {
		vpnServer.EnableAccountManagement(panel, cfg.CreateProtocol)
	}
	if cfg.PanelStore != nil {
		vpnServer.EnableSubscriptions()
	}
	if cfg.Settings != nil {
		vpnServer.SetRuntimeSettings(settings.NewClientFromConn(system, settings.ClientConfig{}))
	}
	contractAuth, err := server.NewVPNContractAuthInterceptor(vpnServer.ContractAuthorizer())
	if err != nil {
		return err
	}
	grpcServer := rpc.NewServer(grpc.ChainUnaryInterceptor(contractAuth))
	v1.RegisterVPNServiceServer(grpcServer, vpnServer)
	health.RegisterGRPCHealthServer(grpcServer, checks)
	if fulfillment := cfg.CommerceFulfillment; fulfillment != nil {
		if !rpc.MachineAuthenticationEnabled() {
			return errors.New("VPN 商城履约需要内网 OAuth2")
		}
		fulfillmentv1.RegisterFulfillmentServiceServer(grpcServer, server.NewFulfillment(vpnServer, systemClient, fulfillment.TenantIDs))
	}

	lc := serviceboot.NewLifecycle(checks)
	provider, err := trace.InitTracer(trace.Config{
		ServiceName: serviceboot.ResolveTraceServiceName(cfg.Telemetry.Name, serviceName),
		Endpoint:    cfg.Telemetry.Endpoint,
		Sampler:     cfg.Telemetry.Sampler,
		Disabled:    cfg.Telemetry.Disabled,
	})
	if err != nil {
		logger.Error(ctx, "VPN 追踪初始化失败",
			logger.Event("tracer.init.failed"),
			logger.Err(err),
		)
	}
	if provider != nil {
		lc.Register("tracer-shutdown", lifecycle.PhaseObservability, provider.Shutdown)
	}
	web := serviceboot.MustNewRESTServer(cfg.RestConf)
	web.AddRoutes(serviceboot.ProbeRoutes(checks))
	if cfg.PanelStore != nil && cfg.InventoryEnabled && cfg.AccountWritesEnabled {
		workerCtx, stopWorker := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			vpnServer.RunSubscriptionWorker(workerCtx)
		}()
		defer func() { stopWorker(); <-done }()
		lc.Register("vpn-subscription-worker", lifecycle.PhaseBackgroundWorker, func(ctx context.Context) error {
			stopWorker()
			select {
			case <-done:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}
	if err := serviceboot.RegisterAddress(ctx, lc, registry, serviceName, listener.Addr().String(), cfg.Nacos, nil); err != nil {
		return err
	}
	return serviceboot.ServeREST(ctx, lc, web, grpcServer, listener)
}
