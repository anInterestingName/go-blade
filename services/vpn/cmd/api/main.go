// Package main 启动可选 VPN 服务的 gRPC、探针和服务发现。
package main

import (
	"context"
	"errors"
	"log"
	"net"
	"time"

	fulfillmentv1 "github.com/go-blade/api/proto/fulfillment/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/serviceboot"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/trace"
	"github.com/go-blade/services/vpn/internal/config"
	"github.com/go-blade/services/vpn/internal/marzban"
	"github.com/go-blade/services/vpn/internal/server"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"gorm.io/gorm"
)

const serviceName = "vpn"

func main() {
	ctx := context.Background()
	var cfg config.Config
	if err := pkgconfig.LoadService(ctx, serviceName, &cfg); err != nil {
		log.Fatal(err)
	}
	if !cfg.Enabled {
		log.Print("VPN 服务未启用")
		return
	}
	if err := run(ctx, cfg); err != nil {
		log.Fatal(err)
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
		checks.Register(cfg.DB.DriverName(), sqlDB.PingContext)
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
	vpnServer := server.New(systemClient, legacy, db)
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
		var clientSettings settings.ClientConfig
		if !rpc.MachineAuthenticationEnabled() {
			settingsCred, err := rpc.ResolveServiceCredential(cfg.Settings.Credential, cfg.Settings.CredentialFile)
			if err != nil {
				return err
			}
			clientSettings = settings.ClientConfig{Caller: cfg.Settings.ResolveCaller(), Credential: settingsCred}
		}
		vpnServer.SetRuntimeSettings(settings.NewClientFromConn(system, clientSettings))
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
		fulfillmentv1.RegisterFulfillmentServiceServer(grpcServer, server.NewFulfillment(vpnServer, systemClient, "", fulfillment.TenantIDs))
	}

	web := rest.MustNewServer(cfg.RestConf)
	web.AddRoutes(serviceboot.ProbeRoutes(checks))
	lc := serviceboot.NewLifecycle(checks)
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
	provider, err := trace.InitTracer(trace.Config{
		ServiceName: "service-vpn", Endpoint: cfg.Telemetry.Endpoint, Sampler: cfg.Telemetry.Sampler,
	})
	if err != nil {
		log.Print("VPN 追踪初始化失败")
	}
	if provider != nil {
		lc.Register("tracer-shutdown", lifecycle.PhaseObservability, provider.Shutdown)
	}
	if err := serviceboot.RegisterAddress(ctx, lc, registry, serviceName, listener.Addr().String(), cfg.Nacos, nil); err != nil {
		return err
	}
	return serviceboot.ServeREST(ctx, lc, web, grpcServer, listener)
}
