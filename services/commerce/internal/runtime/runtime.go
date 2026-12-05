// Package runtime 管理商城监听、健康探针与有界优雅停机。
package runtime

import (
	"context"
	"errors"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/contract"
	"github.com/go-blade/pkg/discovery"
	"github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/serviceboot"
	"github.com/go-blade/pkg/trace"
	"github.com/go-blade/services/commerce/internal/asset"
	"github.com/go-blade/services/commerce/internal/config"
	"github.com/go-blade/services/commerce/internal/payment/promo"
	"github.com/go-blade/services/commerce/internal/payment/recharge"
	"github.com/go-blade/services/commerce/internal/server"
	"github.com/go-blade/services/commerce/internal/servicefulfillment"
	"github.com/go-blade/services/commerce/internal/svc"
	"google.golang.org/grpc"
)

// ServiceName 是商城的逻辑服务名。
const ServiceName = "commerce"

// Run 启动商城并等待 SIGINT、SIGTERM 或上下文取消，再依次摘流、排空和释放依赖。
func Run(ctx context.Context, c config.Config) error {
	if err := c.Validate(); err != nil {
		return err
	}
	if err := serviceboot.ConfigureRPC(ctx, c.Nacos, ServiceName, true); err != nil {
		return err
	}
	var registry discovery.Registry
	nacosRegistry, err := serviceboot.OpenDiscovery(c.Nacos)
	if err != nil {
		return errors.New("commerce Nacos naming initialization failed")
	}
	if nacosRegistry != nil {
		defer nacosRegistry.Client().CloseClient()
		registry = nacosRegistry
	}
	s, err := svc.NewServiceContext(ctx, c)
	if err != nil {
		return err
	}
	defer s.Close(context.Background())
	return serve(ctx, s, registry)
}

func serve(ctx context.Context, s *svc.ServiceContext, registry discovery.Registry) error {
	contractRegistry, err := contract.Load(
		commercev1.File_api_proto_commerce_v1_commerce_proto,
		commercev1.File_api_proto_commerce_v1_payment_proto,
		commercev1.File_api_proto_commerce_v1_promo_proto,
	)
	if err != nil {
		return err
	}
	contractAuth, err := rpc.NewContractAuthInterceptor(rpc.ContractAuthOptions{
		Registry: contractRegistry,
		Services: []string{
			commercev1.CommerceService_ServiceDesc.ServiceName,
			commercev1.CommercePaymentService_ServiceDesc.ServiceName,
			commercev1.CommercePromoService_ServiceDesc.ServiceName,
		},
		FixedTenant: s.Config.OperatingTenantID,
		Authorizer:  s.Policy.ContractAuthorizer(),
	})
	if err != nil {
		return err
	}
	grpcServer := rpc.NewServer(grpc.ChainUnaryInterceptor(contractAuth))
	commerce := server.NewWithProviders(s.DB, s.Config.OperatingTenantID, s.CardKeys, s.Resource, s.Policy, s.Providers).
		WithUserDirectory(s.UserDirectory).WithBuyerDirectory(s.BuyerDirectory)
	commercev1.RegisterCommerceServiceServer(grpcServer, commerce)
	payments := recharge.Service{Configuration: s.Payment, RefundNotifier: s.RefundNotifier}
	commercev1.RegisterCommercePaymentServiceServer(grpcServer, server.NewPaymentServer(commerce, payments))
	promos := promo.Service{DB: s.DB, Tenant: s.Config.OperatingTenantID, Settings: s.Payment.Settings, Config: s.Payment}
	commercev1.RegisterCommercePromoServiceServer(grpcServer, server.NewPromoServer(commerce, promos))
	health.RegisterGRPCHealthServer(grpcServer, s.Health)
	rpcListener, err := net.Listen("tcp", s.Config.RpcServer.ListenOn)
	if err != nil {
		return err
	}
	defer rpcListener.Close()
	httpListener, err := net.Listen("tcp", net.JoinHostPort(s.Config.Host, strconv.Itoa(s.Config.Port)))
	if err != nil {
		return err
	}
	defer httpListener.Close()
	mux := http.NewServeMux()
	for _, route := range serviceboot.ProbeRoutes(s.Health) {
		mux.HandleFunc(route.Method+" "+route.Path, route.Handler)
	}
	httpServer := &http.Server{Handler: metrics.MetricsMiddleware(discovery.ServiceName(ServiceName))(trace.TraceMiddleware(discovery.ServiceName(ServiceName))(mux.ServeHTTP)), ReadHeaderTimeout: 5 * time.Second}
	tp, err := trace.InitTracer(trace.Config{ServiceName: discovery.ServiceName(ServiceName), Endpoint: s.Config.Telemetry.Endpoint, Sampler: s.Config.Telemetry.Sampler})
	if err != nil {
		return errors.New("commerce tracing initialization failed")
	}
	lc := serviceboot.NewLifecycle(s.Health)
	lc.Register("servers", lifecycle.PhaseServerStop, func(ctx context.Context) error {
		serviceboot.StopGRPC(ctx, grpcServer)
		if err := httpServer.Shutdown(ctx); err != nil {
			_ = httpServer.Close()
			return err
		}
		return nil
	})
	lc.Register("mq", lifecycle.PhaseMessageQueue, func(ctx context.Context) error {
		return s.CloseBroker(ctx)
	})
	lc.Register("trace", lifecycle.PhaseObservability, func(ctx context.Context) error {
		if tp != nil {
			return tp.Shutdown(ctx)
		}
		return nil
	})
	defer lc.Shutdown(context.Background())
	if registry != nil {
		instance, err := registration(ctx, s, rpcListener.Addr().String())
		if err != nil {
			return err
		}
		if err := serviceboot.Register(ctx, lc, registry, instance); err != nil {
			return errors.New("commerce Nacos registration failed")
		}
	}
	workCtx, stopWorker := context.WithCancel(ctx)
	defer stopWorker()
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		var workers sync.WaitGroup
		accounts := asset.Service{DB: s.DB, Tenant: s.Config.OperatingTenantID, Directory: s.UserDirectory}
		workers.Go(func() { accounts.RunUserAccountSync(workCtx) })
		workers.Go(func() { payments.Run(workCtx) })
		workers.Go(func() { payments.RunReconciliation(workCtx) })
		workers.Go(func() {
			servicefulfillment.Worker{DB: s.DB, Tenant: s.Config.OperatingTenantID, Providers: s.Providers}.Run(workCtx)
		})
		workers.Wait()
	}()
	lc.Register("workers", lifecycle.PhaseBackgroundWorker, func(ctx context.Context) error {
		stopWorker()
		if s.Relay != nil {
			s.Relay.Stop()
		}
		select {
		case <-workerDone:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	if s.Relay != nil {
		s.Relay.Start(ctx)
	}
	return serviceboot.Serve(ctx, lc,
		func() error { return grpcServer.Serve(rpcListener) },
		func() error { return httpServer.Serve(httpListener) },
	)
}

func registration(ctx context.Context, s *svc.ServiceContext, rpcAddr string) (discovery.Instance, error) {
	readinessCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	report, err := s.Health.Check(readinessCtx)
	if err != nil {
		var notReady []string
		for component, state := range report.Components {
			if state != health.StatusUp {
				notReady = append(notReady, component)
			}
		}
		slices.Sort(notReady)
		return discovery.Instance{}, errors.New("commerce not ready for Nacos registration: " + strings.Join(notReady, ", "))
	}
	if err := ctx.Err(); err != nil {
		return discovery.Instance{}, err
	}
	return serviceboot.Instance(ServiceName, rpcAddr, s.Config.Nacos, map[string]string{"protocol": "grpc"})
}
