// Package main 是资源与附件管理微服务的启动入口。
package main

import (
	"context"
	"fmt"
	"os"

	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/oss"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/serviceboot"
	"github.com/go-blade/services/resource/internal/config"
	"github.com/go-blade/services/resource/internal/server"
	"github.com/go-blade/services/resource/internal/svc"
	"google.golang.org/grpc"
)

const serviceName = "resource"

func main() {
	ctx := context.Background()
	var c config.Config
	if err := pkgconfig.LoadService(ctx, serviceName, &c); err != nil {
		initBootstrapLogger()
		logger.Error(ctx, "load resource config failed",
			logger.Event("resource.config.load.failed"),
			logger.Err(err),
		)
		os.Exit(1)
	}
	if err := svc.EnsureCryptoReady(c); err != nil {
		if initErr := serviceboot.InitLogger(serviceName, c.BaseServiceConfig); initErr != nil {
			initBootstrapLogger()
		}
		logger.Error(ctx, "init resource crypto failed",
			logger.Event("resource.crypto.init.failed"),
			logger.Err(err),
		)
		os.Exit(1)
	}
	err := serviceboot.RunRPCService(ctx, serviceName, c.BaseServiceConfig, func(runCtx context.Context, checks *health.Checker, lc *lifecycle.Manager) (serviceboot.RPCEndpoint, serviceboot.RPCServiceHooks, error) {
		svcCtx := svc.NewServiceContext(c)
		hooks := serviceboot.RPCServiceHooks{
			DB:           svcCtx.DB,
			DBDriverName: c.DB.DriverName(),
			RedisEnabled: c.Redis.IsEnabled(),
			MQBroker:     svcCtx.MQBroker,
		}
		if _, err := server.StartUploadSessionCleanup(runCtx, svcCtx, lc); err != nil {
			return serviceboot.RPCEndpoint{}, hooks, fmt.Errorf("启动过期直传会话清理器失败: %w", err)
		}
		authInterceptor, err := server.NewResourceContractAuthInterceptor()
		if err != nil {
			return serviceboot.RPCEndpoint{}, hooks, fmt.Errorf("初始化资源契约鉴权拦截器失败: %w", err)
		}
		grpcServer := pkgrpc.NewServer(
			grpc.MaxRecvMsgSize(int(oss.DefaultMaxFileSize)+4096),
			grpc.ChainUnaryInterceptor(authInterceptor),
		)
		resourcev1.RegisterResourceServiceServer(grpcServer, server.NewResourceServer(svcCtx))
		health.RegisterGRPCHealthServer(grpcServer, checks)
		listener, err := serviceboot.ListenRPC(c.RpcServer.ListenOn, "0.0.0.0:9004")
		if err != nil {
			return serviceboot.RPCEndpoint{}, hooks, err
		}
		return serviceboot.RPCEndpoint{Server: grpcServer, Listener: listener}, hooks, nil
	})
	if err != nil {
		logger.Error(ctx, "resource service exited with error",
			logger.Event("resource.exit.failed"),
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
