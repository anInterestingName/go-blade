// Package main 是积分商城的薄启动入口。
package main

import (
	"context"
	"os"

	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/serviceboot"
	"github.com/go-blade/services/commerce/internal/config"
	"github.com/go-blade/services/commerce/internal/runtime"
)

func main() {
	ctx := context.Background()
	var c config.Config
	if err := pkgconfig.LoadService(ctx, runtime.ServiceName, &c); err != nil {
		initFallbackLogger()
		logger.Error(ctx, "商城配置加载失败",
			logger.Event("commerce.config.load.failed"),
			logger.Err(err),
		)
		os.Exit(1)
	}
	if err := serviceboot.InitLogger(runtime.ServiceName, c.BaseServiceConfig); err != nil {
		initFallbackLogger()
		logger.Error(ctx, "商城运行日志初始化失败",
			logger.Event("commerce.logger.init.failed"),
			logger.Err(err),
		)
		os.Exit(1)
	}
	if err := runtime.Run(ctx, c); err != nil {
		logger.Error(ctx, "商城服务异常退出",
			logger.Event("commerce.exit.failed"),
			logger.Err(err),
		)
		os.Exit(1)
	}
}

func initFallbackLogger() {
	if err := logger.Init(logger.Config{
		Service: "service-commerce",
		Env:     os.Getenv(pkgconfig.EnvAppEnv),
		Level:   os.Getenv(pkgconfig.EnvLogLevel),
		Format:  os.Getenv(pkgconfig.EnvLogFormat),
	}); err != nil {
		_ = logger.Init(logger.Config{
			Service: "service-commerce",
			Env:     os.Getenv(pkgconfig.EnvAppEnv),
		})
	}
}
