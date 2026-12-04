// Package main 是积分商城的薄启动入口。
package main

import (
	"context"
	"log"

	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/services/commerce/internal/config"
	"github.com/go-blade/services/commerce/internal/runtime"
)

func main() {
	var c config.Config
	if err := pkgconfig.LoadService(context.Background(), runtime.ServiceName, &c); err != nil {
		log.Fatalf("商城配置加载失败：%v", err)
	}
	if err := runtime.Run(context.Background(), c); err != nil {
		log.Fatal(err)
	}
}
