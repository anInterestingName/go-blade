//go:build ignore

// Package main 在独立 Compose 项目中验证六服务与可选基础设施，结束后清理本轮容器。
package main

import "github.com/go-blade/scripts/internal/integration"

func main() {
	integration.Main()
}
