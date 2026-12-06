//go:build ignore

// Package main 根据 pkg/contract 契约注册表生成强类型声明式网关路由装配代码，并提供 -check 漂移门禁。
package main

import "github.com/go-blade/scripts/internal/gengateway"

func main() {
	gengateway.Main()
}
