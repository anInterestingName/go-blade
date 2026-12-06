//go:build ignore

// Package main 根据 pkg/contract 契约注册表与网关原生路由基线生成 OpenAPI 3.0.3 规范，并提供 -check 漂移门禁。
package main

import "github.com/go-blade/scripts/internal/genopenapi"

func main() {
	genopenapi.Main()
}
