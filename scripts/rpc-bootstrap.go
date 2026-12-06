//go:build ignore

// Package main 提供内网 RPC 机器客户端与 Nacos BLADE_RPC 配置的前置一次性幂等初始化工具。
package main

import "github.com/go-blade/scripts/internal/rpcbootstrap"

func main() {
	rpcbootstrap.Main()
}
