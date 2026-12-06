//go:build ignore

// Package main 从一份部署声明生成 Commerce 注册与 VPN 内网履约配置。
package main

import "github.com/go-blade/scripts/internal/fulfillment"

func main() {
	fulfillment.Main()
}
