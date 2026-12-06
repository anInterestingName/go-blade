//go:build ignore

// Package main 编译并校验基于 Proto 契约的统一内网 RPC 授权策略，并支持通过 Nacos CAS 乐观锁同步。
package main

import "github.com/go-blade/scripts/internal/syncrpcpolicies"

func main() {
	syncrpcpolicies.Main()
}
