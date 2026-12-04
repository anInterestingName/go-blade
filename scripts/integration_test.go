// Package main 验证真实运行入口的服务配置与上下游连接。
package main

import (
	"strings"
	"testing"
)

// TestRuntimeConfig 验证 AI 两跳 RPC 和双模可选组件开关均进入独立进程配置。
func TestRuntimeConfig(t *testing.T) {
	for _, service := range runtimeServices {
		for _, minimal := range []bool{false, true} {
			config := runtimeConfig(service, minimal)
			if service == "ai" && !strings.Contains(config, "Target: system:9000") {
				t.Fatal("AI 缺少 System 权限 RPC")
			}
			if service == "gateway" && !strings.Contains(config, "Target: ai:9000") {
				t.Fatal("Gateway 缺少 AI RPC")
			}
			if strings.Contains(config, "Enabled: true") == minimal {
				t.Fatalf("%s minimal=%t 可选组件开关错误", service, minimal)
			}
		}
	}
}

// TestPostgresRuntimeConfig 验证服务读取独立 PostgreSQL 运行账号及 UTC 时间配置。
func TestPostgresRuntimeConfig(t *testing.T) {
	config := runtimeConfig("auth", true)
	if !strings.Contains(config, "Driver: postgres") || !strings.Contains(config, "blade_runtime:blade-local-runtime@postgres:5432") ||
		!strings.Contains(config, "TimeZone=UTC") {
		t.Fatal("PostgreSQL 运行配置错误")
	}
}
