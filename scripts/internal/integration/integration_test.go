package integration

import (
	"runtime"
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

// TestTargetGOARCH_MultiArchSupport 验证集成构建架构支持显式覆盖并回退宿主架构，不再写死 amd64。
func TestTargetGOARCH_MultiArchSupport(t *testing.T) {
	t.Setenv("BLADE_INTEGRATION_GOARCH", "")
	t.Setenv("GOARCH", "")
	if got := targetGOARCH(); got != runtime.GOARCH {
		t.Fatalf("expected default runtime.GOARCH=%s, got %s", runtime.GOARCH, got)
	}

	t.Setenv("GOARCH", "arm64")
	if got := targetGOARCH(); got != "arm64" {
		t.Fatalf("expected GOARCH=arm64, got %s", got)
	}

	t.Setenv("BLADE_INTEGRATION_GOARCH", "amd64")
	if got := targetGOARCH(); got != "amd64" {
		t.Fatalf("expected BLADE_INTEGRATION_GOARCH=amd64, got %s", got)
	}
}
