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
			if strings.Contains(config, "Driver: memory") {
				t.Fatalf("%s minimal=%t 启用了已移除的内存对象存储驱动", service, minimal)
			}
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

func TestNacosIntegrationConfigs(t *testing.T) {
	if !strings.Contains(nacosBootstrapConfig(), "Profile: dev") || !strings.Contains(nacosBootstrapConfig(), "NamespaceID: dev") {
		t.Fatal("bootstrap 配置必须固定为 dev 隔离命名空间")
	}

	for _, minimal := range []bool{false, true} {
		common := nacosCommonConfig(minimal)
		if strings.Contains(common, "OSS:") {
			t.Fatal("通用配置不应设置 Resource 的对象存储驱动")
		}
		if !strings.Contains(common, "RPCSecurityGroup: BLADE_RPC") {
			t.Fatal("common 配置必须启用 BLADE_RPC 机器鉴权分组")
		}
		if strings.Contains(common, "Enabled: true") == minimal {
			t.Fatalf("minimal=%t Redis/MQ 开关错误", minimal)
		}
	}

	gw := nacosServiceConfig("gateway")
	if !strings.Contains(gw, "Name: gateway-api") ||
		!strings.Contains(gw, "Desk:\n    Enabled: true") ||
		!strings.Contains(gw, "AI:\n    Enabled: true") ||
		!strings.Contains(gw, "Commerce:\n    Enabled: false") ||
		!strings.Contains(gw, "VPN:\n    Enabled: false") {
		t.Fatalf("gateway Nacos 配置不符合预期:\n%s", gw)
	}

	for _, svc := range []string{"auth", "system", "desk", "resource", "ai"} {
		cfg := nacosServiceConfig(svc)
		if !strings.Contains(cfg, "Name: "+svc+"-api") || !strings.Contains(cfg, "ListenOn: 0.0.0.0:9000") {
			t.Fatalf("服务 %s 配置缺少标准服务名或 RPC 监听端口:\n%s", svc, cfg)
		}
	}

	resCfg := nacosServiceConfig("resource")
	if strings.Contains(resCfg, "Driver: memory") {
		t.Fatal("resource 配置不能启用已移除的内存对象存储驱动")
	}
	if !strings.Contains(resCfg, "minio:9000") || !strings.Contains(resCfg, "CryptoMasterKey:") {
		t.Fatal("resource 配置缺少 MinIO 允许主机或 CryptoMasterKey")
	}

	sysCfg := nacosServiceConfig("system")
	if !strings.Contains(sysCfg, "RuntimeSettings:") ||
		!strings.Contains(sysCfg, "Caller: service-auth") ||
		!strings.Contains(sysCfg, "Namespaces: [auth]") {
		t.Fatalf("system 配置缺少 service-auth 的 RuntimeSettings 授权:\n%s", sysCfg)
	}

	for _, expectedTenant := range []string{"000000", "100001", "100002", "200001", "200002", "300001", "330001"} {
		if !strings.Contains(integrationRPCTenants, expectedTenant) {
			t.Fatalf("integrationRPCTenants 缺少测试租户 %s", expectedTenant)
		}
	}
}
