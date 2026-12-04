// Package config 验证 AI 服务复用标准上游环境变量配置。
package config

import (
	"testing"

	pkgconfig "github.com/go-blade/pkg/config"
)

func TestSystemUpstreamEnvironment(t *testing.T) {
	t.Setenv(pkgconfig.EnvUpstreamSystemTarget, "system.internal:9002")
	var cfg Config
	pkgconfig.ApplyEnvOverrides(&cfg)
	if cfg.Upstreams.System.Target != "system.internal:9002" {
		t.Fatalf("system upstream override was ignored: %q", cfg.Upstreams.System.Target)
	}
}
