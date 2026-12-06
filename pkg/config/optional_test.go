// Package config 验证组件开关经 YAML 与环境变量加载后的实际行为。
package config

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/redis"
	"github.com/stretchr/testify/require"
)

// TestOptionalComponents_ConfigPrecedence 验证 false 不被默认值覆盖，环境变量可以显式启用或关闭组件。
func TestOptionalComponents_ConfigPrecedence(t *testing.T) {
	t.Setenv(EnvNacosHost, "")
	t.Setenv(EnvNacosAddr, "")
	t.Setenv(EnvRedisEnabled, "")
	t.Setenv(EnvMQEnabled, "")
	path := filepath.Join(t.TempDir(), "app.yaml")
	require.NoError(t, os.WriteFile(path, []byte("Redis:\n  Enabled: false\n  Host: unreachable.invalid:6379\nMQ:\n  Enabled: false\n  Driver: invalid\n"), 0600))
	var cfg struct {
		Redis redis.Config `json:"redis,optional"`
		MQ    mq.Config    `json:"mq,optional"`
	}
	require.NoError(t, LoadServiceFromFile(context.Background(), path, "local", "app", &cfg))
	require.False(t, cfg.Redis.IsEnabled())
	require.False(t, cfg.MQ.IsEnabled())
	t.Setenv(EnvRedisEnabled, "true")
	t.Setenv(EnvMQEnabled, "true")
	ApplyEnvOverrides(&cfg)
	require.True(t, cfg.Redis.IsEnabled())
	require.True(t, cfg.MQ.IsEnabled())
	t.Setenv(EnvRedisEnabled, "false")
	t.Setenv(EnvMQEnabled, "false")
	t.Setenv(EnvRedisHost, "still-disabled.invalid:6379")
	t.Setenv(EnvMQDriver, "redis")
	ApplyEnvOverrides(&cfg)
	require.False(t, cfg.Redis.IsEnabled())
	require.False(t, cfg.MQ.IsEnabled())
}
