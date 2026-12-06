// Package redis 验证显式关闭 Redis 时不会初始化外部连接。
package redis

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// TestRedisDisabled_IgnoresAddress 验证关闭开关优先于地址，且不会创建全局 Redis 实例。
func TestRedisDisabled_IgnoresAddress(t *testing.T) {
	SetRedis(nil)
	t.Cleanup(func() { SetRedis(nil) })
	enabled := false
	cfg := Config{Enabled: &enabled, Host: "unreachable.invalid:6379"}
	require.False(t, cfg.IsEnabled())
	client, err := InitRedis(cfg)
	require.ErrorIs(t, err, ErrRedisDisabled)
	require.Nil(t, client)
	_, err = GetRedis()
	require.ErrorIs(t, err, ErrRedisNotInitialized)
	require.False(t, Config{}.IsEnabled())
	require.True(t, Config{Host: "localhost:6379"}.IsEnabled())
}
