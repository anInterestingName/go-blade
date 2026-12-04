// Package mq 验证可选消息队列的装配行为与错误传播。
package mq

import (
	"errors"
	"testing"

	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/stretchr/testify/require"
)

// TestOptionalBroker_DisabledNeverInitializes 验证关闭开关优先于驱动配置和注入实例，且直接创建不会静默丢消息。
func TestOptionalBroker_DisabledNeverInitializes(t *testing.T) {
	enabled := false
	called := false
	RegisterDriver("optional-disabled-test", func(Config) (Broker, error) {
		called = true
		return nil, errors.New("must not initialize")
	})
	cfg := Config{Enabled: &enabled, Driver: "optional-disabled-test"}
	broker, err := NewOptionalBroker(cfg)
	require.NoError(t, err)
	require.Nil(t, broker)
	require.False(t, called)
	broker, err = NewBroker(cfg)
	require.ErrorIs(t, err, ErrDisabled)
	require.Nil(t, broker)
	custom := NewMemoryBroker(Config{})
	t.Cleanup(func() { _ = custom.Close(t.Context()) })
	broker, err = NewOptionalBroker(cfg, custom)
	require.NoError(t, err)
	require.Nil(t, broker)
}

// TestOptionalBroker_EnabledErrorsAreVisible 验证启用后的配置错误不会自动回退至默认 Broker。
func TestOptionalBroker_EnabledErrorsAreVisible(t *testing.T) {
	enabled := true
	_, err := NewOptionalBroker(Config{Enabled: &enabled, Driver: "missing-optional-driver"})
	require.ErrorIs(t, err, ErrUnsupportedDriver)
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })
	_, err = NewOptionalBroker(Config{Enabled: &enabled, Driver: DriverRedis})
	require.ErrorIs(t, err, pkgredis.ErrRedisNotInitialized)
	broker, err := NewOptionalBroker(Config{Enabled: &enabled, Driver: DriverMemory})
	require.NoError(t, err)
	require.NotNil(t, broker)
	require.NoError(t, broker.Close(t.Context()))
	require.True(t, Config{}.IsEnabled(), "未指定开关时保持旧配置兼容")
}
