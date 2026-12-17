// Package svc 验证基础能力关闭时的实际启动装配。
package svc

import (
	"testing"

	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/serviceboot"
	"github.com/go-blade/services/resource/internal/config"
	"github.com/stretchr/testify/require"
)

// TestOptionalComponents_Disabled 验证保留不可用连接参数时仍可关闭组件，且不会被注入的 Broker 重新启用。
func TestOptionalComponents_Disabled(t *testing.T) {
	enabled := false
	broker := mq.NewMemoryBroker(mq.Config{})
	t.Cleanup(func() { _ = broker.Close(t.Context()) })
	ctx := NewServiceContext(config.Config{
		CryptoMasterKey: "test-resource-crypto-master-key",
		RPCServiceConfig: serviceboot.RPCServiceConfig{
			Redis: redis.Config{Enabled: &enabled, Host: "unreachable.invalid:6379"},
			MQ:    mq.Config{Enabled: &enabled, Driver: "invalid"},
		},
	}, broker)
	require.Nil(t, ctx.MQBroker)
	require.Nil(t, ctx.DefaultProvider)
}

// TestOptionalComponents_InvalidEnabledDriver 验证启用后错误的驱动配置使启动明确失败。
func TestOptionalComponents_InvalidEnabledDriver(t *testing.T) {
	enabled := true
	require.Panics(t, func() {
		NewServiceContext(config.Config{
			CryptoMasterKey:  "test-resource-crypto-master-key",
			RPCServiceConfig: serviceboot.RPCServiceConfig{MQ: mq.Config{Enabled: &enabled, Driver: "invalid"}},
		})
	})
}
