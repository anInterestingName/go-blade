// Package svc 验证错误存储配置不能被静默替换为临时内存存储、主密钥 Fail-Closed 与租户缓存管理。
package svc

import (
	"fmt"
	"testing"

	"github.com/go-blade/pkg/crypto"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/oss"
	"github.com/go-blade/services/resource/internal/config"
	"github.com/stretchr/testify/require"
)

// TestNonDevWithoutMasterKeyPanics 验证非 dev 环境未配置 CryptoMasterKey 或 BLADE_CRYPTO_MASTER_KEY 时 Fail-Fast。
func TestNonDevWithoutMasterKeyPanics(t *testing.T) {
	t.Setenv("APP_ENV", "")
	t.Setenv(crypto.EnvMasterKey, "")
	if crypto.IsInitialized() {
		t.Skip("global crypto already initialized in this process")
	}
	enabled := false
	c := config.Config{
		OSS: oss.Config{Driver: oss.DriverMemory},
	}
	c.Mode = "prod"
	c.MQ.Enabled = &enabled
	require.Panics(t, func() { NewServiceContext(c) })
}

// TestInvalidDefaultStorageDoesNotFallback 验证默认存储驱动错误使服务启动失败，避免成功上传到错误位置。
func TestInvalidDefaultStorageDoesNotFallback(t *testing.T) {
	c := config.Config{
		CryptoMasterKey: "test-resource-crypto-master-key",
		OSS:             oss.Config{Driver: "invalid-storage-driver"},
	}
	require.Panics(t, func() { NewServiceContext(c) })
}

// TestTenantProviderCache_PrefixInvalidationAndCap 验证按租户前缀清理缓存及容量上限淘汰行为。
func TestTenantProviderCache_PrefixInvalidationAndCap(t *testing.T) {
	enabled := false
	c := config.Config{
		CryptoMasterKey: "test-resource-crypto-master-key",
		OSS:             oss.Config{Driver: oss.DriverMemory},
	}
	c.MQ.Enabled = &enabled
	sc := NewServiceContext(c, mq.NewMemoryBroker(mq.Config{}))
	sc.maxTenantProviders = 3

	build := func() (oss.Provider, error) {
		return oss.NewLocalProvider(oss.Config{Driver: oss.DriverMemory})
	}

	_, err := sc.LoadStorageProvider("100001:1:aaa", build)
	require.NoError(t, err)
	_, err = sc.LoadStorageProvider("100001:2:bbb", build)
	require.NoError(t, err)
	_, err = sc.LoadStorageProvider("100002:1:ccc", build)
	require.NoError(t, err)
	require.Len(t, sc.tenantProviders, 3)

	// 超出上限 3 后应淘汰最老条目
	_, err = sc.LoadStorageProvider("100003:1:ddd", build)
	require.NoError(t, err)
	require.Len(t, sc.tenantProviders, 3)
	_, hasOldest := sc.tenantProviders["100001:1:aaa"]
	require.False(t, hasOldest)

	// 按租户前缀清理，只移除 100001:* 而保留其他租户
	sc.InvalidateTenantProvider("100001")
	require.Len(t, sc.tenantProviders, 2)
	for k := range sc.tenantProviders {
		require.NotContains(t, k, "100001:")
	}

	// 验证连续插入大量条目不会突破上限
	for i := 0; i < 10; i++ {
		_, err = sc.LoadStorageProvider(fmt.Sprintf("tenant-%d:1:h", i), build)
		require.NoError(t, err)
		require.LessOrEqual(t, len(sc.tenantProviders), 3)
	}
}
