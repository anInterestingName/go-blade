// Package svc 验证 S3/MinIO 单轨启动策略、主密钥 Fail-Closed 与租户缓存管理。
package svc

import (
	"fmt"
	"testing"

	"github.com/go-blade/pkg/crypto"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/oss"
	"github.com/go-blade/pkg/oss/osstest"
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
	c := config.Config{}
	c.Mode = "prod"
	c.MQ.Enabled = &enabled
	require.Panics(t, func() { NewServiceContext(c) })
}

// TestEmptyDefaultStorageAllowed 验证未配置默认 OSS（Driver 与 Endpoint 均为空）时允许 DefaultProvider 为 nil，交由租户后台配置启用。
func TestEmptyDefaultStorageAllowed(t *testing.T) {
	enabled := false
	c := config.Config{
		CryptoMasterKey: "test-resource-crypto-master-key",
		OSS: oss.Config{
			AllowPrivateEndpoint: true,
		},
	}
	c.MQ.Enabled = &enabled
	sc := NewServiceContext(c)
	require.Nil(t, sc.DefaultProvider)
}

// TestInvalidDefaultStorageDoesNotFallback 验证非法或已移除驱动（local/memory）及不完整 S3 配置在启动期 Fail-Fast。
func TestInvalidDefaultStorageDoesNotFallback(t *testing.T) {
	enabled := false
	for _, tc := range []struct {
		name string
		oss  oss.Config
	}{
		{name: "unknown driver", oss: oss.Config{Driver: "invalid-storage-driver"}},
		{name: "removed local driver", oss: oss.Config{Driver: "local"}},
		{name: "removed memory driver", oss: oss.Config{Driver: "memory"}},
		{name: "endpoint without driver", oss: oss.Config{Endpoint: "https://oss.example.com"}},
		{name: "minio missing endpoint and credentials", oss: oss.Config{Driver: oss.DriverMinIO}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := config.Config{
				CryptoMasterKey: "test-resource-crypto-master-key",
				OSS:             tc.oss,
			}
			c.MQ.Enabled = &enabled
			require.Panics(t, func() { NewServiceContext(c) })
		})
	}
}

// TestValidS3DefaultStorageInitialized 验证合法 S3/MinIO 默认配置正常初始化为具备完整直传与探测能力的 Provider。
func TestValidS3DefaultStorageInitialized(t *testing.T) {
	mockS3 := osstest.NewMockS3Server()
	t.Cleanup(mockS3.Close)

	enabled := false
	c := config.Config{
		CryptoMasterKey: "test-resource-crypto-master-key",
		OSS:             mockS3.Config("blade"),
	}
	c.MQ.Enabled = &enabled
	sc := NewServiceContext(c)
	require.NotNil(t, sc.DefaultProvider)
	_, okDirect := sc.DefaultProvider.(oss.DirectPresigner)
	_, okStat := sc.DefaultProvider.(oss.ObjectStatter)
	_, okHead := sc.DefaultProvider.(oss.ObjectHeadReader)
	require.True(t, okDirect)
	require.True(t, okStat)
	require.True(t, okHead)
}

// TestTenantProviderCache_PrefixInvalidationAndCap 验证按租户前缀清理缓存及容量上限淘汰行为。
func TestTenantProviderCache_PrefixInvalidationAndCap(t *testing.T) {
	mockS3 := osstest.NewMockS3Server()
	t.Cleanup(mockS3.Close)

	enabled := false
	c := config.Config{
		CryptoMasterKey: "test-resource-crypto-master-key",
		OSS:             mockS3.Config("blade"),
	}
	c.MQ.Enabled = &enabled
	sc := NewServiceContext(c, mq.NewMemoryBroker(mq.Config{}))
	sc.maxTenantProviders = 3

	build := func() (oss.Provider, error) {
		return mockS3.Provider("blade")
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
