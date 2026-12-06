package redis

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"math/big"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
)

func TestConfig_ApplyDefaults(t *testing.T) {
	cfg := Config{}
	cfg.applyDefaults()

	if cfg.Host != "127.0.0.1:6379" {
		t.Errorf("expected default Host 127.0.0.1:6379, got %s", cfg.Host)
	}
	if cfg.Type != zeroredis.NodeType {
		t.Errorf("expected default Type %s, got %s", zeroredis.NodeType, cfg.Type)
	}
	if cfg.PingTimeout != time.Second {
		t.Errorf("expected default PingTimeout 1s, got %v", cfg.PingTimeout)
	}
}

func TestInitRedis_And_GetRedis(t *testing.T) {
	// 重置全局 Redis
	SetRedis(nil)
	t.Cleanup(func() { SetRedis(nil) })

	// 未初始化时 GetRedis 应当报错
	_, err := GetRedis()
	if err == nil {
		t.Fatal("expected error when redis is not initialized, got nil")
	}

	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("failed to start miniredis: %v", err)
	}
	defer mr.Close()

	// 初始化 Redis
	client, err := InitRedis(Config{
		Host: mr.Addr(),
		Type: zeroredis.NodeType,
	})
	if err != nil {
		t.Fatalf("InitRedis failed: %v", err)
	}
	if client == nil {
		t.Fatal("expected non-nil redis client")
	}

	// 再次获取
	got, err := GetRedis()
	if err != nil {
		t.Fatalf("GetRedis failed: %v", err)
	}
	if got == nil {
		t.Fatal("expected non-nil redis client from GetRedis")
	}
}

func TestNewUniversalClient_UninitializedAndSetRedisNil(t *testing.T) {
	SetRedis(nil)
	t.Cleanup(func() { SetRedis(nil) })

	cli, err := NewUniversalClient()
	require.ErrorIs(t, err, ErrRedisNotInitialized)
	require.Nil(t, cli)

	mr := miniredis.RunT(t)
	_, err = InitRedis(Config{Host: mr.Addr(), Type: zeroredis.NodeType})
	require.NoError(t, err)

	cli, err = NewUniversalClient()
	require.NoError(t, err)
	require.NotNil(t, cli)
	require.NoError(t, cli.Close())

	// SetRedis(nil) 应清空全局实例与配置快照
	SetRedis(nil)
	cli, err = NewUniversalClient()
	require.ErrorIs(t, err, ErrRedisNotInitialized)
	require.Nil(t, cli)
}

func TestNewUniversalClient_NodeAndBlockingReadTimeout(t *testing.T) {
	SetRedis(nil)
	t.Cleanup(func() { SetRedis(nil) })

	mr := miniredis.RunT(t)
	mr.RequireAuth("node-secret-pass")

	_, err := InitRedis(Config{
		Host:        mr.Addr(),
		Type:        zeroredis.NodeType,
		Pass:        "node-secret-pass",
		PingTimeout: 50 * time.Millisecond,
	})
	require.NoError(t, err)

	cli, err := NewUniversalClient()
	require.NoError(t, err)
	defer func() { _ = cli.Close() }()

	nodeCli, ok := cli.(*goredis.Client)
	require.True(t, ok, "node 模式应构建 *goredis.Client")
	opts := nodeCli.Options()
	assert.Equal(t, mr.Addr(), opts.Addr)
	assert.Equal(t, "node-secret-pass", opts.Password)
	assert.Nil(t, opts.TLSConfig)
	assert.True(t, opts.ContextTimeoutEnabled)
	assert.GreaterOrEqual(t, opts.ReadTimeout, 10*time.Second, "ReadTimeout 不应被过短的 PingTimeout 覆盖")

	// 验证阻塞时间大于 PingTimeout (50ms) 的 XREAD BLOCK 不会被客户端提前超时断开
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	require.NoError(t, cli.Ping(ctx).Err())
	_, xerr := cli.XRead(ctx, &goredis.XReadArgs{
		Streams: []string{"test:block:stream", "0"},
		Count:   1,
		Block:   120 * time.Millisecond,
	}).Result()
	require.ErrorIs(t, xerr, goredis.Nil)
}

func TestNewUniversalClient_ClusterSingleAndMultiSeed(t *testing.T) {
	SetRedis(nil)
	t.Cleanup(func() { SetRedis(nil) })

	// 1. 多节点逗号分隔（含空白与重复地址）
	SetRedis(&zeroredis.Redis{
		Addr: " 127.0.0.1:7001 , 127.0.0.1:7002, , 127.0.0.1:7001 ",
		Type: zeroredis.ClusterType,
		Pass: "cluster-secret",
	})
	multiCli, err := NewUniversalClient()
	require.NoError(t, err)
	defer func() { _ = multiCli.Close() }()

	clusterCli, ok := multiCli.(*goredis.ClusterClient)
	require.True(t, ok, "cluster 多节点模式应构建 *goredis.ClusterClient")
	assert.Equal(t, []string{"127.0.0.1:7001", "127.0.0.1:7002"}, clusterCli.Options().Addrs)
	assert.Equal(t, "cluster-secret", clusterCli.Options().Password)
	assert.True(t, clusterCli.Options().ContextTimeoutEnabled)

	// 2. 单 Seed 地址的 cluster 模式也必须构建 *goredis.ClusterClient 以保障 MOVED 路由
	SetRedis(&zeroredis.Redis{
		Addr: "127.0.0.1:7003",
		Type: zeroredis.ClusterType,
		Pass: "single-seed-secret",
	})
	singleSeedCli, err := NewUniversalClient()
	require.NoError(t, err)
	defer func() { _ = singleSeedCli.Close() }()

	singleClusterCli, ok := singleSeedCli.(*goredis.ClusterClient)
	require.True(t, ok, "cluster 单 Seed 模式必须构建 *goredis.ClusterClient")
	assert.Equal(t, []string{"127.0.0.1:7003"}, singleClusterCli.Options().Addrs)
	assert.Equal(t, "single-seed-secret", singleClusterCli.Options().Password)

	// 3. 验证 cluster + TLS 配置构建
	tlsClusterCli, err := buildUniversalClient(Config{
		Host: "127.0.0.1:7001,127.0.0.1:7002",
		Type: zeroredis.ClusterType,
		Pass: "cluster-tls-secret",
		TLS:  true,
	})
	require.NoError(t, err)
	defer func() { _ = tlsClusterCli.Close() }()

	tc, ok := tlsClusterCli.(*goredis.ClusterClient)
	require.True(t, ok)
	require.NotNil(t, tc.Options().TLSConfig)
	assert.Equal(t, uint16(tls.VersionTLS12), tc.Options().TLSConfig.MinVersion)
	assert.False(t, tc.Options().TLSConfig.InsecureSkipVerify)
}

func TestNewUniversalClient_TLSNodeFromInitRedis(t *testing.T) {
	SetRedis(nil)
	t.Cleanup(func() { SetRedis(nil) })

	serverTLS := newTestServerTLSConfig(t)
	mr, err := miniredis.RunTLS(serverTLS)
	require.NoError(t, err)
	defer mr.Close()

	_, err = InitRedis(Config{
		Host: mr.Addr(),
		Type: zeroredis.NodeType,
		Pass: "tls-node-secret",
		TLS:  true,
	})
	require.NoError(t, err)

	cli, err := NewUniversalClient()
	require.NoError(t, err)
	defer func() { _ = cli.Close() }()

	nodeCli, ok := cli.(*goredis.Client)
	require.True(t, ok)
	require.NotNil(t, nodeCli.Options().TLSConfig)
	assert.Equal(t, uint16(tls.VersionTLS12), nodeCli.Options().TLSConfig.MinVersion)
	assert.False(t, nodeCli.Options().TLSConfig.InsecureSkipVerify)
	assert.Equal(t, "tls-node-secret", nodeCli.Options().Password)
}

func TestNewUniversalClient_ValidationErrorsNeverLeakPassword(t *testing.T) {
	SetRedis(nil)
	t.Cleanup(func() { SetRedis(nil) })

	const secret = "very-secret-redis-password-12345"

	cases := []struct {
		name string
		rds  *zeroredis.Redis
	}{
		{
			name: "empty cluster addresses",
			rds:  &zeroredis.Redis{Addr: " , , ", Type: zeroredis.ClusterType, Pass: secret},
		},
		{
			name: "empty node address",
			rds:  &zeroredis.Redis{Addr: "   ", Type: zeroredis.NodeType, Pass: secret},
		},
		{
			name: "multiple addresses in node mode",
			rds:  &zeroredis.Redis{Addr: "127.0.0.1:6379,127.0.0.1:6380", Type: zeroredis.NodeType, Pass: secret},
		},
		{
			name: "unsupported type",
			rds:  &zeroredis.Redis{Addr: "127.0.0.1:6379", Type: "sentinel", Pass: secret},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			SetRedis(tc.rds)
			cli, err := NewUniversalClient()
			require.Error(t, err)
			require.Nil(t, cli)
			assert.False(t, strings.Contains(err.Error(), secret), "错误消息严禁包含 Redis 密码")
		})
	}
}

func newTestServerTLSConfig(t *testing.T) *tls.Config {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	tmpl := x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &priv.PublicKey, priv)
	require.NoError(t, err)

	return &tls.Config{
		MinVersion: tls.VersionTLS12,
		Certificates: []tls.Certificate{
			{
				Certificate: [][]byte{der},
				PrivateKey:  priv,
			},
		},
	}
}
