// Package svc 提供网关服务上下文初始化、健康探针与幂等关闭的单元测试。
package svc

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-blade/api/events"
	vpnv1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/mq"
	pkgredis "github.com/go-blade/pkg/redis"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type countingBroker struct {
	closeCalls atomic.Int32
}

func (b *countingBroker) Publish(context.Context, string, any, ...mq.PublishOption) error {
	return nil
}

func (b *countingBroker) Subscribe(string, mq.HandlerFunc, ...mq.SubscribeOption) error {
	return nil
}

func (b *countingBroker) Close(context.Context) error {
	b.closeCalls.Add(1)
	return nil
}

func startTestGRPCListener(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = lis.Close() })

	grpcSrv := pkgrpc.NewServer()
	vpnv1.RegisterVPNServiceServer(grpcSrv, &vpnv1.UnimplementedVPNServiceServer{})
	go func() { _ = grpcSrv.Serve(lis) }()
	t.Cleanup(grpcSrv.Stop)
	return lis.Addr().String()
}

// TestNewServiceContext_ReadinessOnlyTracksCoreAuthUpstreams 验证网关就绪探针仅监控核心认证鉴权上游，不强绑定业务资源服务。
func TestNewServiceContext_ReadinessOnlyTracksCoreAuthUpstreams(t *testing.T) {
	t.Run("core_auth_and_system_registered", func(t *testing.T) {
		authAddr := startTestGRPCListener(t)
		systemAddr := startTestGRPCListener(t)
		disabled := false
		cfg := config.Config{
			Auth: config.AuthConfig{AccessSecret: "gateway-svc-test-secret-key"},
			MQ:   mq.Config{Enabled: &disabled},
			Upstreams: config.UpstreamConfig{
				Auth:   pkgrpc.ClientConfig{Target: authAddr, Timeout: 2000},
				System: pkgrpc.ClientConfig{Target: systemAddr, Timeout: 2000},
			},
		}
		s := NewServiceContext(cfg)
		t.Cleanup(s.Close)

		report, err := s.HealthChecker.Check(context.Background())
		require.NoError(t, err)
		assert.Equal(t, health.StatusUp, report.Status)
		assert.Equal(t, health.StatusUp, report.Components["upstream-auth"])
		assert.Equal(t, health.StatusUp, report.Components["upstream-system"])

		// 关闭连接后，auth 与 system 探针应感知连接处于 Shutdown 状态并报告 DOWN
		s.Close()
		downReport, downErr := s.HealthChecker.Check(context.Background())
		require.Error(t, downErr)
		assert.Equal(t, health.StatusDown, downReport.Status)
		assert.Contains(t, downReport.Components["upstream-auth"], health.StatusDown)
		assert.Contains(t, downReport.Components["upstream-system"], health.StatusDown)
	})

	t.Run("business_resource_upstreams_excluded", func(t *testing.T) {
		addr := startTestGRPCListener(t)
		disabled := false
		cfg := config.Config{
			CommerceTenantID: "000000",
			Auth:             config.AuthConfig{AccessSecret: "gateway-svc-test-secret-key"},
			MQ:               mq.Config{Enabled: &disabled},
			Upstreams: config.UpstreamConfig{
				Desk:     pkgrpc.ClientConfig{Target: addr, Timeout: 2000},
				Resource: pkgrpc.ClientConfig{Target: addr, Timeout: 2000},
				AI:       pkgrpc.ClientConfig{Target: addr, Timeout: 2000},
				Commerce: pkgrpc.ClientConfig{Target: addr, Timeout: 2000},
				VPN:      pkgrpc.ClientConfig{Target: addr, Timeout: 2000},
			},
		}
		s := NewServiceContext(cfg)
		t.Cleanup(s.Close)

		require.NotNil(t, s.DeskClient)
		require.NotNil(t, s.ResourceClient)
		require.NotNil(t, s.AIClient)
		require.NotNil(t, s.CommerceClient)
		require.NotNil(t, s.VPNClient)

		report, err := s.HealthChecker.Check(context.Background())
		require.NoError(t, err)
		assert.Equal(t, health.StatusUp, report.Status)
		for _, excluded := range []string{"upstream-desk", "upstream-resource", "upstream-ai", "upstream-commerce", "upstream-vpn"} {
			_, exists := report.Components[excluded]
			assert.False(t, exists, "%s should not be registered on gateway readiness probe", excluded)
		}

		// 关闭业务资源上游连接不影响网关基础就绪状态
		s.Close()
		afterClose, afterErr := s.HealthChecker.Check(context.Background())
		require.NoError(t, afterErr)
		assert.Equal(t, health.StatusUp, afterClose.Status)
	})

	t.Run("invalid_vpn_target_does_not_degrade_readiness", func(t *testing.T) {
		disabled := false
		cfg := config.Config{
			Auth: config.AuthConfig{AccessSecret: "gateway-svc-test-secret-key"},
			MQ:   mq.Config{Enabled: &disabled},
			Upstreams: config.UpstreamConfig{
				VPN: pkgrpc.ClientConfig{
					Target: "passthrough://\x00invalid",
				},
			},
		}
		s := NewServiceContext(cfg)
		t.Cleanup(s.Close)

		assert.Nil(t, s.VPNClient)
		report, err := s.HealthChecker.Check(context.Background())
		require.NoError(t, err)
		assert.Equal(t, health.StatusUp, report.Status)
		_, exists := report.Components["upstream-vpn"]
		assert.False(t, exists)
	})
}

// TestServiceContext_CloseIdempotent 验证重复调用 ServiceContext.Close 仅执行一次底层资源释放。
func TestServiceContext_CloseIdempotent(t *testing.T) {
	broker := &countingBroker{}
	cfg := config.Config{
		Auth: config.AuthConfig{AccessSecret: "gateway-svc-test-secret-key"},
	}
	s := NewServiceContext(cfg, broker)

	s.Close()
	s.Close()
	s.Close()

	assert.Equal(t, int32(1), broker.closeCalls.Load(), "ServiceContext.Close must be idempotent")

	var nilCtx *ServiceContext
	assert.NotPanics(t, func() {
		nilCtx.Close()
	})
}

func TestServiceContext_PermAndUserIdentityCacheConfigAndEpochInvalidation(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	// 1. MQ 关闭时 PermCache 与 UserIdentityCache 均为 nil
	disabled := false
	noMQCfg := config.Config{
		Auth: config.AuthConfig{AccessSecret: "gateway-svc-test-secret-key"},
		MQ:   mq.Config{Enabled: &disabled},
	}
	noMQCtx := NewServiceContext(noMQCfg)
	t.Cleanup(noMQCtx.Close)
	assert.Nil(t, noMQCtx.PermCache)
	assert.Nil(t, noMQCtx.UserIdentityCache)

	// 2. MQ 开启时配置纯 L2 + GlobalEpoch，并通过 Miniredis 验证 RBAC 事件精准/租户/全域失效
	mr := miniredis.RunT(t)
	_, err := pkgredis.InitRedis(pkgredis.Config{Host: mr.Addr(), Type: "node"})
	require.NoError(t, err)

	broker := mq.NewMemoryBroker(mq.Config{Driver: mq.DriverMemory, ServiceName: "svc-cache-test"})
	t.Cleanup(func() { _ = broker.Close(context.Background()) })

	cfg := config.Config{
		Auth: config.AuthConfig{AccessSecret: "gateway-svc-test-secret-key"},
	}
	s := NewServiceContext(cfg, broker)
	t.Cleanup(s.Close)

	require.NotNil(t, s.PermCache)
	assert.True(t, s.PermCache.DisableLocalMemory)
	assert.Equal(t, time.Duration(0), s.PermCache.LocalL1TTL)
	assert.Equal(t, "gateway", s.PermCache.Service)
	assert.Equal(t, "perm", s.PermCache.Domain)
	assert.True(t, s.PermCache.EnableGlobalEpoch)
	assert.Equal(t, 5*time.Minute, s.PermCache.DefaultTTL)
	assert.Equal(t, 64*1024, s.PermCache.MaxValueBytes)
	assert.True(t, s.PermCache.NegativeTTL < 0)

	require.NotNil(t, s.UserIdentityCache)
	assert.True(t, s.UserIdentityCache.DisableLocalMemory)
	assert.Equal(t, time.Duration(0), s.UserIdentityCache.LocalL1TTL)
	assert.Equal(t, "gateway", s.UserIdentityCache.Service)
	assert.Equal(t, "user_id", s.UserIdentityCache.Domain)
	assert.True(t, s.UserIdentityCache.EnableGlobalEpoch)
	assert.Equal(t, 45*time.Second, s.UserIdentityCache.DefaultTTL)
	assert.Equal(t, 15*time.Second, s.UserIdentityCache.NegativeTTL)
	assert.Equal(t, 4*1024, s.UserIdentityCache.MaxValueBytes)

	ctx := context.Background()
	seedCaches := func() {
		_, err := s.PermCache.GetOrLoadInScope(ctx, "100001", "10:20", time.Minute, func(context.Context) ([]string, error) {
			return []string{"user:list"}, nil
		})
		require.NoError(t, err)
		_, err = s.PermCache.GetOrLoadInScope(ctx, "000000", "1:1", time.Minute, func(context.Context) ([]string, error) {
			return []string{"*"}, nil
		})
		require.NoError(t, err)
		_, err = s.UserIdentityCache.GetOrLoadInScopeWithGeneration(ctx, "100001", "10", time.Minute, func(context.Context) (UserIdentitySnapshot, error) {
			return UserIdentitySnapshot{ID: 10, TenantID: "100001", Status: 1}, nil
		})
		require.NoError(t, err)
		_, err = s.UserIdentityCache.GetOrLoadInScopeWithGeneration(ctx, "100001", "11", time.Minute, func(context.Context) (UserIdentitySnapshot, error) {
			return UserIdentitySnapshot{ID: 11, TenantID: "100001", Status: 1}, nil
		})
		require.NoError(t, err)
		_, err = s.UserIdentityCache.GetOrLoadInScopeWithGeneration(ctx, "000000", "1", time.Minute, func(context.Context) (UserIdentitySnapshot, error) {
			return UserIdentitySnapshot{ID: 1, TenantID: "000000", Status: 1}, nil
		})
		require.NoError(t, err)
	}

	// 2a. save_user 影响 UserIDs=[10] (<=20)：仅失效用户 10 的 UserIdentityCache，用户 11 保留；PermCache 失效租户 100001
	seedCaches()
	require.NoError(t, broker.Publish(ctx, events.TopicRBACChanged, events.RBACChangedEvent{
		TenantID: "100001",
		Action:   "save_user",
		UserIDs:  []int64{10},
	}))
	require.Eventually(t, func() bool {
		_, hit10, _ := s.UserIdentityCache.GetInScope(ctx, "100001", "10")
		_, hitPerm, _ := s.PermCache.GetInScope(ctx, "100001", "10:20")
		return !hit10 && !hitPerm
	}, 2*time.Second, 10*time.Millisecond)
	_, hit11, err := s.UserIdentityCache.GetInScope(ctx, "100001", "11")
	require.NoError(t, err)
	assert.True(t, hit11, "单用户 save_user 不得误失效同租户其他用户的身份缓存")
	_, hitOtherPerm, err := s.PermCache.GetInScope(ctx, "000000", "1:1")
	require.NoError(t, err)
	assert.True(t, hitOtherPerm, "租户 100001 变更不得影响租户 000000 权限缓存")

	// 2b. reset_password UserIDs>20 退化为租户级 InvalidateScope
	seedCaches()
	manyIDs := make([]int64, 21)
	for i := range manyIDs {
		manyIDs[i] = int64(100 + i)
	}
	require.NoError(t, broker.Publish(ctx, events.TopicRBACChanged, events.RBACChangedEvent{
		TenantID: "100001",
		Action:   "reset_password",
		UserIDs:  manyIDs,
	}))
	require.Eventually(t, func() bool {
		_, hit10, _ := s.UserIdentityCache.GetInScope(ctx, "100001", "10")
		_, hit11, _ := s.UserIdentityCache.GetInScope(ctx, "100001", "11")
		return !hit10 && !hit11
	}, 2*time.Second, 10*time.Millisecond)
	_, hitOtherID, err := s.UserIdentityCache.GetInScope(ctx, "000000", "1")
	require.NoError(t, err)
	assert.True(t, hitOtherID)

	// 2c. TenantID=="" 全域失效 (InvalidateAll)
	require.NoError(t, broker.Publish(ctx, events.TopicRBACChanged, events.RBACChangedEvent{
		TenantID: "",
		Action:   "delete_menus",
	}))
	require.Eventually(t, func() bool {
		_, hitPerm, _ := s.PermCache.GetInScope(ctx, "000000", "1:1")
		_, hitID, _ := s.UserIdentityCache.GetInScope(ctx, "000000", "1")
		return !hitPerm && !hitID
	}, 2*time.Second, 10*time.Millisecond)
}
