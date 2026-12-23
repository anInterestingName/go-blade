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
	"github.com/go-blade/pkg/cache"
	"github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/mq"
	pkgredis "github.com/go-blade/pkg/redis"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/sse"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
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

func TestServiceContext_RealtimeSubscribersIsolationAndKick(t *testing.T) {
	broker := mq.NewMemoryBroker(mq.Config{Driver: mq.DriverMemory, ServiceName: "svc-realtime-test"})
	t.Cleanup(func() { _ = broker.Close(context.Background()) })

	cfg := config.Config{Auth: config.AuthConfig{AccessSecret: "gateway-svc-realtime-secret-key"}}
	s := NewServiceContext(cfg, broker)
	t.Cleanup(s.Close)
	require.NotNil(t, s.SSEHub)

	t1Ctx := tenant.WithTenant(context.Background(), "100001")
	t2Ctx := tenant.WithTenant(context.Background(), "200002")

	// 1. payment.updated 严格单播给 BuyerID，且校验 ev.TenantID == msg.TenantID
	buyer, unregBuyer := s.SSEHub.RegisterWithSession("100001", 10, "s-buyer")
	defer unregBuyer()
	peer, unregPeer := s.SSEHub.RegisterWithSession("100001", 11, "s-peer")
	defer unregPeer()
	otherTenant, unregOther := s.SSEHub.RegisterWithSession("200002", 10, "s-other")
	defer unregOther()

	// 租户不一致的消息必须被丢弃
	require.NoError(t, broker.Publish(t2Ctx, events.TopicPaymentUpdated, events.PaymentUpdatedEvent{
		TenantID: "100001",
		BuyerID:  10,
		BizType:  "RECHARGE",
		BizID:    501,
		State:    "PAID",
	}))
	time.Sleep(30 * time.Millisecond)
	assert.Empty(t, buyer.Events)

	require.NoError(t, broker.Publish(t1Ctx, events.TopicPaymentUpdated, events.PaymentUpdatedEvent{
		TenantID:    "100001",
		BuyerID:     10,
		BizType:     "RECHARGE",
		BizID:       501,
		State:       "CREDITED",
		CreditState: "CREDITED",
		UpdatedAt:   "2026-12-23T03:00:00Z",
	}))
	select {
	case ev := <-buyer.Events:
		assert.Equal(t, "payment.updated", ev.Event)
		assert.Contains(t, string(ev.Format()), `"biz_id":"501"`)
	case <-time.After(time.Second):
		t.Fatal("buyer should receive payment.updated")
	}
	assert.Empty(t, peer.Events)
	assert.Empty(t, otherTenant.Events)

	// 2. notice.deleted 按租户广播且防跨租户伪造
	require.NoError(t, broker.Publish(t2Ctx, events.TopicNoticeDeleted, events.NoticeDeletedEvent{
		TenantID:  "100001",
		NoticeIDs: []events.ID{901},
	}))
	time.Sleep(30 * time.Millisecond)
	assert.Empty(t, buyer.Events)

	require.NoError(t, broker.Publish(t1Ctx, events.TopicNoticeDeleted, events.NoticeDeletedEvent{
		TenantID:  "100001",
		NoticeIDs: []events.ID{901, 902},
		DeletedAt: "2026-12-23T03:01:00Z",
	}))
	for _, c := range []*struct{ ch <-chan sse.Event }{{buyer.Events}, {peer.Events}} {
		select {
		case ev := <-c.ch:
			assert.Equal(t, "notice.deleted", ev.Event)
			assert.Contains(t, string(ev.Format()), `"901"`)
		case <-time.After(time.Second):
			t.Fatal("tenant client should receive notice.deleted")
		}
	}
	assert.Empty(t, otherTenant.Events)

	// 3. inbox.message 与 inbox.resolved 携带各接收人 sync_seq
	require.NoError(t, broker.Publish(t1Ctx, events.TopicInboxPushed, events.InboxPushedEvent{
		TenantID: "100001",
		Title:    "新待办",
		Recipients: []events.InboxPushedRecipient{
			{ID: 700, RecipientUserID: 10, SyncSeq: 12},
		},
	}))
	select {
	case ev := <-buyer.Events:
		assert.Equal(t, "inbox.message", ev.Event)
		assert.Contains(t, string(ev.Format()), `"sync_seq":12`)
	case <-time.After(time.Second):
		t.Fatal("buyer should receive inbox.message with sync_seq")
	}
	assert.Empty(t, peer.Events)

	require.NoError(t, broker.Publish(t1Ctx, events.TopicInboxResolved, events.InboxResolvedEvent{
		TenantID:        "100001",
		BizType:         "PAYMENT_REFUND",
		BizID:           800,
		AffectedUserIDs: []events.ID{10, 11},
		SyncSeqs:        map[int64]int64{10: 13, 11: 14},
	}))
	select {
	case ev := <-buyer.Events:
		assert.Equal(t, "inbox.resolved", ev.Event)
		assert.Contains(t, string(ev.Format()), `"sync_seq":13`)
	case <-time.After(time.Second):
		t.Fatal("buyer should receive inbox.resolved with sync_seq=13")
	}
	select {
	case ev := <-peer.Events:
		assert.Equal(t, "inbox.resolved", ev.Event)
		assert.Contains(t, string(ev.Format()), `"sync_seq":14`)
	case <-time.After(time.Second):
		t.Fatal("peer should receive inbox.resolved with sync_seq=14")
	}

	// 4. TopicSessionRevoked 精准踢线
	require.NoError(t, broker.Publish(t1Ctx, events.TopicSessionRevoked, events.SessionRevokedEvent{
		TenantID:  "100001",
		UserID:    10,
		SessionID: "s-buyer",
		Reason:    "logout",
	}))
	require.Eventually(t, func() bool {
		select {
		case <-buyer.Done:
			return true
		default:
			return false
		}
	}, time.Second, 5*time.Millisecond)
	select {
	case <-peer.Done:
		t.Fatal("peer must remain connected when buyer session is revoked")
	default:
	}

	// 5. TopicRBACChanged 独立踢线订阅者：save_user 不踢线，delete_users / reset_password / user_disabled 踢线
	require.NoError(t, broker.Publish(t1Ctx, events.TopicRBACChanged, events.RBACChangedEvent{
		TenantID: "100001",
		Action:   "save_user",
		UserIDs:  []int64{11},
	}))
	time.Sleep(30 * time.Millisecond)
	select {
	case <-peer.Done:
		t.Fatal("ordinary save_user must not kick SSE connection")
	default:
	}

	require.NoError(t, broker.Publish(t1Ctx, events.TopicRBACChanged, events.RBACChangedEvent{
		TenantID: "100001",
		Action:   "user_disabled",
		UserIDs:  []int64{11},
	}))
	require.Eventually(t, func() bool {
		select {
		case <-peer.Done:
			return true
		default:
			return false
		}
	}, time.Second, 5*time.Millisecond)

	// 跨租户不受影响
	select {
	case <-otherTenant.Done:
		t.Fatal("otherTenant must remain connected")
	default:
	}

	// 6. password_changed 踢线与 user_disabled/password_changed 单用户精准缓存失效验证
	peerReconn, unregPeerReconn := s.SSEHub.RegisterWithSession("100001", 11, "s-peer-2")
	defer unregPeerReconn()
	require.NoError(t, broker.Publish(t1Ctx, events.TopicRBACChanged, events.RBACChangedEvent{
		TenantID: "100001",
		Action:   "password_changed",
		UserIDs:  []int64{11},
	}))
	require.Eventually(t, func() bool {
		select {
		case <-peerReconn.Done:
			return true
		default:
			return false
		}
	}, time.Second, 5*time.Millisecond)
	select {
	case ev := <-peerReconn.Events:
		assert.Equal(t, "session.revoked", ev.Event)
		assert.Contains(t, string(ev.Format()), `"reason":"password_changed"`)
	default:
		t.Fatal("expected session.revoked frame on password_changed")
	}
}

func TestInvalidateUserIdentityByEvent_TargetedForDisabledAndPasswordChanged(t *testing.T) {
	mr, err := miniredis.Run()
	require.NoError(t, err)
	defer mr.Close()
	rds := zeroredis.MustNewRedis(zeroredis.RedisConf{Host: mr.Addr(), Type: zeroredis.NodeType})
	pkgredis.SetRedis(rds)
	defer pkgredis.SetRedis(nil)

	idCache := cache.NewCache[UserIdentitySnapshot](cache.Options{
		Service:            "gateway",
		Domain:             "user_id_test",
		Namespace:          "gateway:user_id_test",
		EnableGlobalEpoch:  true,
		DefaultTTL:         time.Minute,
		NegativeTTL:        -1,
		MaxValueBytes:      4 * 1024,
		LocalL1TTL:         0,
		DisableLocalMemory: true,
		Remote:             rds,
	})
	sc := &ServiceContext{UserIdentityCache: idCache}
	ctx := t.Context()

	_, err = idCache.GetOrLoadInScopeWithGeneration(ctx, "t1", "101", time.Minute, func(context.Context) (UserIdentitySnapshot, error) {
		return UserIdentitySnapshot{ID: 101, TenantID: "t1", Status: 1}, nil
	})
	require.NoError(t, err)
	_, err = idCache.GetOrLoadInScopeWithGeneration(ctx, "t1", "102", time.Minute, func(context.Context) (UserIdentitySnapshot, error) {
		return UserIdentitySnapshot{ID: 102, TenantID: "t1", Status: 1}, nil
	})
	require.NoError(t, err)

	// user_disabled 与 password_changed 应仅失效目标用户 101，保留无关用户 102 缓存。
	for _, action := range []string{"user_disabled", "password_changed"} {
		require.NoError(t, sc.invalidateUserIdentityByEvent(ctx, "t1", events.RBACChangedEvent{
			TenantID: "t1",
			Action:   action,
			UserIDs:  []int64{101},
		}))
		var reloaded101, reloaded102 bool
		_, err = idCache.GetOrLoadInScopeWithGeneration(ctx, "t1", "101", time.Minute, func(context.Context) (UserIdentitySnapshot, error) {
			reloaded101 = true
			return UserIdentitySnapshot{ID: 101, TenantID: "t1", Status: 1}, nil
		})
		require.NoError(t, err)
		_, err = idCache.GetOrLoadInScopeWithGeneration(ctx, "t1", "102", time.Minute, func(context.Context) (UserIdentitySnapshot, error) {
			reloaded102 = true
			return UserIdentitySnapshot{ID: 102, TenantID: "t1", Status: 1}, nil
		})
		require.NoError(t, err)
		assert.True(t, reloaded101, "action %s must invalidate target user 101", action)
		assert.False(t, reloaded102, "action %s must NOT invalidate unrelated user 102", action)
	}
}
