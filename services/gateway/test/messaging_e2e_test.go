package test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-blade/api/events"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/pkg/mq"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/sse"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
)

func registerAllMessagingSubscribers(s *svc.ServiceContext) {
	s.RegisterRBACSessionKickSubscriber()
	s.RegisterSessionRevokedSubscriber()
	s.RegisterNoticeRealtimePushSubscriber()
	s.RegisterInboxRealtimePushSubscriber()
	s.RegisterPaymentRealtimePushSubscriber()
}

func runMultiReplicaMessagingScenario(t *testing.T, publishBroker, brokerA, brokerB mq.Broker) {
	t.Helper()

	colA := metrics.NewCollector()
	colB := metrics.NewCollector()
	hubA := sse.NewHub(sse.WithServiceName("gateway-a"), sse.WithMetricsCollector(colA), sse.WithHeartbeatInterval(time.Hour))
	hubB := sse.NewHub(sse.WithServiceName("gateway-b"), sse.WithMetricsCollector(colB), sse.WithHeartbeatInterval(time.Hour))

	ctxA := &svc.ServiceContext{MQBroker: brokerA, SSEHub: hubA}
	ctxB := &svc.ServiceContext{MQBroker: brokerB, SSEHub: hubB}
	registerAllMessagingSubscribers(ctxA)
	registerAllMessagingSubscribers(ctxB)

	// 等待广播订阅者在 Redis Streams 完成消费组初始化。
	time.Sleep(150 * time.Millisecond)

	// 1. 建立跨副本连接：
	// - buyer701（租户 000000，会话 sess-1）：同时挂在副本 A 与副本 B
	// - other702（租户 000000，会话 sess-2）：挂在副本 B（验证单播隔离）
	// - cross701（租户 999999，会话 sess-x）：挂在副本 B（验证租户隔离）
	cBuyerA, uBuyerA := hubA.RegisterWithSession("000000", 701, "sess-1")
	defer uBuyerA()
	cBuyerB, uBuyerB := hubB.RegisterWithSession("000000", 701, "sess-1")
	defer uBuyerB()
	cOtherB, uOtherB := hubB.RegisterWithSession("000000", 702, "sess-2")
	defer uOtherB()
	cCrossB, uCrossB := hubB.RegisterWithSession("999999", 701, "sess-x")
	defer uCrossB()

	pubCtx0 := tenant.WithTenant(context.Background(), "000000")

	// 2. payment.updated 严格买家单播（同租户其他用户与其他租户同 ID 均收不到）。
	payEv := events.PaymentUpdatedEvent{
		TenantID:    "000000",
		BuyerID:     701,
		BizType:     "DIRECT_PURCHASE",
		BizID:       123456789,
		State:       "COMPLETED",
		CreditState: "CREDITED",
		OrderID:     987654321,
		UpdatedAt:   time.Now().UTC().Format(time.RFC3339Nano),
	}
	require.NoError(t, publishBroker.Publish(pubCtx0, events.TopicPaymentUpdated, payEv, mq.WithKey("000000")))

	waitEvent := func(ch <-chan sse.Event, want string) sse.Event {
		t.Helper()
		deadline := time.After(4 * time.Second)
		for {
			select {
			case ev, ok := <-ch:
				require.True(t, ok, "channel closed before receiving %s", want)
				if ev.Event == want {
					return ev
				}
			case <-deadline:
				t.Fatalf("timed out waiting for SSE event %s", want)
			}
		}
	}
	gotPayA := waitEvent(cBuyerA.Events, "payment.updated")
	gotPayB := waitEvent(cBuyerB.Events, "payment.updated")
	rawA, _ := json.Marshal(gotPayA.Data)
	rawB, _ := json.Marshal(gotPayB.Data)
	require.Contains(t, string(rawA), "COMPLETED")
	require.Contains(t, string(rawB), "COMPLETED")

	// 3. notice.deleted 租户广播（跨租户收不到）。
	delEv := events.NoticeDeletedEvent{
		TenantID:  "000000",
		NoticeIDs: []events.ID{555},
		DeletedAt: time.Now().UTC().Format(time.RFC3339Nano),
	}
	require.NoError(t, publishBroker.Publish(pubCtx0, events.TopicNoticeDeleted, delEv, mq.WithKey("000000")))
	waitEvent(cBuyerA.Events, "notice.deleted")
	waitEvent(cBuyerB.Events, "notice.deleted")
	waitEvent(cOtherB.Events, "notice.deleted")

	// 4. inbox.message 与 inbox.resolved 携带 per-user sync_seq 且严格单播。
	pushEv := events.InboxPushedEvent{
		TenantID:     "000000",
		EventType:    "PAYMENT_REFUND_RESULT",
		BizType:      "PAYMENT_REFUND",
		BizID:        888,
		Title:        "退款结果",
		Summary:      "已通过",
		ActionStatus: "INFO",
		CreateTime:   time.Now().UTC().Format(time.RFC3339Nano),
		Recipients: []events.InboxPushedRecipient{
			{ID: 1, RecipientUserID: 701, SyncSeq: 41},
		},
	}
	require.NoError(t, publishBroker.Publish(pubCtx0, events.TopicInboxPushed, pushEv, mq.WithKey("000000")))
	gotPushB := waitEvent(cBuyerB.Events, "inbox.message")
	rawPush, _ := json.Marshal(gotPushB.Data)
	require.Contains(t, string(rawPush), `"sync_seq":41`)

	resEv := events.InboxResolvedEvent{
		TenantID:        "000000",
		BizType:         "PAYMENT_REFUND",
		BizID:           888,
		HandledBy:       1,
		HandledByName:   "管理员",
		HandledAt:       time.Now().UTC().Format(time.RFC3339Nano),
		HandleResult:    "APPROVED",
		AffectedUserIDs: []events.ID{701},
		SyncSeqs:        map[int64]int64{701: 42},
	}
	require.NoError(t, publishBroker.Publish(pubCtx0, events.TopicInboxResolved, resEv, mq.WithKey("000000")))
	gotResB := waitEvent(cBuyerB.Events, "inbox.resolved")
	rawRes, _ := json.Marshal(gotResB.Data)
	require.Contains(t, string(rawRes), `"sync_seq":42`)

	// 验证同租户未命中用户 702 未收到 payment.updated/inbox.message/inbox.resolved，且跨租户 999999 未收到任何事件。
	select {
	case unexpected := <-cOtherB.Events:
		t.Fatalf("user 702 unexpectedly received SSE event: %+v", unexpected)
	case <-time.After(150 * time.Millisecond):
	}
	select {
	case unexpected := <-cCrossB.Events:
		t.Fatalf("tenant 999999 unexpectedly received SSE event: %+v", unexpected)
	case <-time.After(150 * time.Millisecond):
	}

	// 5. 跨租户伪造 session.revoked 必须被丢弃，不得误踢租户 000000 用户。
	forgedCtx := tenant.WithTenant(context.Background(), "999999")
	require.NoError(t, publishBroker.Publish(forgedCtx, events.TopicSessionRevoked, events.SessionRevokedEvent{
		TenantID:  "000000",
		UserID:    701,
		SessionID: "sess-1",
		Reason:    "forged",
		RevokedAt: time.Now().UTC().Format(time.RFC3339Nano),
	}, mq.WithKey("999999")))
	select {
	case <-cBuyerA.Done:
		t.Fatal("forged cross-tenant session.revoked disconnected valid session")
	case <-time.After(150 * time.Millisecond):
	}

	// 6. 合法 session.revoked 跨副本同时踢断 A 与 B 上的 sess-1，不影响 sess-2。
	require.NoError(t, publishBroker.Publish(pubCtx0, events.TopicSessionRevoked, events.SessionRevokedEvent{
		TenantID:  "000000",
		UserID:    701,
		SessionID: "sess-1",
		Reason:    "logout",
		RevokedAt: time.Now().UTC().Format(time.RFC3339Nano),
	}, mq.WithKey("000000")))
	waitEvent(cBuyerA.Events, "session.revoked")
	waitEvent(cBuyerB.Events, "session.revoked")
	select {
	case <-cBuyerA.Done:
	case <-time.After(2 * time.Second):
		t.Fatal("replica A session was not closed after session.revoked")
	}
	select {
	case <-cBuyerB.Done:
	case <-time.After(2 * time.Second):
		t.Fatal("replica B session was not closed after session.revoked")
	}

	// 7. RBAC user_disabled 踢断剩余在线用户，普通 save_user 不误踢。
	require.NoError(t, publishBroker.Publish(pubCtx0, events.TopicRBACChanged, events.RBACChangedEvent{
		TenantID: "000000",
		Action:   "save_user",
		UserIDs:  []int64{702},
	}, mq.WithKey("000000")))
	select {
	case <-cOtherB.Done:
		t.Fatal("ordinary save_user must not kick online user")
	case <-time.After(150 * time.Millisecond):
	}
	require.NoError(t, publishBroker.Publish(pubCtx0, events.TopicRBACChanged, events.RBACChangedEvent{
		TenantID: "000000",
		Action:   "user_disabled",
		UserIDs:  []int64{702},
	}, mq.WithKey("000000")))
	waitEvent(cOtherB.Events, "session.revoked")
	select {
	case <-cOtherB.Done:
	case <-time.After(2 * time.Second):
		t.Fatal("replica B user 702 was not closed after user_disabled")
	}
}

func TestMessagingMultiReplica_MemoryBroker(t *testing.T) {
	broker := mq.NewMemoryBroker(mq.Config{Driver: mq.DriverMemory})
	defer func() { _ = broker.Close(context.Background()) }()
	runMultiReplicaMessagingScenario(t, broker, broker, broker)
}

func TestMessagingMultiReplica_RedisStreams(t *testing.T) {
	redisAddr := os.Getenv("BLADE_TEST_REDIS_ADDR")
	redisPass := os.Getenv("BLADE_TEST_REDIS_PASS")
	if redisAddr == "" {
		mr := miniredis.RunT(t)
		redisAddr = mr.Addr()
		redisPass = ""
	}

	prevRedis, _ := pkgredis.GetRedis()
	t.Cleanup(func() { pkgredis.SetRedis(prevRedis) })

	_, initErr := pkgredis.InitRedis(pkgredis.Config{
		Host: redisAddr,
		Type: zeroredis.NodeType,
		Pass: redisPass,
	})
	require.NoError(t, initErr)

	runSuffix := fmt.Sprintf("%d", time.Now().UnixNano())
	newBroker := func(service string) mq.Broker {
		b, bErr := mq.NewRedisStreamBroker(mq.Config{
			Driver:            mq.DriverRedis,
			ServiceName:       service + "-" + runSuffix,
			BlockTimeout:      50 * time.Millisecond,
			DelayPollInterval: time.Hour,
		})
		require.NoError(t, bErr)
		t.Cleanup(func() { _ = b.Close(context.Background()) })
		return b
	}

	brokerA := newBroker("gw-replica-a")
	brokerB := newBroker("gw-replica-b")
	runMultiReplicaMessagingScenario(t, brokerA, brokerA, brokerB)
}
