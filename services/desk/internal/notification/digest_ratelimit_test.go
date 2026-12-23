package notification

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/glebarez/sqlite"
	mailv1 "github.com/go-blade/api/proto/mail/v1"
	notificationv1 "github.com/go-blade/api/proto/notification/v1"
	pkgmail "github.com/go-blade/pkg/mail"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/desk/internal/model"
	"github.com/go-blade/services/desk/internal/svc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"gorm.io/gorm"
)

func setupDigestTestDB(t *testing.T) (*NotificationServer, *gorm.DB) {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "digest_ratelimit.db")), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	// SQLite 单连接避免并发写锁噪音，仍验证逻辑重试与无双桶。
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.AutoMigrate(
		&model.InboxItem{},
		&model.NotificationPreference{},
		&model.NotifUserState{},
		&model.NotifEventRecord{},
		&model.NotifTemplate{},
		&model.NotifDelivery{},
		&model.NotifDigestBucket{},
	))
	return NewNotificationServer(&svc.ServiceContext{DB: db}), db
}

func TestRateLimiter_RedisSlidingWindowAndMemoryFallbackAndMandatoryBypass(t *testing.T) {
	mr := miniredis.RunT(t)
	rds := zeroredis.MustNewRedis(zeroredis.RedisConf{Host: mr.Addr(), Type: zeroredis.NodeType})

	now := time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		defer mu.Unlock()
		now = now.Add(d)
	}

	rl := NewRateLimiter(
		WithRateLimitRedis(func() (*zeroredis.Redis, error) { return rds, nil }),
		WithRateLimitClock(clock),
		WithRateLimitPolicy(ChannelEmail, RateLimitPolicy{Limit: 3, Window: time.Hour}),
	)

	ctx := t.Context()
	// 前 3 次放行，第 4 次拦截
	assert.True(t, rl.Allow(ctx, "100001", ChannelEmail, 10, EventCommerceRefundPending))
	assert.True(t, rl.Allow(ctx, "100001", ChannelEmail, 10, EventCommerceRefundPending))
	assert.True(t, rl.Allow(ctx, "100001", ChannelEmail, 10, EventCommerceRefundPending))
	assert.False(t, rl.Allow(ctx, "100001", ChannelEmail, 10, EventCommerceRefundPending))

	// 不同用户 / 租户互不干扰
	assert.True(t, rl.Allow(ctx, "100001", ChannelEmail, 11, EventCommerceRefundPending))
	assert.True(t, rl.Allow(ctx, "100002", ChannelEmail, 10, EventCommerceRefundPending))

	// 强触达 mandatory 事件永不被频控抑制
	for i := 0; i < 5; i++ {
		assert.True(t, rl.Allow(ctx, "100001", ChannelEmail, 10, EventCommerceRefundResult))
	}

	// 滑动窗口超过 1h 后恢复放行
	advance(time.Hour + time.Second)
	assert.True(t, rl.Allow(ctx, "100001", ChannelEmail, 10, EventCommerceRefundPending))

	// 无 Redis 兜底有界内存模式
	memRL := NewRateLimiter(
		WithRateLimitRedis(func() (*zeroredis.Redis, error) { return nil, fmt.Errorf("redis down") }),
		WithRateLimitClock(clock),
		WithRateLimitPolicy(ChannelEmail, RateLimitPolicy{Limit: 2, Window: time.Minute}),
		WithRateLimitMaxFallbackKeys(2),
	)
	assert.True(t, memRL.Allow(ctx, "t1", ChannelEmail, 1, EventCommerceRefundPending))
	assert.True(t, memRL.Allow(ctx, "t1", ChannelEmail, 1, EventCommerceRefundPending))
	assert.False(t, memRL.Allow(ctx, "t1", ChannelEmail, 1, EventCommerceRefundPending))
	// 触发淘汰上限保持内存有界
	assert.True(t, memRL.Allow(ctx, "t1", ChannelEmail, 2, EventCommerceRefundPending))
	assert.True(t, memRL.Allow(ctx, "t1", ChannelEmail, 3, EventCommerceRefundPending))
}

func TestDigest_TwentyRefundEventsSendOneDigestAndOverflowCap(t *testing.T) {
	srv, db := setupDigestTestDB(t)
	ctx := tenant.WithTenant(t.Context(), "100001")
	baseTime := time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)

	// 用户 10 开启退款待审核 DIGEST_5M
	require.NoError(t, db.WithContext(ctx).Create(&model.NotificationPreference{
		ID:              snowflake.NextID(),
		UserID:          10,
		EventType:       model.InboxEventPaymentRefundPending,
		InboxEnabled:    true,
		EmailEnabled:    true,
		EmailDigestMode: model.NotifEmailDigest5M,
		TenantID:        "100001",
		Status:          1,
	}).Error)

	// 用户 10 对强触达事件也试图设 DIGEST_5M -> 必须仍即时发送
	require.NoError(t, db.WithContext(ctx).Create(&model.NotificationPreference{
		ID:              snowflake.NextID(),
		UserID:          10,
		EventType:       model.InboxEventPaymentRefundResult,
		InboxEnabled:    true,
		EmailEnabled:    true,
		EmailDigestMode: model.NotifEmailDigest5M,
		TenantID:        "100001",
		Status:          1,
	}).Error)

	srv.ResolveTargets = func(_ context.Context, _ string, _ *notificationv1.NotificationAudience) ([]ResolvedTarget, error) {
		return []ResolvedTarget{{UserID: 10, Email: "ops@example.com", PreferredLocale: "zh-CN"}}, nil
	}

	var sentReqs []*mailv1.SendMailRequest
	sender := func(_ context.Context, req *mailv1.SendMailRequest) (*mailv1.SendMailResponse, error) {
		sentReqs = append(sentReqs, req)
		return &mailv1.SendMailResponse{Accepted: true, ProviderMessageId: "digest-msg-1", LatencyMs: 8}, nil
	}

	// 1. 投递 20 条非强触达退款待审核事件 -> 全部进入摘要桶，即时发信 0 次
	for i := 1; i <= 20; i++ {
		rec := model.NotifEventRecord{
			ID:             snowflake.NextID(),
			IdempotencyKey: fmt.Sprintf("refund_pending:%d", i),
			EventCode:      EventCommerceRefundPending,
			BizType:        model.InboxBizTypePaymentRefund,
			BizID:          snowflake.ID(i),
			Priority:       PriorityP1,
			AudienceJSON:   `{"user_ids":[10]}`,
			VarsJSON:       fmt.Sprintf(`{"refund_id":"%d","amount_yuan":"10.00"}`, i),
			DispatchState:  model.NotifDispatchAccepted,
			TenantID:       "100001",
			CreateTime:     baseTime,
			UpdateTime:     baseTime,
			Status:         1,
		}
		require.NoError(t, db.WithContext(ctx).Create(&rec).Error)
		require.NoError(t, srv.ProcessEmailEventWithSender(ctx, rec.ID.Int64(), "100001", sender))
	}
	assert.Empty(t, sentReqs, "DIGEST_5M non-mandatory events must be buffered, not sent immediately")

	var buckets []model.NotifDigestBucket
	require.NoError(t, db.WithContext(ctx).Find(&buckets).Error)
	require.Len(t, buckets, 1)
	assert.Equal(t, int32(20), buckets[0].ItemCount)
	assert.Equal(t, int32(0), buckets[0].OverflowCount)

	// 2. 强触达事件即时送达，绝不被 DIGEST_5M 延迟
	mandRec := model.NotifEventRecord{
		ID:             snowflake.NextID(),
		IdempotencyKey: "refund_result:999:MAND",
		EventCode:      EventCommerceRefundResult,
		BizType:        model.InboxBizTypePaymentRefund,
		BizID:          999,
		Priority:       PriorityP1,
		AudienceJSON:   `{"user_ids":[10]}`,
		VarsJSON:       `{"refund_id":"999","amount_yuan":"50.00","result":"APPROVED"}`,
		DispatchState:  model.NotifDispatchAccepted,
		TenantID:       "100001",
		CreateTime:     baseTime,
		UpdateTime:     baseTime,
		Status:         1,
	}
	require.NoError(t, db.WithContext(ctx).Create(&mandRec).Error)
	require.NoError(t, srv.ProcessEmailEventWithSender(ctx, mandRec.ID.Int64(), "100001", sender))
	require.Len(t, sentReqs, 1)
	assert.Equal(t, pkgmail.SceneNotificationAlert, sentReqs[0].SceneCode)

	// 3. 到期前 FlushDueBuckets 不刷出；到期后仅发出 1 封 notification.digest 邮件
	flusher := &DigestFlusher{
		Server:     srv,
		MailSender: sender,
		NowFn:      func() time.Time { return time.Now().UTC().Add(-1 * time.Minute) },
	}
	n, err := flusher.FlushDueBuckets(ctx)
	require.NoError(t, err)
	assert.Equal(t, 0, n)

	flusher.NowFn = func() time.Time { return time.Now().UTC().Add(10 * time.Minute) }
	n, err = flusher.FlushDueBuckets(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	require.Len(t, sentReqs, 2)
	assert.Equal(t, pkgmail.SceneNotificationDigest, sentReqs[1].SceneCode)
	assert.Equal(t, "20", sentReqs[1].Variables["itemCount"])

	// 4. 验证超出 MaxDigestItems(50) 条后 items_json 截断在 50 且 overflow_count 精确累加
	for i := 1; i <= 57; i++ {
		_, eErr := EnqueueDigestItem(ctx, db, DigestEnqueueInput{
			TenantID:   "100001",
			Channel:    ChannelEmail,
			TargetType: "USER",
			TargetID:   99,
			EventCode:  EventCommerceRefundPending,
			DigestMode: model.NotifEmailDigest1H,
			Now:        baseTime,
			Item: DigestItemSnapshot{
				EventRecordID: fmt.Sprintf("%d", 5000+i),
				Title:         fmt.Sprintf("item-%d", i),
				Summary:       "summary",
			},
		})
		require.NoError(t, eErr)
	}
	var capBucket model.NotifDigestBucket
	require.NoError(t, db.WithContext(ctx).
		Where("tenant_id = ? AND target_id = ? AND bucket_state = ?", "100001", 99, model.DigestStateCollecting).
		First(&capBucket).Error)
	assert.Equal(t, int32(57), capBucket.ItemCount)
	assert.Equal(t, int32(7), capBucket.OverflowCount)
	var items []DigestItemSnapshot
	require.NoError(t, json.Unmarshal([]byte(capBucket.ItemsJSON), &items))
	assert.Len(t, items, model.MaxDigestItems)
}

func TestDigest_ConcurrentMergeNoLossAndNoDuplicateBucket(t *testing.T) {
	_, db := setupDigestTestDB(t)
	ctx := tenant.WithTenant(t.Context(), "100001")
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)

	const workers = 12
	var wg sync.WaitGroup
	var failCount atomic.Int32
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, err := EnqueueDigestItem(ctx, db, DigestEnqueueInput{
				TenantID:   "100001",
				Channel:    ChannelEmail,
				TargetType: "USER",
				TargetID:   777,
				EventCode:  EventCommerceRefundPending,
				DigestMode: model.NotifEmailDigest5M,
				Now:        now,
				Item: DigestItemSnapshot{
					EventRecordID: fmt.Sprintf("%d", 9000+idx),
					Title:         fmt.Sprintf("conc-%d", idx),
				},
			})
			if err != nil {
				failCount.Add(1)
			}
		}(i)
	}
	wg.Wait()
	assert.Equal(t, int32(0), failCount.Load())

	var rows []model.NotifDigestBucket
	require.NoError(t, db.WithContext(ctx).
		Where("tenant_id = ? AND target_id = ? AND bucket_state = ?", "100001", 777, model.DigestStateCollecting).
		Find(&rows).Error)
	require.Len(t, rows, 1, "concurrent merges must collapse into a single COLLECTING bucket")
	assert.Equal(t, int32(workers), rows[0].ItemCount)
}

func TestEmailWorker_RateLimitedWritesSuppressedDelivery(t *testing.T) {
	srv, db := setupDigestTestDB(t)
	ctx := tenant.WithTenant(t.Context(), "100001")
	now := time.Now().UTC().Truncate(time.Millisecond)

	require.NoError(t, db.WithContext(ctx).Create(&model.NotificationPreference{
		ID:              snowflake.NextID(),
		UserID:          33,
		EventType:       model.InboxEventPaymentRefundPending,
		InboxEnabled:    true,
		EmailEnabled:    true,
		EmailDigestMode: model.NotifEmailDigestImmediate,
		TenantID:        "100001",
		Status:          1,
	}).Error)
	srv.ResolveTargets = func(_ context.Context, _ string, _ *notificationv1.NotificationAudience) ([]ResolvedTarget, error) {
		return []ResolvedTarget{{UserID: 33, Email: "limit@example.com", PreferredLocale: "zh-CN"}}, nil
	}
	SetRateLimiter(srv, NewRateLimiter(
		WithRateLimitRedis(func() (*zeroredis.Redis, error) { return nil, nil }),
		WithRateLimitPolicy(ChannelEmail, RateLimitPolicy{Limit: 1, Window: time.Hour}),
	))

	sent := 0
	sender := func(_ context.Context, _ *mailv1.SendMailRequest) (*mailv1.SendMailResponse, error) {
		sent++
		return &mailv1.SendMailResponse{Accepted: true}, nil
	}

	for i := 0; i < 2; i++ {
		rec := model.NotifEventRecord{
			ID:             snowflake.NextID(),
			IdempotencyKey: fmt.Sprintf("rl:%d", i),
			EventCode:      EventCommerceRefundPending,
			BizType:        model.InboxBizTypePaymentRefund,
			BizID:          snowflake.ID(i + 1),
			AudienceJSON:   `{"user_ids":[33]}`,
			VarsJSON:       `{"refund_id":"1","amount_yuan":"10.00"}`,
			DispatchState:  model.NotifDispatchAccepted,
			TenantID:       "100001",
			CreateTime:     now,
			UpdateTime:     now,
			Status:         1,
		}
		require.NoError(t, db.WithContext(ctx).Create(&rec).Error)
		require.NoError(t, srv.ProcessEmailEventWithSender(ctx, rec.ID.Int64(), "100001", sender))
	}
	assert.Equal(t, 1, sent)

	var sup model.NotifDelivery
	require.NoError(t, db.WithContext(ctx).
		Where("tenant_id = ? AND target_id = ? AND delivery_status = ? AND suppress_reason = ?",
			"100001", 33, model.NotifDeliverySuppressed, SuppressRateLimited).
		First(&sup).Error)
	assert.Equal(t, "l***t@example.com", sup.TargetMasked)
}

func TestDigestFlusher_MasksRecipientEmailInErrorMessage(t *testing.T) {
	srv, db := setupDigestTestDB(t)
	ctx := tenant.WithTenant(t.Context(), "100001")
	now := time.Now().UTC().Truncate(time.Millisecond)

	srv.ResolveTargets = func(_ context.Context, _ string, _ *notificationv1.NotificationAudience) ([]ResolvedTarget, error) {
		return []ResolvedTarget{{UserID: 55, Email: "secret.ops@example.com", PreferredLocale: "zh-CN"}}, nil
	}

	_, err := EnqueueDigestItem(ctx, db, DigestEnqueueInput{
		TenantID:   "100001",
		Channel:    ChannelEmail,
		TargetType: "USER",
		TargetID:   55,
		EventCode:  EventCommerceRefundPending,
		DigestMode: model.NotifEmailDigest5M,
		Now:        now.Add(-10 * time.Minute),
		WindowEnd:  now.Add(-1 * time.Minute),
		Item: DigestItemSnapshot{
			EventRecordID: "12345",
			Title:         "待审核退款",
			Summary:       "summary",
		},
	})
	require.NoError(t, err)

	flusher := &DigestFlusher{
		Server: srv,
		MailSender: func(_ context.Context, req *mailv1.SendMailRequest) (*mailv1.SendMailResponse, error) {
			return nil, fmt.Errorf("smtp rejected %s", req.GetTo())
		},
		NowFn: func() time.Time { return now },
	}
	n, flushErr := flusher.FlushDueBuckets(ctx)
	require.Error(t, flushErr)
	assert.Equal(t, 1, n)

	var failedLog model.NotifDelivery
	require.NoError(t, db.WithContext(ctx).
		Where("tenant_id = ? AND target_id = ? AND delivery_status = ?", "100001", 55, model.NotifDeliveryFailed).
		First(&failedLog).Error)
	assert.Equal(t, "s***s@example.com", failedLog.TargetMasked)
	assert.NotContains(t, failedLog.ErrorMessage, "secret.ops@example.com")
	assert.Contains(t, failedLog.ErrorMessage, "s***s@example.com")
}

func TestDigestFlusher_ReclaimsStaleFlushingAndFailsOnResolveError(t *testing.T) {
	srv, db := setupDigestTestDB(t)
	ctx := tenant.WithTenant(t.Context(), "100001")
	now := time.Now().UTC().Truncate(time.Millisecond)

	// 1. 插入一条卡死在 FLUSHING 超过 5 分钟的摘要桶
	staleBucket := model.NotifDigestBucket{
		ID:          snowflake.NextID(),
		BucketKey:   "stale-bucket-1",
		Channel:     ChannelEmail,
		TargetType:  "USER",
		TargetID:    77,
		EventCode:   EventCommerceRefundPending,
		DigestMode:  model.NotifEmailDigest5M,
		BucketState: model.DigestStateFlushing,
		WindowEndAt: now.Add(-15 * time.Minute),
		ItemCount:   1,
		ItemsJSON:   `[{"event_record_id":"999","title":"测试摘要","summary":"s"}]`,
		TenantID:    "100001",
		CreateTime:  now.Add(-20 * time.Minute),
		UpdateTime:  now.Add(-6 * time.Minute),
		Status:      1,
	}
	require.NoError(t, db.WithContext(ctx).Create(&staleBucket).Error)

	// 2. ResolveTargets 返 RPC 错误：必须重新认领且标记 FAILED（绝不静默标 SENT）
	srv.ResolveTargets = func(_ context.Context, _ string, _ *notificationv1.NotificationAudience) ([]ResolvedTarget, error) {
		return nil, errors.New("system rpc unavailable")
	}
	flusher := &DigestFlusher{
		Server: srv,
		NowFn:  func() time.Time { return now },
	}
	n, flushErr := flusher.FlushDueBuckets(ctx)
	require.Error(t, flushErr)
	assert.Equal(t, 1, n)

	var after model.NotifDigestBucket
	require.NoError(t, db.WithContext(ctx).Where("id = ?", staleBucket.ID).First(&after).Error)
	assert.Equal(t, model.DigestStateFailed, after.BucketState)
}
