package notification

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	mailv1 "github.com/go-blade/api/proto/mail/v1"
	notificationv1 "github.com/go-blade/api/proto/notification/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/desk/internal/model"
	"github.com/go-blade/services/desk/internal/svc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

func setupNotifEmailTest(t *testing.T) (*NotificationServer, *gorm.DB) {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "notif_email_rules.db")), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.AutoMigrate(
		&model.InboxItem{},
		&model.NotificationPreference{},
		&model.NotifUserState{},
		&model.NotifEventRecord{},
		&model.NotifTemplate{},
		&model.NotifDelivery{},
	))
	srv := NewNotificationServer(&svc.ServiceContext{DB: db})
	return srv, db
}

func TestQuietHours_ValidationAndPreservesWatermark(t *testing.T) {
	srv, db := setupNotifEmailTest(t)
	userCtx := jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{
		TenantID: "100001",
		UserID:   5001,
		DeptID:   10,
	})

	// 默认值
	defResp, err := srv.GetQuietHours(userCtx, &notificationv1.GetQuietHoursRequest{})
	require.NoError(t, err)
	assert.False(t, defResp.QuietHoursEnabled)
	assert.Equal(t, int32(1320), defResp.QuietStartMin)
	assert.Equal(t, int32(480), defResp.QuietEndMin)
	assert.Equal(t, "Asia/Shanghai", defResp.Timezone)

	// 非法参数 -> 48714
	badCases := []*notificationv1.SaveQuietHoursRequest{
		{QuietHoursEnabled: true, QuietStartMin: -1, QuietEndMin: 480, Timezone: "Asia/Shanghai"},
		{QuietHoursEnabled: true, QuietStartMin: 1440, QuietEndMin: 480, Timezone: "Asia/Shanghai"},
		{QuietHoursEnabled: true, QuietStartMin: 600, QuietEndMin: 600, Timezone: "Asia/Shanghai"},
		{QuietHoursEnabled: true, QuietStartMin: 1320, QuietEndMin: 480, Timezone: "Mars/Olympus"},
	}
	for _, req := range badCases {
		_, saveErr := srv.SaveQuietHours(userCtx, req)
		st, isSt := status.FromError(saveErr)
		require.True(t, isSt, "expected grpc status error for %+v, got %v", req, saveErr)
		code, _, ok := xerr.ParseGrpcBizError(st.Message())
		require.True(t, ok, "expected business error for %+v, got %v", req, saveErr)
		assert.Equal(t, xerr.NotifQuietHoursInvalid, code)
	}

	// 预置既有公告已读水位线，保存免打扰不得清空 notice_read_watermark
	wm := time.Date(2026, 12, 20, 8, 30, 0, 0, time.UTC)
	require.NoError(t, db.WithContext(tenant.WithTenant(t.Context(), "100001")).Create(&model.NotifUserState{
		ID:                  snowflake.NextID(),
		UserID:              5001,
		NoticeReadWatermark: &wm,
		QuietHoursEnabled:   false,
		QuietStartMin:       1320,
		QuietEndMin:         480,
		Timezone:            "Asia/Shanghai",
		TenantID:            "100001",
		CreateTime:          wm,
		UpdateTime:          wm,
		Status:              1,
	}).Error)

	saved, err := srv.SaveQuietHours(userCtx, &notificationv1.SaveQuietHoursRequest{
		QuietHoursEnabled: true,
		QuietStartMin:     1380,
		QuietEndMin:       420,
		Timezone:          "UTC",
	})
	require.NoError(t, err)
	assert.True(t, saved.QuietHoursEnabled)
	assert.Equal(t, "UTC", saved.Timezone)

	var after model.NotifUserState
	require.NoError(t, db.WithContext(tenant.WithTenant(t.Context(), "100001")).
		Where("tenant_id = ? AND user_id = ?", "100001", 5001).
		First(&after).Error)
	require.NotNil(t, after.NoticeReadWatermark, "notice_read_watermark must not be cleared by SaveQuietHours")
	assert.True(t, wm.Equal(after.NoticeReadWatermark.UTC()))

	// 新用户首次保存 00:00 (QuietStartMin=0) 边界值时不得被 GORM default:1320 覆盖
	zeroUserCtx := jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{
		TenantID: "100001",
		UserID:   5002,
		DeptID:   10,
	})
	zeroStart, err := srv.SaveQuietHours(zeroUserCtx, &notificationv1.SaveQuietHoursRequest{
		QuietHoursEnabled: true,
		QuietStartMin:     0,
		QuietEndMin:       480,
		Timezone:          "UTC",
	})
	require.NoError(t, err)
	assert.Equal(t, int32(0), zeroStart.QuietStartMin)
	gotZero, err := srv.GetQuietHours(zeroUserCtx, &notificationv1.GetQuietHoursRequest{})
	require.NoError(t, err)
	assert.Equal(t, int32(0), gotZero.QuietStartMin)
}

func TestRulesAndEmailWorker_DualChannelQuietHoursAndMasking(t *testing.T) {
	srv, db := setupNotifEmailTest(t)
	ctx := tenant.WithTenant(t.Context(), "100001")

	// 跨午夜免打扰判定（Asia/Shanghai 22:00 -> 08:00）
	assert.True(t, IsInQuietHours(time.Date(2026, 12, 23, 15, 0, 0, 0, time.UTC), 1320, 480, "Asia/Shanghai"))  // 23:00 CST
	assert.True(t, IsInQuietHours(time.Date(2026, 12, 23, 23, 30, 0, 0, time.UTC), 1320, 480, "Asia/Shanghai")) // 07:30 CST
	assert.False(t, IsInQuietHours(time.Date(2026, 12, 23, 0, 0, 0, 0, time.UTC), 1320, 480, "Asia/Shanghai"))  // 08:00 CST
	assert.False(t, IsInQuietHours(time.Date(2026, 12, 23, 6, 0, 0, 0, time.UTC), 1320, 480, "Asia/Shanghai"))  // 14:00 CST

	// 用户 1：强触达事件试图关闭站内信仍放行；开启邮件
	require.NoError(t, db.WithContext(ctx).Create(&model.NotificationPreference{
		ID:              snowflake.NextID(),
		UserID:          1,
		EventType:       model.InboxEventPaymentRefundResult,
		InboxEnabled:    false,
		EmailEnabled:    true,
		EmailDigestMode: model.NotifEmailDigestImmediate,
		TenantID:        "100001",
	}).Error)
	allow, reason, _ := EvaluateRule(ctx, db, "100001", 1, EventCommerceRefundResult, ChannelInbox, time.Now())
	assert.True(t, allow, "mandatory event inbox must never be suppressed")
	assert.Empty(t, reason)

	// 用户 2：开启邮件但命中当前免打扰时段（全天 00:00-23:59 以便测试稳定）
	require.NoError(t, db.WithContext(ctx).Create(&model.NotificationPreference{
		ID:           snowflake.NextID(),
		UserID:       2,
		EventType:    model.InboxEventPaymentRefundResult,
		InboxEnabled: true,
		EmailEnabled: true,
		TenantID:     "100001",
	}).Error)
	require.NoError(t, db.WithContext(ctx).Select("*").Create(&model.NotifUserState{
		ID:                snowflake.NextID(),
		UserID:            2,
		QuietHoursEnabled: true,
		QuietStartMin:     0,
		QuietEndMin:       1439,
		Timezone:          "UTC",
		TenantID:          "100001",
		Status:            1,
	}).Error)
	allow, reason, _ = EvaluateRule(ctx, db, "100001", 2, EventCommerceRefundResult, ChannelEmail, time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC))
	assert.False(t, allow)
	assert.Equal(t, SuppressQuietHours, reason)

	// 用户 3：开启邮件但无邮箱 -> SUPPRESSED / CHANNEL_UNAVAILABLE
	require.NoError(t, db.WithContext(ctx).Create(&model.NotificationPreference{
		ID:           snowflake.NextID(),
		UserID:       3,
		EventType:    model.InboxEventPaymentRefundResult,
		InboxEnabled: true,
		EmailEnabled: true,
		TenantID:     "100001",
	}).Error)

	// 用户 4：未配置偏好 -> 默认关闭邮件 SUPPRESSED / PREFERENCE_OFF
	// 预置用户 1 站内信记录用于验证 channel_mask |= 2
	now := time.Now().UTC().Truncate(time.Millisecond)
	require.NoError(t, db.WithContext(ctx).Create(&model.InboxItem{
		ID:              snowflake.NextID(),
		RecipientUserID: 1,
		EventType:       model.InboxEventPaymentRefundResult,
		BizType:         model.InboxBizTypePaymentRefund,
		BizID:           999,
		Title:           "退款结果",
		ActionStatus:    model.InboxActionStatusInfo,
		ChannelMask:     model.InboxChannelMaskInbox,
		TenantID:        "100001",
		CreateTime:      now,
		UpdateTime:      now,
		Status:          1,
	}).Error)

	eventRec := model.NotifEventRecord{
		ID:             snowflake.NextID(),
		IdempotencyKey: "refund_result:999:APPROVED",
		EventCode:      EventCommerceRefundResult,
		BizType:        model.InboxBizTypePaymentRefund,
		BizID:          999,
		Priority:       PriorityP1,
		AudienceJSON:   `{"user_ids":[1,2,3,4]}`,
		VarsJSON:       `{"refund_id":"999","amount_yuan":"50.00","result":"APPROVED","review_note":"ok"}`,
		DispatchState:  model.NotifDispatchAccepted,
		TenantID:       "100001",
		CreateTime:     now,
		UpdateTime:     now,
		Status:         1,
	}
	require.NoError(t, db.WithContext(ctx).Create(&eventRec).Error)

	srv.ResolveTargets = func(_ context.Context, _ string, _ *notificationv1.NotificationAudience) ([]ResolvedTarget, error) {
		return []ResolvedTarget{
			{UserID: 1, Email: "alice@example.com", PreferredLocale: "zh-CN"},
			{UserID: 2, Email: "bob@example.com", PreferredLocale: "zh-CN"},
			{UserID: 3, Email: "", PreferredLocale: "zh-CN"},
			{UserID: 4, Email: "dave@example.com", PreferredLocale: "zh-CN"},
		}, nil
	}

	var sentTo []string
	var sawUserClaims bool
	sender := func(callCtx context.Context, req *mailv1.SendMailRequest) (*mailv1.SendMailResponse, error) {
		if jwt.FromClaims(callCtx) != nil {
			sawUserClaims = true
		}
		sentTo = append(sentTo, req.GetTo())
		return &mailv1.SendMailResponse{Accepted: true, ProviderMessageId: "msg-001", LatencyMs: 12}, nil
	}

	// 故意用带用户 Claims 的父 ctx 调用，验证 outbound RPC 会剥离用户态
	callerCtx := jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: "100001", UserID: 8888})
	err := srv.ProcessEmailEventWithSender(callerCtx, eventRec.ID.Int64(), "100001", sender)
	require.NoError(t, err)
	assert.False(t, sawUserClaims, "SendMail outbound ctx must strip user claims")
	assert.Equal(t, []string{"alice@example.com"}, sentTo)

	// 验证 user 1 的 channel_mask |= 2 -> 3
	var inbox model.InboxItem
	require.NoError(t, db.WithContext(ctx).Where("recipient_user_id = ? AND biz_id = ?", 1, 999).First(&inbox).Error)
	assert.Equal(t, int16(model.InboxChannelMaskInbox|model.InboxChannelMaskEmail), inbox.ChannelMask)

	// 验证 blade_notif_delivery 审计脱敏与状态
	var logs []model.NotifDelivery
	require.NoError(t, db.WithContext(ctx).Where("event_record_id = ?", eventRec.ID).Order("target_id asc").Find(&logs).Error)
	require.Len(t, logs, 4)
	assert.Equal(t, model.NotifDeliverySent, logs[0].DeliveryStatus)
	assert.Equal(t, "a***e@example.com", logs[0].TargetMasked)
	assert.Equal(t, "msg-001", logs[0].ProviderReceipt)
	assert.NotContains(t, logs[0].TargetMasked, "alice@example.com")

	assert.Equal(t, model.NotifDeliverySuppressed, logs[1].DeliveryStatus)
	assert.Equal(t, SuppressQuietHours, logs[1].SuppressReason)
	assert.Equal(t, "b***b@example.com", logs[1].TargetMasked)

	assert.Equal(t, model.NotifDeliverySuppressed, logs[2].DeliveryStatus)
	assert.Equal(t, SuppressChannelUnavailable, logs[2].SuppressReason)

	assert.Equal(t, model.NotifDeliverySuppressed, logs[3].DeliveryStatus)
	assert.Equal(t, SuppressPreferenceOff, logs[3].SuppressReason)

	// 测试 48401 通道不可用记 SUPPRESSED 而非无限重试（使用独立事件记录避免命中前次 SENT 幂等跳过）
	unavailRec := eventRec
	unavailRec.ID = snowflake.NextID()
	unavailRec.IdempotencyKey = "refund_result:999:UNAVAILABLE"
	require.NoError(t, db.WithContext(ctx).Create(&unavailRec).Error)
	err = srv.ProcessEmailEventWithSender(ctx, unavailRec.ID.Int64(), "100001", func(context.Context, *mailv1.SendMailRequest) (*mailv1.SendMailResponse, error) {
		return nil, xerr.ToGrpcError(xerr.NewCode(xerr.MailUnavailable))
	})
	require.NoError(t, err)

	// 测试临时网络故障记 FAILED 并返回错误供 River 退避重试
	failRec := eventRec
	failRec.ID = snowflake.NextID()
	failRec.IdempotencyKey = "refund_result:999:SMTP_TIMEOUT"
	require.NoError(t, db.WithContext(ctx).Create(&failRec).Error)
	err = srv.ProcessEmailEventWithSender(ctx, failRec.ID.Int64(), "100001", func(_ context.Context, req *mailv1.SendMailRequest) (*mailv1.SendMailResponse, error) {
		return nil, errors.New("smtp timeout for " + req.GetTo())
	})
	require.Error(t, err)
	var latestFail model.NotifDelivery
	require.NoError(t, db.WithContext(ctx).
		Where("event_record_id = ? AND delivery_status = ?", failRec.ID, model.NotifDeliveryFailed).
		Order("id desc").
		First(&latestFail).Error)
	assert.NotContains(t, latestFail.ErrorMessage, "alice@example.com")
	assert.Contains(t, latestFail.ErrorMessage, "a***e@example.com")
}

func TestEmailWorker_PartialFailureRetrySkipsAlreadySent(t *testing.T) {
	srv, db := setupNotifEmailTest(t)
	ctx := tenant.WithTenant(t.Context(), "100001")
	now := time.Now().UTC().Truncate(time.Millisecond)

	for _, uid := range []int64{101, 102} {
		require.NoError(t, db.WithContext(ctx).Create(&model.NotificationPreference{
			ID:           snowflake.NextID(),
			UserID:       snowflake.ID(uid),
			EventType:    model.InboxEventPaymentRefundResult,
			InboxEnabled: true,
			EmailEnabled: true,
			TenantID:     "100001",
			Status:       1,
		}).Error)
	}

	eventRec := model.NotifEventRecord{
		ID:             snowflake.NextID(),
		IdempotencyKey: "refund_result:2026:RETRY",
		EventCode:      EventCommerceRefundResult,
		BizType:        model.InboxBizTypePaymentRefund,
		BizID:          2026,
		Priority:       PriorityP1,
		AudienceJSON:   `{"user_ids":[101,102]}`,
		VarsJSON:       `{"refund_id":"2026","amount_yuan":"88.00","result":"APPROVED","review_note":"ok"}`,
		DispatchState:  model.NotifDispatchAccepted,
		TenantID:       "100001",
		CreateTime:     now,
		UpdateTime:     now,
		Status:         1,
	}
	require.NoError(t, db.WithContext(ctx).Create(&eventRec).Error)

	srv.ResolveTargets = func(_ context.Context, _ string, _ *notificationv1.NotificationAudience) ([]ResolvedTarget, error) {
		return []ResolvedTarget{
			{UserID: 101, Email: "u1@example.com", PreferredLocale: "zh-CN"},
			{UserID: 102, Email: "u2@example.com", PreferredLocale: "zh-CN"},
		}, nil
	}

	counts := map[string]int{}
	attempt := 0
	sender := func(_ context.Context, req *mailv1.SendMailRequest) (*mailv1.SendMailResponse, error) {
		counts[req.GetTo()]++
		if req.GetTo() == "u2@example.com" && attempt == 0 {
			return nil, errors.New("transient smtp error for u2@example.com")
		}
		return &mailv1.SendMailResponse{Accepted: true, ProviderMessageId: "msg-" + req.GetTo(), LatencyMs: 10}, nil
	}

	// 第一次执行：u1 成功落 SENT，u2 失败返回错误触发 River 重试
	err := srv.ProcessEmailEventWithSender(ctx, eventRec.ID.Int64(), "100001", sender)
	require.Error(t, err)
	assert.Equal(t, 1, counts["u1@example.com"])
	assert.Equal(t, 1, counts["u2@example.com"])

	// 第二次重试：u1 已有 SENT 记录必须跳过，仅重发 u2 并成功
	attempt = 1
	err = srv.ProcessEmailEventWithSender(ctx, eventRec.ID.Int64(), "100001", sender)
	require.NoError(t, err)
	assert.Equal(t, 1, counts["u1@example.com"], "already sent recipient must not receive duplicate email on retry")
	assert.Equal(t, 2, counts["u2@example.com"])

	var sentCount int64
	require.NoError(t, db.WithContext(ctx).
		Model(&model.NotifDelivery{}).
		Where("tenant_id = ? AND event_record_id = ? AND channel = ? AND delivery_status = ?",
			"100001", eventRec.ID, ChannelEmail, model.NotifDeliverySent).
		Count(&sentCount).Error)
	assert.Equal(t, int64(2), sentCount)

	// 原地更新验证：u2 失败转成功后应只有 1 条审计记录且 retry_count 递增为 1
	var u2Rows []model.NotifDelivery
	require.NoError(t, db.WithContext(ctx).
		Where("tenant_id = ? AND event_record_id = ? AND channel = ? AND target_id = ?",
			"100001", eventRec.ID, ChannelEmail, 102).
		Find(&u2Rows).Error)
	require.Len(t, u2Rows, 1)
	assert.Equal(t, model.NotifDeliverySent, u2Rows[0].DeliveryStatus)
	assert.Equal(t, int32(1), u2Rows[0].RetryCount)
}

func TestEmailWorker_DeadLetterAndReconcileDispatchState(t *testing.T) {
	srv, db := setupNotifEmailTest(t)
	ctx := tenant.WithTenant(t.Context(), "100001")
	now := time.Now().UTC().Truncate(time.Millisecond)

	require.NoError(t, db.WithContext(ctx).Create(&model.NotificationPreference{
		ID:           snowflake.NextID(),
		UserID:       103,
		EventType:    model.InboxEventPaymentRefundResult,
		InboxEnabled: true,
		EmailEnabled: true,
		TenantID:     "100001",
		Status:       1,
	}).Error)

	eventRec := model.NotifEventRecord{
		ID:             snowflake.NextID(),
		IdempotencyKey: "email-dlq-1",
		EventCode:      EventCommerceRefundResult,
		SourceService:  "commerce",
		BizType:        model.InboxBizTypePaymentRefund,
		BizID:          3030,
		Priority:       PriorityP1,
		AudienceJSON:   `{"user_ids":[103]}`,
		VarsJSON:       `{"refund_id":"3030","amount_yuan":"10.00","result":"APPROVED","review_note":"ok"}`,
		DispatchState:  model.NotifDispatchAccepted,
		TenantID:       "100001",
		CreateTime:     now,
		UpdateTime:     now,
		Status:         1,
	}
	require.NoError(t, db.WithContext(ctx).Create(&eventRec).Error)
	srv.ResolveTargets = func(_ context.Context, _ string, _ *notificationv1.NotificationAudience) ([]ResolvedTarget, error) {
		return []ResolvedTarget{{UserID: 103, Email: "u3@example.com", PreferredLocale: "zh-CN"}}, nil
	}
	alwaysFail := func(_ context.Context, _ *mailv1.SendMailRequest) (*mailv1.SendMailResponse, error) {
		return nil, errors.New("smtp 500 permanent")
	}

	require.Error(t, srv.ProcessEmailEventWithSender(WithJobAttempt(ctx, 1, 3), eventRec.ID.Int64(), "100001", alwaysFail))
	require.Error(t, srv.ProcessEmailEventWithSender(WithJobAttempt(ctx, 2, 3), eventRec.ID.Int64(), "100001", alwaysFail))
	require.Error(t, srv.ProcessEmailEventWithSender(WithJobAttempt(ctx, 3, 3), eventRec.ID.Int64(), "100001", alwaysFail))

	var rows []model.NotifDelivery
	require.NoError(t, db.WithContext(ctx).
		Where("tenant_id = ? AND event_record_id = ? AND channel = ? AND target_id = ?",
			"100001", eventRec.ID, ChannelEmail, 103).
		Find(&rows).Error)
	require.Len(t, rows, 1, "retries must update single audit row in place")
	assert.Equal(t, model.NotifDeliveryDeadLetter, rows[0].DeliveryStatus)
	assert.Equal(t, int32(2), rows[0].RetryCount)

	var updatedEvent model.NotifEventRecord
	require.NoError(t, db.WithContext(ctx).Where("id = ?", eventRec.ID).First(&updatedEvent).Error)
	assert.Equal(t, model.NotifDispatchFailed, updatedEvent.DispatchState)
}

func TestEvaluateRule_SecurityAccountAlertEmailDefaultAndOptOut(t *testing.T) {
	_, db := setupNotifEmailTest(t)
	ctx := tenant.WithTenant(t.Context(), "100001")
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)

	// 无偏好记录时，无 LegacyEventType 的强触达安全事件按 DefaultChannels 默认放行邮件。
	allow, reason, _ := EvaluateRule(ctx, db, "100001", 901, EventSecurityAccountAlert, ChannelEmail, now)
	assert.True(t, allow)
	assert.Empty(t, reason)

	// 用户显式按 event_code 关闭邮件后应被抑制。
	require.NoError(t, db.WithContext(ctx).Create(&model.NotificationPreference{
		ID:              snowflake.NextID(),
		UserID:          901,
		EventType:       EventSecurityAccountAlert,
		InboxEnabled:    true,
		EmailEnabled:    false,
		EmailDigestMode: model.NotifEmailDigestImmediate,
		TenantID:        "100001",
		Status:          1,
	}).Error)
	allow, reason, _ = EvaluateRule(ctx, db, "100001", 901, EventSecurityAccountAlert, ChannelEmail, now)
	assert.False(t, allow)
	assert.Equal(t, SuppressPreferenceOff, reason)
}
