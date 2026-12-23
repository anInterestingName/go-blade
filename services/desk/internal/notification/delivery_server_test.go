package notification

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	mailv1 "github.com/go-blade/api/proto/mail/v1"
	notificationv1 "github.com/go-blade/api/proto/notification/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/desk/internal/model"
	"github.com/go-blade/services/desk/internal/notification/webhook"
	"github.com/go-blade/services/desk/internal/svc"
	"github.com/stretchr/testify/require"
)

func TestDeliveryServer_ListGetAndReplayIsolation(t *testing.T) {
	db := newNotifTestDB(t)
	srv := NewNotificationServer(&svc.ServiceContext{DB: db})
	now := time.Now().UTC()

	ctxA := jwt.WithClaims(tenant.WithTenant(context.Background(), "000000"), &jwt.BladeClaims{
		TenantID: "000000", UserID: 1,
	})
	ctxB := jwt.WithClaims(tenant.WithTenant(context.Background(), "999999"), &jwt.BladeClaims{
		TenantID: "999999", UserID: 2,
	})

	eventID := snowflake.NextID()
	sentID := snowflake.NextID()
	failedID := snowflake.NextID()
	deadID := snowflake.NextID()
	otherTenantID := snowflake.NextID()
	seed := []model.NotifDelivery{
		{
			ID: sentID, EventRecordID: eventID, EventCode: EventCommerceRefundResult,
			Channel: ChannelInbox, TargetType: "USER", TargetID: 10, TargetMasked: "u#10",
			DeliveryStatus: model.NotifDeliverySent, TenantID: "000000",
			CreateTime: now.Add(-3 * time.Minute), UpdateTime: now.Add(-3 * time.Minute), Status: 1,
		},
		{
			ID: failedID, EventRecordID: eventID, EventCode: EventCommerceRefundPending,
			Channel: ChannelEmail, TargetType: "USER", TargetID: 11, TargetMasked: "a***@example.com",
			DeliveryStatus: model.NotifDeliveryFailed, ErrorMessage: "dial failed for alice@example.com",
			RetryCount: 1, TenantID: "000000",
			CreateTime: now.Add(-2 * time.Minute), UpdateTime: now.Add(-2 * time.Minute), Status: 1,
		},
		{
			ID: deadID, EventRecordID: eventID, EventCode: EventCommerceRefundPending,
			Channel: ChannelWebhook, TargetType: "WEBHOOK_CHANNEL", TargetID: 20, TargetMasked: "open.feishu.cn",
			DeliveryStatus: model.NotifDeliveryDeadLetter, ErrorMessage: "upstream 500",
			RetryCount: 3, TenantID: "000000",
			CreateTime: now.Add(-1 * time.Minute), UpdateTime: now.Add(-1 * time.Minute), Status: 1,
		},
		{
			ID: otherTenantID, EventRecordID: eventID, EventCode: EventCommerceRefundPending,
			Channel: ChannelEmail, TargetType: "USER", TargetID: 99, TargetMasked: "b***@example.com",
			DeliveryStatus: model.NotifDeliveryFailed, TenantID: "999999",
			CreateTime: now, UpdateTime: now, Status: 1,
		},
	}
	for _, r := range seed {
		require.NoError(t, db.WithContext(tenant.WithTenant(context.Background(), r.TenantID)).Create(&r).Error)
	}

	// 1. 租户隔离分页查询 + 邮箱脱敏。
	listResp, err := srv.ListDeliveryLogs(ctxA, &notificationv1.ListDeliveryLogsRequest{Current: 1, Size: 10})
	require.NoError(t, err)
	require.Equal(t, int64(3), listResp.Total)
	require.Len(t, listResp.Records, 3)

	failedResp, err := srv.ListDeliveryLogs(ctxA, &notificationv1.ListDeliveryLogsRequest{Channel: "email", DeliveryStatus: "failed"})
	require.NoError(t, err)
	require.Equal(t, int64(1), failedResp.Total)
	require.NotContains(t, failedResp.Records[0].ErrorMessage, "alice@example.com")

	// 2. 跨租户读取详情返回 48712。
	_, err = srv.GetDeliveryLog(ctxB, &notificationv1.GetDeliveryLogRequest{Id: failedID.Int64()})
	require.Error(t, err)
	assertBizCode(t, err, xerr.NotifDeliveryNotFound)

	// 3. 单批上限 50 校验。
	tooMany := make([]int64, MaxReplayBatchSize+1)
	for i := range tooMany {
		tooMany[i] = int64(i + 1)
	}
	_, err = srv.ReplayDeliveries(ctxA, &notificationv1.ReplayDeliveriesRequest{Ids: tooMany})
	require.Error(t, err)

	// 4. 混合批量重放：SENT(拒绝 48713)、跨租户(NOT_FOUND)、FAILED(重放成功)、DEAD_LETTER(模拟中文超长错误仍不中断且合法 UTF-8)。
	var emailReplays, webhookReplays int
	SetDeliveryReplayer(srv, ChannelEmail, func(context.Context, int64, string, model.NotifDelivery) error {
		emailReplays++
		return nil
	})
	SetDeliveryReplayer(srv, ChannelWebhook, func(context.Context, int64, string, model.NotifDelivery) error {
		webhookReplays++
		return errors.New("webhook down for ops@example.com: " + strings.Repeat("上游异常", 200))
	})

	replayResp, err := srv.ReplayDeliveries(ctxA, &notificationv1.ReplayDeliveriesRequest{
		Ids: []int64{sentID.Int64(), otherTenantID.Int64(), failedID.Int64(), deadID.Int64()},
	})
	require.NoError(t, err)
	require.Equal(t, int32(1), replayResp.Succeeded)
	require.Equal(t, int32(3), replayResp.Failed)
	require.Len(t, replayResp.Results, 4)
	require.False(t, replayResp.Results[0].Ok)
	require.Contains(t, replayResp.Results[0].ErrorMessage, "48713")
	require.False(t, replayResp.Results[1].Ok)
	require.Equal(t, "NOT_FOUND", replayResp.Results[1].Status)
	require.True(t, replayResp.Results[2].Ok)
	require.Equal(t, model.NotifDeliverySent, replayResp.Results[2].Status)
	require.False(t, replayResp.Results[3].Ok)
	require.NotContains(t, replayResp.Results[3].ErrorMessage, "ops@example.com")
	require.LessOrEqual(t, len([]rune(replayResp.Results[3].ErrorMessage)), 500)
	require.Equal(t, 1, emailReplays)
	require.Equal(t, 1, webhookReplays)

	// 校验数据库状态与重试次数更新。
	var updatedFailed, updatedDead model.NotifDelivery
	require.NoError(t, db.First(&updatedFailed, "id = ?", failedID).Error)
	require.Equal(t, model.NotifDeliverySent, updatedFailed.DeliveryStatus)
	require.Equal(t, int32(2), updatedFailed.RetryCount)
	require.NoError(t, db.First(&updatedDead, "id = ?", deadID).Error)
	require.Equal(t, model.NotifDeliveryDeadLetter, updatedDead.DeliveryStatus)
	require.Equal(t, int32(4), updatedDead.RetryCount)
}

// TestDeliveryServer_DefaultReplay_NoStub 验证不注入 SetDeliveryReplayer 时的真实默认重放：
// - WEBHOOK 成功直发且无重复 SENT 行
// - WEBHOOK 停用或 SSRF 拦截不误标 SENT
// - EMAIL 无发送器/抑制不误标 SENT（杜绝假阳性）
func TestDeliveryServer_DefaultReplay_NoStub(t *testing.T) {
	kr, err := webhook.NewKeyring("k1", map[string]string{"k1": testBase64Key(t)})
	require.NoError(t, err)

	var webhookHits int
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		webhookHits++
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"code":0}`))
	}))
	defer ts.Close()

	srv, db := newWebhookTestServer(t, kr, true)
	srv.ResolveTargets = func(context.Context, string, *notificationv1.NotificationAudience) ([]ResolvedTarget, error) {
		return []ResolvedTarget{{UserID: 701, Email: "alice@example.com", PreferredLocale: LocaleZhCN}}, nil
	}
	SetMailSender(srv, nil)

	tCtx := tenant.WithTenant(context.Background(), "000000")
	userCtx := jwt.WithClaims(tCtx, &jwt.BladeClaims{TenantID: "000000", UserID: 1})
	now := time.Now().UTC()

	audJSON, _ := json.Marshal(StoredAudience{UserIDs: []int64{701}})
	varsJSON, _ := json.Marshal(map[string]string{"refund_id": "1001", "amount_yuan": "10.00", "points_yuan": "0.00"})
	eventID := snowflake.NextID()
	require.NoError(t, db.WithContext(tCtx).Create(&model.NotifEventRecord{
		ID: eventID, IdempotencyKey: "k-replay-default", EventCode: EventCommerceRefundPending,
		AudienceJSON: string(audJSON), VarsJSON: string(varsJSON), LocaleHint: LocaleZhCN,
		DispatchState: model.NotifDispatchAccepted, TenantID: "000000",
		CreateTime: now, UpdateTime: now, Status: 1,
	}).Error)

	// 1. 启用中的 Webhook 通道（经真实 SaveWebhookChannel 写入加密 URL）。
	okCh, err := srv.SaveWebhookChannel(userCtx, &notificationv1.SaveWebhookChannelRequest{
		Name:        "ok-wh",
		Driver:      model.WebhookDriverGeneric,
		EndpointUrl: ts.URL + "/hook",
		EventCodes:  []string{EventCommerceRefundPending},
		Status:      1,
	})
	require.NoError(t, err)
	okChID := snowflake.ID(okCh.Id)

	// 2. 已停用的 Webhook 通道。
	offCh, err := srv.SaveWebhookChannel(userCtx, &notificationv1.SaveWebhookChannelRequest{
		Name:        "off-wh",
		Driver:      model.WebhookDriverGeneric,
		EndpointUrl: ts.URL + "/hook-off",
		EventCodes:  []string{EventCommerceRefundPending},
		Status:      2,
	})
	require.NoError(t, err)
	disabledChID := snowflake.ID(offCh.Id)

	whOKDeliveryID := snowflake.NextID()
	whOffDeliveryID := snowflake.NextID()
	emailDeliveryID := snowflake.NextID()
	for _, d := range []model.NotifDelivery{
		{
			ID: whOKDeliveryID, EventRecordID: eventID, EventCode: EventCommerceRefundPending,
			Channel: ChannelWebhook, TargetType: WebhookTargetType, TargetID: okChID, TargetMasked: "127.0.0.1",
			DeliveryStatus: model.NotifDeliveryDeadLetter, TenantID: "000000", CreateTime: now, UpdateTime: now, Status: 1,
		},
		{
			ID: whOffDeliveryID, EventRecordID: eventID, EventCode: EventCommerceRefundPending,
			Channel: ChannelWebhook, TargetType: WebhookTargetType, TargetID: disabledChID, TargetMasked: "127.0.0.1",
			DeliveryStatus: model.NotifDeliveryFailed, TenantID: "000000", CreateTime: now, UpdateTime: now, Status: 1,
		},
		{
			ID: emailDeliveryID, EventRecordID: eventID, EventCode: EventCommerceRefundPending,
			Channel: ChannelEmail, TargetType: "USER", TargetID: 701, TargetMasked: "a***@example.com",
			DeliveryStatus: model.NotifDeliveryDeadLetter, TenantID: "000000", CreateTime: now, UpdateTime: now, Status: 1,
		},
	} {
		require.NoError(t, db.WithContext(tCtx).Create(&d).Error)
	}

	resp, err := srv.ReplayDeliveries(userCtx, &notificationv1.ReplayDeliveriesRequest{
		Ids: []int64{whOKDeliveryID.Int64(), whOffDeliveryID.Int64(), emailDeliveryID.Int64()},
	})
	require.NoError(t, err)
	require.Equal(t, int32(1), resp.Succeeded)
	require.Equal(t, int32(2), resp.Failed)
	require.Equal(t, 1, webhookHits)

	require.True(t, resp.Results[0].Ok)
	require.Equal(t, model.NotifDeliverySent, resp.Results[0].Status)

	require.False(t, resp.Results[1].Ok)
	require.Equal(t, model.NotifDeliverySuppressed, resp.Results[1].Status)

	require.False(t, resp.Results[2].Ok)
	require.NotEqual(t, model.NotifDeliverySent, resp.Results[2].Status)

	// 确认 DB 中仅 whOKDeliveryID 变为 SENT 且无重复 SENT 行。
	var sentCount int64
	require.NoError(t, db.WithContext(tCtx).Model(&model.NotifDelivery{}).
		Where("event_record_id = ? AND delivery_status = ? AND is_deleted = 0", eventID, model.NotifDeliverySent).
		Count(&sentCount).Error)
	require.Equal(t, int64(1), sentCount)

	var emailRow model.NotifDelivery
	require.NoError(t, db.WithContext(tCtx).First(&emailRow, "id = ?", emailDeliveryID).Error)
	require.Equal(t, model.NotifDeliveryDeadLetter, emailRow.DeliveryStatus)
}

// TestDeliveryServer_SingleEmailReplay_DoesNotAffectOtherRecipients 验证多接收人事件仅重放单个失败用户时，
// 绝不重发其他用户、不产生额外 SUPPRESSED/FAILED/SENT 审计行。
func TestDeliveryServer_SingleEmailReplay_DoesNotAffectOtherRecipients(t *testing.T) {
	db := newNotifTestDB(t)
	srv := NewNotificationServer(&svc.ServiceContext{DB: db})

	var requestedUserIDs [][]int64
	srv.ResolveTargets = func(_ context.Context, _ string, aud *notificationv1.NotificationAudience) ([]ResolvedTarget, error) {
		copied := append([]int64(nil), aud.GetUserIds()...)
		requestedUserIDs = append(requestedUserIDs, copied)
		// 即使模拟解析器误返回全部接收人，重放逻辑也必须仅投递 row.TargetID。
		return []ResolvedTarget{
			{UserID: 801, Email: "u1@example.com", PreferredLocale: LocaleZhCN},
			{UserID: 802, Email: "u2@example.com", PreferredLocale: LocaleZhCN},
		}, nil
	}
	var sentTo []string
	SetMailSender(srv, func(_ context.Context, req *mailv1.SendMailRequest) (*mailv1.SendMailResponse, error) {
		sentTo = append(sentTo, req.GetTo())
		return &mailv1.SendMailResponse{ProviderMessageId: "msg-u2", LatencyMs: 12}, nil
	})

	tCtx := tenant.WithTenant(context.Background(), "000000")
	adminCtx := jwt.WithClaims(tCtx, &jwt.BladeClaims{TenantID: "000000", UserID: 1})
	now := time.Now().UTC()

	audJSON, _ := json.Marshal(StoredAudience{UserIDs: []int64{801, 802}})
	varsJSON, _ := json.Marshal(map[string]string{"refund_id": "2001", "amount_yuan": "20.00", "points_yuan": "0.00"})
	eventID := snowflake.NextID()
	require.NoError(t, db.WithContext(tCtx).Create(&model.NotifEventRecord{
		ID: eventID, IdempotencyKey: "k-multi-email", EventCode: EventCommerceRefundPending,
		AudienceJSON: string(audJSON), VarsJSON: string(varsJSON), LocaleHint: LocaleZhCN,
		DispatchState: model.NotifDispatchAccepted, TenantID: "000000",
		CreateTime: now, UpdateTime: now, Status: 1,
	}).Error)

	u1SentID := snowflake.NextID()
	u2FailedID := snowflake.NextID()
	require.NoError(t, db.WithContext(tCtx).Create(&model.NotifDelivery{
		ID: u1SentID, EventRecordID: eventID, EventCode: EventCommerceRefundPending,
		Channel: ChannelEmail, TargetType: "USER", TargetID: 801, TargetMasked: "u***@example.com",
		DeliveryStatus: model.NotifDeliverySent, TenantID: "000000", CreateTime: now, UpdateTime: now, Status: 1,
	}).Error)
	require.NoError(t, db.WithContext(tCtx).Create(&model.NotifDelivery{
		ID: u2FailedID, EventRecordID: eventID, EventCode: EventCommerceRefundPending,
		Channel: ChannelEmail, TargetType: "USER", TargetID: 802, TargetMasked: "u***@example.com",
		DeliveryStatus: model.NotifDeliveryFailed, ErrorMessage: "smtp timeout", TenantID: "000000", CreateTime: now, UpdateTime: now, Status: 1,
	}).Error)

	resp, err := srv.ReplayDeliveries(adminCtx, &notificationv1.ReplayDeliveriesRequest{
		Ids: []int64{u2FailedID.Int64()},
	})
	require.NoError(t, err)
	require.Equal(t, int32(1), resp.Succeeded)
	require.Equal(t, int32(0), resp.Failed)
	require.Equal(t, [][]int64{{802}}, requestedUserIDs)
	require.Equal(t, []string{"u2@example.com"}, sentTo)

	var allRows []model.NotifDelivery
	require.NoError(t, db.WithContext(tCtx).Where("event_record_id = ? AND is_deleted = 0", eventID).Find(&allRows).Error)
	require.Len(t, allRows, 2, "must update in place without inserting extra SUPPRESSED/SENT rows")

	var updatedU2 model.NotifDelivery
	require.NoError(t, db.WithContext(tCtx).First(&updatedU2, "id = ?", u2FailedID).Error)
	require.Equal(t, model.NotifDeliverySent, updatedU2.DeliveryStatus)
	require.Equal(t, int32(1), updatedU2.RetryCount)
	require.Equal(t, "msg-u2", updatedU2.ProviderReceipt)
}

// TestDeliveryServer_SingleInboxReplay_DoesNotAffectOtherRecipients 验证多接收人事件仅重放单个站内信失败记录时不波及其他用户。
func TestDeliveryServer_SingleInboxReplay_DoesNotAffectOtherRecipients(t *testing.T) {
	db := newNotifTestDB(t)
	srv := NewNotificationServer(&svc.ServiceContext{DB: db})

	var requestedUserIDs [][]int64
	srv.ResolveTargets = func(_ context.Context, _ string, aud *notificationv1.NotificationAudience) ([]ResolvedTarget, error) {
		requestedUserIDs = append(requestedUserIDs, append([]int64(nil), aud.GetUserIds()...))
		return []ResolvedTarget{
			{UserID: 901, PreferredLocale: LocaleZhCN},
			{UserID: 902, PreferredLocale: LocaleZhCN},
		}, nil
	}

	tCtx := tenant.WithTenant(context.Background(), "000000")
	adminCtx := jwt.WithClaims(tCtx, &jwt.BladeClaims{TenantID: "000000", UserID: 1})
	now := time.Now().UTC()

	audJSON, _ := json.Marshal(StoredAudience{UserIDs: []int64{901, 902}})
	varsJSON, _ := json.Marshal(map[string]string{"refund_id": "2002", "amount_yuan": "30.00", "points_yuan": "0.00"})
	eventID := snowflake.NextID()
	require.NoError(t, db.WithContext(tCtx).Create(&model.NotifEventRecord{
		ID: eventID, IdempotencyKey: "k-multi-inbox", EventCode: EventCommerceRefundPending,
		AudienceJSON: string(audJSON), VarsJSON: string(varsJSON), LocaleHint: LocaleZhCN,
		DispatchState: model.NotifDispatchAccepted, TenantID: "000000",
		CreateTime: now, UpdateTime: now, Status: 1,
	}).Error)

	u2FailedID := snowflake.NextID()
	require.NoError(t, db.WithContext(tCtx).Create(&model.NotifDelivery{
		ID: u2FailedID, EventRecordID: eventID, EventCode: EventCommerceRefundPending,
		Channel: ChannelInbox, TargetType: "USER", TargetID: 902, TargetMasked: "user:902",
		DeliveryStatus: model.NotifDeliveryFailed, ErrorMessage: "db timeout", TenantID: "000000", CreateTime: now, UpdateTime: now, Status: 1,
	}).Error)

	resp, err := srv.ReplayDeliveries(adminCtx, &notificationv1.ReplayDeliveriesRequest{
		Ids: []int64{u2FailedID.Int64()},
	})
	require.NoError(t, err)
	require.Equal(t, int32(1), resp.Succeeded)
	require.Equal(t, int32(0), resp.Failed)
	require.Equal(t, [][]int64{{902}}, requestedUserIDs)

	var inboxItems []model.InboxItem
	require.NoError(t, db.WithContext(tCtx).Find(&inboxItems).Error)
	require.Len(t, inboxItems, 1)
	require.Equal(t, snowflake.ID(902), inboxItems[0].RecipientUserID)

	var allRows []model.NotifDelivery
	require.NoError(t, db.WithContext(tCtx).Where("event_record_id = ? AND is_deleted = 0", eventID).Find(&allRows).Error)
	require.Len(t, allRows, 1)
	require.Equal(t, model.NotifDeliverySent, allRows[0].DeliveryStatus)
}

// TestDeliveryServer_ManualReplay_BypassesDigest 验证配置了 DIGEST_5M 的用户在手动重放失败邮件时直接立即发信成功，不落入聚合桶。
func TestDeliveryServer_ManualReplay_BypassesDigest(t *testing.T) {
	db := newNotifTestDB(t)
	srv := NewNotificationServer(&svc.ServiceContext{DB: db})

	tCtx := tenant.WithTenant(context.Background(), "000000")
	adminCtx := jwt.WithClaims(tCtx, &jwt.BladeClaims{TenantID: "000000", UserID: 1})
	now := time.Now().UTC()

	// 配置目标用户开启 DIGEST_5M 聚合及全天免打扰，手动重放必须绕过二者立即发送。
	require.NoError(t, db.AutoMigrate(&model.NotifUserState{}, &model.NotifDigestBucket{}))
	require.NoError(t, db.WithContext(tCtx).Create(&model.NotificationPreference{
		ID: snowflake.NextID(), UserID: 951, EventType: model.InboxEventPaymentRefundPending,
		InboxEnabled: true, EmailEnabled: true, EmailDigestMode: model.NotifEmailDigest5M,
		TenantID: "000000", CreateTime: now, UpdateTime: now, Status: 1,
	}).Error)
	require.NoError(t, db.WithContext(tCtx).Create(&model.NotifUserState{
		ID: snowflake.NextID(), UserID: 951,
		QuietHoursEnabled: true, QuietStartMin: 0, QuietEndMin: 1439, Timezone: "UTC",
		TenantID: "000000", CreateTime: now, UpdateTime: now, Status: 1,
	}).Error)

	srv.ResolveTargets = func(_ context.Context, _ string, _ *notificationv1.NotificationAudience) ([]ResolvedTarget, error) {
		return []ResolvedTarget{{UserID: 951, Email: "digest@example.com", PreferredLocale: LocaleZhCN}}, nil
	}
	var sentCount int
	SetMailSender(srv, func(_ context.Context, req *mailv1.SendMailRequest) (*mailv1.SendMailResponse, error) {
		sentCount++
		require.Equal(t, "digest@example.com", req.GetTo())
		return &mailv1.SendMailResponse{ProviderMessageId: "msg-digest-replay", LatencyMs: 8}, nil
	})

	audJSON, _ := json.Marshal(StoredAudience{UserIDs: []int64{951}})
	varsJSON, _ := json.Marshal(map[string]string{"refund_id": "3001", "amount_yuan": "50.00", "points_yuan": "0.00"})
	eventID := snowflake.NextID()
	require.NoError(t, db.WithContext(tCtx).Create(&model.NotifEventRecord{
		ID: eventID, IdempotencyKey: "k-digest-replay", EventCode: EventCommerceRefundPending,
		AudienceJSON: string(audJSON), VarsJSON: string(varsJSON), LocaleHint: LocaleZhCN,
		DispatchState: model.NotifDispatchAccepted, TenantID: "000000",
		CreateTime: now, UpdateTime: now, Status: 1,
	}).Error)

	failedID := snowflake.NextID()
	require.NoError(t, db.WithContext(tCtx).Create(&model.NotifDelivery{
		ID: failedID, EventRecordID: eventID, EventCode: EventCommerceRefundPending,
		Channel: ChannelEmail, TargetType: "USER", TargetID: 951, TargetMasked: "d***@example.com",
		DeliveryStatus: model.NotifDeliveryFailed, ErrorMessage: "previous failure",
		TenantID: "000000", CreateTime: now, UpdateTime: now, Status: 1,
	}).Error)

	resp, err := srv.ReplayDeliveries(adminCtx, &notificationv1.ReplayDeliveriesRequest{
		Ids: []int64{failedID.Int64()},
	})
	require.NoError(t, err)
	require.Equal(t, int32(1), resp.Succeeded)
	require.Equal(t, int32(0), resp.Failed)
	require.True(t, resp.Results[0].Ok)
	require.Equal(t, model.NotifDeliverySent, resp.Results[0].Status)
	require.Equal(t, 1, sentCount)

	var bucketCount int64
	require.NoError(t, db.WithContext(tCtx).Model(&model.NotifDigestBucket{}).Count(&bucketCount).Error)
	require.Equal(t, int64(0), bucketCount, "manual replay must bypass digest bucket")

	var updated model.NotifDelivery
	require.NoError(t, db.WithContext(tCtx).First(&updated, "id = ?", failedID).Error)
	require.Equal(t, model.NotifDeliverySent, updated.DeliveryStatus)
	require.Equal(t, int32(1), updated.RetryCount)
	require.Equal(t, "msg-digest-replay", updated.ProviderReceipt)
}
