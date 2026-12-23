package notification

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/api/events"
	notificationv1 "github.com/go-blade/api/proto/notification/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/desk/internal/config"
	"github.com/go-blade/services/desk/internal/model"
	"github.com/go-blade/services/desk/internal/svc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

func newNotifTestDB(t *testing.T) *gorm.DB {
	t.Helper()
	dsn := "file:" + t.Name() + "?mode=memory&cache=shared"
	db, err := gorm.Open(sqlite.Open(dsn), &gorm.Config{
		Logger: gormlogger.Default.LogMode(gormlogger.Silent),
	})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.Use(database.NewAuditPlugin()))
	require.NoError(t, db.AutoMigrate(
		&model.InboxItem{},
		&model.NotificationPreference{},
		&model.NotifEventRecord{},
		&model.NotifTemplate{},
		&model.NotifDelivery{},
		&mq.OutboxRecord{},
	))
	return db
}

func notifUserCtx(tenantID string, userID int64) context.Context {
	return jwt.WithClaims(tenant.WithTenant(context.Background(), tenantID), &jwt.BladeClaims{
		TenantID: tenantID,
		UserID:   userID,
		DeptID:   100,
		RoleID:   "1",
		RoleName: "administrator",
		Account:  "admin",
		UserName: "Admin",
	})
}

func assertBizCode(t *testing.T, err error, wantCode int) {
	t.Helper()
	require.Error(t, err)
	gotCode, _, ok := xerr.ParseGrpcBizError(status.Convert(err).Message())
	require.True(t, ok, "expected encoded biz error, got %v", err)
	assert.Equal(t, wantCode, gotCode)
}

func TestCatalog_AndLegacyMapping(t *testing.T) {
	all := AllEvents()
	assert.Len(t, all, 5)
	assert.True(t, IsMandatoryEventCode(EventCommerceRefundResult))
	assert.True(t, IsMandatoryEventCode(EventCommerceDirectFallback))
	assert.False(t, IsMandatoryEventCode(EventCommerceRefundPending))
	assert.True(t, IsMandatoryLegacyEventType(model.InboxEventPaymentRefundResult))
	assert.False(t, IsMandatoryLegacyEventType(model.InboxEventPaymentRefundPending))

	code, ok := EventCodeFromLegacyType(model.InboxEventDirectPurchaseFallback)
	assert.True(t, ok)
	assert.Equal(t, EventCommerceDirectFallback, code)
}

func TestTemplates_SavePreviewOptimisticLockAndSanitize(t *testing.T) {
	db := newNotifTestDB(t)
	svcCtx := svc.NewServiceContext(config.Config{})
	svcCtx.DB = db
	svcCtx.StopOutboxRelay()
	srv := NewNotificationServer(svcCtx)

	ctx := notifUserCtx("100001", 9001)

	listResp, err := srv.ListTemplates(ctx, &notificationv1.ListTemplatesRequest{
		EventCode: EventCommerceRefundPending,
		Channel:   ChannelEmail,
		Locale:    LocaleZhCN,
	})
	require.NoError(t, err)
	require.Len(t, listResp.Records, 1)
	assert.False(t, listResp.Records[0].IsCustomized)
	assert.Equal(t, int64(0), listResp.Records[0].LockVersion)

	// 未知变量保存拦截 (48705)
	_, err = srv.SaveTemplate(ctx, &notificationv1.SaveTemplateRequest{
		EventCode: EventCommerceRefundPending,
		Channel:   ChannelEmail,
		Locale:    LocaleZhCN,
		TitleTpl:  "待审核 {{unknown_var}}",
		BodyTpl:   "内容",
		Format:    FormatText,
	})
	assertBizCode(t, err, xerr.NotifTemplateInvalid)

	// 缺失必选变量保存拦截 (48705)
	_, err = srv.SaveTemplate(ctx, &notificationv1.SaveTemplateRequest{
		EventCode: EventCommerceRefundPending,
		Channel:   ChannelEmail,
		Locale:    LocaleZhCN,
		TitleTpl:  "待审核 {{refund_id}}",
		BodyTpl:   "缺少金额必选变量",
		Format:    FormatText,
	})
	assertBizCode(t, err, xerr.NotifTemplateInvalid)

	// P1-1: HTML5 AST 白名单清洗器防 XSS 绕过回归
	for _, tc := range []struct {
		name      string
		input     string
		forbidden []string
	}{
		{
			name:      "slash-separated onerror",
			input:     `<img/onerror=alert(1)>`,
			forbidden: []string{"onerror", "alert"},
		},
		{
			name:      "entity-encoded javascript uri",
			input:     `<a href="&#106;avascript:alert(1)">click</a>`,
			forbidden: []string{"javascript", "href=", "alert"},
		},
		{
			name:      "nested script tag reconstruction",
			input:     `<scr<script>ipt>alert(1)</scr</script>ipt>`,
			forbidden: []string{"<script"},
		},
		{
			name:      "nested empty script tag reconstruction",
			input:     `<scr<script></script>ipt>alert(1)</script>`,
			forbidden: []string{"<script"},
		},
	} {
		cleaned := SanitizeHTMLFragment(tc.input)
		lower := strings.ToLower(cleaned)
		for _, bad := range tc.forbidden {
			assert.NotContains(t, lower, bad, "case %s: %q should not contain %q", tc.name, cleaned, bad)
		}
	}

	// 预览报告缺失必选变量并清洗 XSS + 防 header 注入 + 防 javascript: URL
	prev, err := srv.PreviewTemplate(ctx, &notificationv1.PreviewTemplateRequest{
		EventCode:    EventCommerceRefundPending,
		Channel:      ChannelEmail,
		Locale:       LocaleZhCN,
		TitleTpl:     "标题 {{refund_id}}",
		BodyTpl:      `<p onclick="alert(1)">退款 {{refund_id}}</p><script>alert(2)</script><a href="javascript:alert(3)">link</a>`,
		ActionUrlTpl: "/commerce/orders?refund_id={{refund_id}}",
		Format:       FormatHTML,
		Variables:    map[string]string{"refund_id": "<b>123</b>"},
	})
	require.NoError(t, err)
	assert.Contains(t, prev.MissingRequiredVariables, "amount_yuan")
	assert.NotContains(t, strings.ToLower(prev.Body), "<script")
	assert.NotContains(t, strings.ToLower(prev.Body), "onclick=")
	assert.NotContains(t, strings.ToLower(prev.Body), "javascript:")
	assert.Contains(t, prev.Body, "&lt;b&gt;123&lt;/b&gt;")

	// 正常保存覆写（HTML 落库前清洗）
	saved, err := srv.SaveTemplate(ctx, &notificationv1.SaveTemplateRequest{
		EventCode:    EventCommerceRefundPending,
		Channel:      ChannelEmail,
		Locale:       LocaleZhCN,
		TitleTpl:     "自定义待审核 {{refund_id}}",
		BodyTpl:      `<p>金额 {{amount_yuan}}</p><script>bad()</script>`,
		ActionUrlTpl: "/commerce/orders?id={{refund_id}}",
		Format:       FormatHTML,
		LockVersion:  0,
	})
	require.NoError(t, err)
	assert.True(t, saved.IsCustomized)
	assert.Equal(t, int64(1), saved.LockVersion)
	assert.NotContains(t, strings.ToLower(saved.BodyTpl), "<script")

	// 陈旧 lock_version 冲突 (48706)
	_, err = srv.SaveTemplate(ctx, &notificationv1.SaveTemplateRequest{
		EventCode:   EventCommerceRefundPending,
		Channel:     ChannelEmail,
		Locale:      LocaleZhCN,
		TitleTpl:    "旧版本覆盖 {{refund_id}}",
		BodyTpl:     "金额 {{amount_yuan}}",
		Format:      FormatText,
		LockVersion: 0,
	})
	assertBizCode(t, err, xerr.NotifTemplateConflict)

	// 正确 lock_version 更新递增
	updated, err := srv.SaveTemplate(ctx, &notificationv1.SaveTemplateRequest{
		EventCode:   EventCommerceRefundPending,
		Channel:     ChannelEmail,
		Locale:      LocaleZhCN,
		TitleTpl:    "新版待审核 {{refund_id}}",
		BodyTpl:     "金额 {{amount_yuan}}",
		Format:      FormatText,
		LockVersion: 1,
	})
	require.NoError(t, err)
	assert.Equal(t, int64(2), updated.LockVersion)

	// 陈旧 lock_version 恢复默认冲突 (48706)
	_, err = srv.ResetTemplate(ctx, &notificationv1.ResetTemplateRequest{
		EventCode:   EventCommerceRefundPending,
		Channel:     ChannelEmail,
		Locale:      LocaleZhCN,
		LockVersion: 1,
	})
	assertBizCode(t, err, xerr.NotifTemplateConflict)

	// 恢复默认
	reset, err := srv.ResetTemplate(ctx, &notificationv1.ResetTemplateRequest{
		EventCode:   EventCommerceRefundPending,
		Channel:     ChannelEmail,
		Locale:      LocaleZhCN,
		LockVersion: 2,
	})
	require.NoError(t, err)
	assert.False(t, reset.IsCustomized)
	assert.Equal(t, int64(0), reset.LockVersion)
}

func TestDispatchEvent_IdempotencyConflictAndRealtimeDelivery(t *testing.T) {
	db := newNotifTestDB(t)
	svcCtx := svc.NewServiceContext(config.Config{})
	svcCtx.DB = db
	svcCtx.StartOutboxRelay(context.Background())
	defer svcCtx.StopOutboxRelay()

	srv := NewNotificationServer(svcCtx)
	pushedCh := make(chan events.InboxPushedEvent, 8)
	require.NoError(t, svcCtx.MQBroker.Subscribe(events.TopicInboxPushed, func(_ context.Context, msg mq.Message) error {
		var ev events.InboxPushedEvent
		if err := msg.DecodeJSON(&ev); err == nil {
			pushedCh <- ev
		}
		return nil
	}, mq.WithBroadcast()))

	const tenantID = "100001"
	mCtx := tenant.WithTenant(context.Background(), tenantID)
	bizID := snowflake.NextID().Int64()

	// 非法事件编码 -> 48701
	_, err := srv.DispatchEvent(mCtx, &notificationv1.DispatchEventRequest{
		TenantId:       tenantID,
		IdempotencyKey: "k-bad-ev",
		EventCode:      "unknown.event",
		Audience:       &notificationv1.NotificationAudience{UserIds: []int64{101}},
	})
	assertBizCode(t, err, xerr.NotifEventUnsupported)

	// 空受众 -> 48703
	_, err = srv.DispatchEvent(mCtx, &notificationv1.DispatchEventRequest{
		TenantId:       tenantID,
		IdempotencyKey: "k-empty-aud",
		EventCode:      EventCommerceRefundPending,
	})
	assertBizCode(t, err, xerr.NotifAudienceEmpty)

	// 未知变量 -> 48705
	_, err = srv.DispatchEvent(mCtx, &notificationv1.DispatchEventRequest{
		TenantId:       tenantID,
		IdempotencyKey: "k-bad-var",
		EventCode:      EventCommerceRefundPending,
		Audience:       &notificationv1.NotificationAudience{UserIds: []int64{101}},
		Vars:           map[string]string{"secret_token": "oops"},
	})
	assertBizCode(t, err, xerr.NotifTemplateInvalid)

	// 跨租户拒绝
	_, err = srv.DispatchEvent(mCtx, &notificationv1.DispatchEventRequest{
		TenantId:       "100002",
		IdempotencyKey: "k-cross",
		EventCode:      EventCommerceRefundPending,
		Audience:       &notificationv1.NotificationAudience{UserIds: []int64{101}},
	})
	require.Error(t, err)
	assert.Equal(t, codes.PermissionDenied, status.Code(err))

	// 预置 102 关闭了非强触达事件站内信
	require.NoError(t, db.WithContext(mCtx).Create(&model.NotificationPreference{
		ID:           snowflake.NextID(),
		UserID:       102,
		EventType:    model.InboxEventPaymentRefundPending,
		InboxEnabled: false,
		EmailEnabled: false,
		TenantID:     tenantID,
		CreateTime:   time.Now().UTC(),
		UpdateTime:   time.Now().UTC(),
		Status:       1,
		IsDeleted:    0,
	}).Error)

	// 首次合法派发
	req := &notificationv1.DispatchEventRequest{
		TenantId:       tenantID,
		IdempotencyKey: "refund_pending:9001",
		EventCode:      EventCommerceRefundPending,
		SourceService:  "commerce",
		BizType:        model.InboxBizTypePaymentRefund,
		BizId:          bizID,
		Audience:       &notificationv1.NotificationAudience{UserIds: []int64{101, 102, 101}},
		Vars: map[string]string{
			"refund_id":   "9001",
			"amount_yuan": "88.00",
			"points_yuan": "0.00",
		},
	}
	resp1, err := srv.DispatchEvent(mCtx, req)
	require.NoError(t, err)
	assert.False(t, resp1.Duplicate)
	assert.Equal(t, model.NotifDispatchDispatched, resp1.DispatchState)

	var pushed events.InboxPushedEvent
	select {
	case pushed = <-pushedCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for TopicInboxPushed")
	}
	require.Len(t, pushed.Recipients, 1)
	assert.Equal(t, int64(101), pushed.Recipients[0].RecipientUserID.Int64())
	assert.Greater(t, pushed.Recipients[0].SyncSeq, int64(0))

	// 校验投递审计：101 SENT、102 SUPPRESSED/PREFERENCE_OFF
	var deliveries []model.NotifDelivery
	require.NoError(t, db.WithContext(mCtx).Where("event_record_id = ?", resp1.EventRecordId).Find(&deliveries).Error)
	require.Len(t, deliveries, 2)
	statusByTarget := map[int64]model.NotifDelivery{}
	for _, d := range deliveries {
		statusByTarget[d.TargetID.Int64()] = d
	}
	assert.Equal(t, model.NotifDeliverySent, statusByTarget[101].DeliveryStatus)
	assert.Equal(t, model.NotifDeliverySuppressed, statusByTarget[102].DeliveryStatus)
	assert.Equal(t, "PREFERENCE_OFF", statusByTarget[102].SuppressReason)

	// 相同幂等键 + 相同载荷 -> 幂等命中 Duplicate=true
	respDup, err := srv.DispatchEvent(mCtx, req)
	require.NoError(t, err)
	assert.True(t, respDup.Duplicate)
	assert.Equal(t, resp1.EventRecordId, respDup.EventRecordId)

	// 相同幂等键 + 不同载荷摘要 -> 48702
	conflictReq := &notificationv1.DispatchEventRequest{
		TenantId:       tenantID,
		IdempotencyKey: "refund_pending:9001",
		EventCode:      EventCommerceRefundPending,
		SourceService:  "commerce",
		BizType:        model.InboxBizTypePaymentRefund,
		BizId:          bizID,
		Audience:       &notificationv1.NotificationAudience{UserIds: []int64{101, 102}},
		Vars: map[string]string{
			"refund_id":   "9001",
			"amount_yuan": "99.00",
			"points_yuan": "0.00",
		},
	}
	_, err = srv.DispatchEvent(mCtx, conflictReq)
	assertBizCode(t, err, xerr.NotifIdempotencyConflict)
}

func TestDispatchEvent_DefaultBizTypeAndIdempotentRace(t *testing.T) {
	db := newNotifTestDB(t)
	svcCtx := svc.NewServiceContext(config.Config{})
	svcCtx.DB = db
	svcCtx.StartOutboxRelay(context.Background())
	defer svcCtx.StopOutboxRelay()

	srv := NewNotificationServer(svcCtx)
	pushedCh := make(chan events.InboxPushedEvent, 8)
	require.NoError(t, svcCtx.MQBroker.Subscribe(events.TopicInboxPushed, func(_ context.Context, msg mq.Message) error {
		var ev events.InboxPushedEvent
		if err := msg.DecodeJSON(&ev); err == nil {
			pushedCh <- ev
		}
		return nil
	}, mq.WithBroadcast()))

	const tenantID = "100001"
	mCtx := tenant.WithTenant(context.Background(), tenantID)

	// 1. BizType 为空时，TopicInboxPushed.BizType 应使用规范化后的 event_code（截断至 32 字符）
	req := &notificationv1.DispatchEventRequest{
		TenantId:       tenantID,
		IdempotencyKey: "race-empty-biztype-1",
		EventCode:      EventCommerceRefundPending,
		Audience:       &notificationv1.NotificationAudience{UserIds: []int64{301}},
		Vars: map[string]string{
			"refund_id":   "777",
			"amount_yuan": "12.00",
			"points_yuan": "0.00",
		},
	}

	const workers = 6
	type res struct {
		resp *notificationv1.DispatchEventResponse
		err  error
	}
	ch := make(chan res, workers)
	for i := 0; i < workers; i++ {
		go func() {
			r, err := srv.DispatchEvent(mCtx, req)
			ch <- res{resp: r, err: err}
		}()
	}

	var firstID int64
	nonDup := 0
	for i := 0; i < workers; i++ {
		r := <-ch
		require.NoError(t, r.err)
		if firstID == 0 {
			firstID = r.resp.EventRecordId
		} else {
			assert.Equal(t, firstID, r.resp.EventRecordId)
		}
		if !r.resp.Duplicate {
			nonDup++
		}
	}
	assert.Equal(t, 1, nonDup)

	var pushed events.InboxPushedEvent
	select {
	case pushed = <-pushedCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for TopicInboxPushed")
	}
	assert.Equal(t, EventCommerceRefundPending, pushed.BizType)
}

func TestDispatchEvent_RejectsInvalidPriority(t *testing.T) {
	db := newNotifTestDB(t)
	svcCtx := svc.NewServiceContext(config.Config{})
	svcCtx.DB = db
	svcCtx.StopOutboxRelay()
	srv := NewNotificationServer(svcCtx)

	ctx := tenant.WithTenant(context.Background(), "100001")
	_, err := srv.DispatchEvent(ctx, &notificationv1.DispatchEventRequest{
		TenantId:       "100001",
		IdempotencyKey: "bad-prio-1",
		EventCode:      EventCommerceRefundPending,
		Priority:       "URGENT",
		Audience:       &notificationv1.NotificationAudience{UserIds: []int64{301}},
		Vars: map[string]string{
			"refund_id":   "777",
			"amount_yuan": "12.00",
		},
	})
	require.Error(t, err)
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}
