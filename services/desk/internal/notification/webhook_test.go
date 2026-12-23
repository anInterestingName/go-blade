package notification

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	notificationv1 "github.com/go-blade/api/proto/notification/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/httputil"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/desk/internal/config"
	"github.com/go-blade/services/desk/internal/model"
	"github.com/go-blade/services/desk/internal/notification/webhook"
	"github.com/go-blade/services/desk/internal/svc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

func testBase64Key(t *testing.T) string {
	t.Helper()
	buf := make([]byte, 32)
	_, err := rand.Read(buf)
	require.NoError(t, err)
	return base64.StdEncoding.EncodeToString(buf)
}

func newWebhookTestServer(t *testing.T, kr *webhook.Keyring, allowPrivate bool) (*NotificationServer, *gorm.DB) {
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
		&model.NotifWebhookChannel{},
		&model.NotifEventRecord{},
		&model.NotifTemplate{},
		&model.NotifDelivery{},
	))
	svcCtx := svc.NewServiceContext(config.Config{})
	svcCtx.DB = db
	svcCtx.StopOutboxRelay()
	srv := NewNotificationServer(svcCtx)
	srv.WebhookKeyring = kr
	srv.WebhookSSRFOption = httputil.RemoteEndpointOptions{
		AllowPrivateEndpoint: allowPrivate,
		SkipDNSLookup:        allowPrivate,
		EndpointName:         "Webhook 地址",
	}
	return srv, db
}

func TestWebhookKeyring_SealOpenAADAndClearBytes(t *testing.T) {
	k1 := testBase64Key(t)
	kr, err := webhook.NewKeyring("k1", map[string]string{"k1": k1})
	require.NoError(t, err)
	require.True(t, kr.Ready())

	chID := snowflake.NextID()
	keyID, ct, err := kr.Seal("100001", chID, "endpoint_url", "https://open.feishu.cn/open-apis/bot/v2/hook/secret-token")
	require.NoError(t, err)
	assert.Equal(t, "k1", keyID)

	plain, err := kr.Open("100001", chID, "endpoint_url", keyID, ct)
	require.NoError(t, err)
	assert.Equal(t, "https://open.feishu.cn/open-apis/bot/v2/hook/secret-token", string(plain))

	// 跨字段或跨租户篡改必须拒绝解密
	_, err = kr.Open("100001", chID, "signing_secret", keyID, ct)
	require.Error(t, err)
	_, err = kr.Open("100002", chID, "endpoint_url", keyID, ct)
	require.Error(t, err)

	webhook.ClearBytes(plain)
	for _, b := range plain {
		assert.Equal(t, byte(0), b)
	}
}

func TestWebhookDrivers_SignaturesAndSSRF(t *testing.T) {
	ts := time.Unix(1700000000, 0).UTC()
	secret := []byte("top-secret-key")
	msg := webhook.Message{
		EventCode: EventCommerceRefundPending,
		Title:     "退款待审核",
		Body:      "金额 ¥88.00",
		ActionURL: "/commerce/orders",
		Timestamp: ts,
		TraceID:   "trace-123",
	}
	ctx := context.Background()

	// 1. FEISHU interactive card + HMAC sign
	reqFeishu, err := webhook.BuildSignedRequest(ctx, model.WebhookDriverFeishu, "https://open.feishu.cn/hook/abc", secret, nil, msg)
	require.NoError(t, err)
	var feishuBody map[string]any
	require.NoError(t, json.NewDecoder(reqFeishu.Body).Decode(&feishuBody))
	assert.Equal(t, "interactive", feishuBody["msg_type"])
	assert.Equal(t, strconv.FormatInt(ts.Unix(), 10), feishuBody["timestamp"])
	assert.NotEmpty(t, feishuBody["sign"])

	// 2. DINGTALK markdown + query timestamp & sign
	reqDing, err := webhook.BuildSignedRequest(ctx, model.WebhookDriverDingTalk, "https://oapi.dingtalk.com/robot/send?access_token=t1", secret, nil, msg)
	require.NoError(t, err)
	assert.Equal(t, strconv.FormatInt(ts.UnixMilli(), 10), reqDing.URL.Query().Get("timestamp"))
	assert.NotEmpty(t, reqDing.URL.Query().Get("sign"))
	var dingBody map[string]any
	require.NoError(t, json.NewDecoder(reqDing.Body).Decode(&dingBody))
	assert.Equal(t, "markdown", dingBody["msgtype"])

	// 3. WECOM markdown
	reqWeCom, err := webhook.BuildSignedRequest(ctx, model.WebhookDriverWeCom, "https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=k1", nil, nil, msg)
	require.NoError(t, err)
	var wecomBody map[string]any
	require.NoError(t, json.NewDecoder(reqWeCom.Body).Decode(&wecomBody))
	assert.Equal(t, "markdown", wecomBody["msgtype"])

	// 4. GENERIC_WEBHOOK standard JSON + X-Blade-Signature-256 + X-Blade-Timestamp
	reqGen, err := webhook.BuildSignedRequest(ctx, model.WebhookDriverGeneric, "https://hooks.example.com/notify", secret, map[string]string{"X-Custom": "v1"}, msg)
	require.NoError(t, err)
	assert.Equal(t, "v1", reqGen.Header.Get("X-Custom"))
	tsHeader := reqGen.Header.Get("X-Blade-Timestamp")
	rawGen, err := io.ReadAll(reqGen.Body)
	require.NoError(t, err)
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(tsHeader + "."))
	mac.Write(rawGen)
	wantSig := "sha256=" + hex.EncodeToString(mac.Sum(nil))
	assert.Equal(t, wantSig, reqGen.Header.Get("X-Blade-Signature-256"))

	// 5. SSRF strict blocking
	strictOpts := httputil.RemoteEndpointOptions{AllowPrivateEndpoint: false, SkipDNSLookup: true}
	for _, badURL := range []string{
		"http://hooks.example.com/a",
		"https://127.0.0.1/hook",
		"https://10.0.0.1/hook",
		"https://169.254.169.254/latest/meta-data/",
		"https://user:pass@hooks.example.com/hook",
	} {
		err := webhook.ValidateEndpointURL(ctx, badURL, strictOpts)
		require.Error(t, err, "expected SSRF block for %s", badURL)
		ce, ok := err.(*xerr.CodeError)
		require.True(t, ok)
		assert.Equal(t, xerr.NotifWebhookSSRFBlocked, ce.GetCode())
	}

	// 6. Redirect blocked
	redirectSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://169.254.169.254/latest/meta-data/", http.StatusFound)
	}))
	defer redirectSrv.Close()
	allowOpts := httputil.RemoteEndpointOptions{AllowPrivateEndpoint: true, SkipDNSLookup: true}
	_, sendErr := webhook.Send(ctx, webhook.NewSafeHTTPClient(allowOpts), allowOpts, model.WebhookDriverGeneric, redirectSrv.URL, secret, nil, msg)
	require.Error(t, sendErr)
	ce, ok := sendErr.(*xerr.CodeError)
	require.True(t, ok)
	assert.Equal(t, xerr.NotifWebhookSSRFBlocked, ce.GetCode())
}

func TestWebhookServer_CRUDWriteOnlyTestAndAsyncWorker(t *testing.T) {
	// 密钥环不可用返回 48710
	noKeySrv, _ := newWebhookTestServer(t, nil, false)
	ctx := notifUserCtx("100001", 9001)
	_, err := noKeySrv.SaveWebhookChannel(ctx, &notificationv1.SaveWebhookChannelRequest{
		Name:        "no-key",
		Driver:      model.WebhookDriverGeneric,
		EndpointUrl: "https://hooks.example.com/test",
	})
	assertBizCode(t, err, xerr.NotifWebhookKeyringUnavailable)

	// 正常密钥环 + 本地测试接收端
	var hits atomic.Int32
	var lastSig string
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		lastSig = r.Header.Get("X-Blade-Signature-256")
		w.WriteHeader(http.StatusOK)
	}))
	defer receiver.Close()

	kr, err := webhook.NewKeyring("k1", map[string]string{"k1": testBase64Key(t)})
	require.NoError(t, err)
	srv, db := newWebhookTestServer(t, kr, true)

	// 新增通道（验证敏感字段只写不回显）
	created, err := srv.SaveWebhookChannel(ctx, &notificationv1.SaveWebhookChannelRequest{
		Name:          "运营告警机器人",
		Driver:        model.WebhookDriverGeneric,
		EndpointUrl:   receiver.URL + "/secret-path?token=super-secret-token",
		SigningSecret: "my-hmac-secret",
		CustomHeaders: `{"X-Team":"ops"}`,
		EventCodes:    []string{EventCommerceRefundPending},
		Status:        1,
	})
	require.NoError(t, err)
	assert.True(t, created.SecretConfigured)
	assert.True(t, created.CustomHeadersConfigured)
	assert.NotContains(t, created.EndpointHostMasked, "super-secret-token")
	assert.NotContains(t, created.EndpointHostMasked, "secret-path")
	assert.Equal(t, int64(1), created.LockVersion)

	// 同名重复 -> 48708
	_, err = srv.SaveWebhookChannel(ctx, &notificationv1.SaveWebhookChannelRequest{
		Name:        "运营告警机器人",
		Driver:      model.WebhookDriverWeCom,
		EndpointUrl: receiver.URL + "/other",
	})
	assertBizCode(t, err, xerr.NotifWebhookConflict)

	// 编辑留空 / "******" 保留原密文且递增 lock_version
	updated, err := srv.SaveWebhookChannel(ctx, &notificationv1.SaveWebhookChannelRequest{
		Id:            created.Id,
		Name:          "运营告警机器人-v2",
		Driver:        model.WebhookDriverGeneric,
		EndpointUrl:   "******",
		SigningSecret: "",
		CustomHeaders: "******",
		EventCodes:    []string{EventCommerceRefundPending},
		Status:        1,
		LockVersion:   1,
	})
	require.NoError(t, err)
	assert.Equal(t, int64(2), updated.LockVersion)
	assert.True(t, updated.SecretConfigured)
	assert.True(t, updated.CustomHeadersConfigured)

	// 陈旧 lock_version -> 48708
	_, err = srv.SaveWebhookChannel(ctx, &notificationv1.SaveWebhookChannelRequest{
		Id:          created.Id,
		Name:        "stale",
		Driver:      model.WebhookDriverGeneric,
		EventCodes:  []string{EventCommerceRefundPending},
		LockVersion: 1,
	})
	assertBizCode(t, err, xerr.NotifWebhookConflict)

	// 在线诊断 TestWebhookChannel
	testResp, err := srv.TestWebhookChannel(ctx, &notificationv1.TestWebhookChannelRequest{Id: created.Id})
	require.NoError(t, err)
	assert.True(t, testResp.Ok)
	assert.NotEmpty(t, lastSig)
	assert.NotContains(t, testResp.Summary, "super-secret-token")

	// 列表查询脱敏 + 诊断结果回写
	listResp, err := srv.ListWebhookChannels(ctx, &notificationv1.ListWebhookChannelsRequest{})
	require.NoError(t, err)
	require.Len(t, listResp.Records, 1)
	require.NotNil(t, listResp.Records[0].LastTestOk)
	assert.True(t, *listResp.Records[0].LastTestOk)

	// 异步投递 Worker：首次推送 1 次，重试幂等跳过
	now := time.Now().UTC().Truncate(time.Millisecond)
	evRec := model.NotifEventRecord{
		ID:             snowflake.NextID(),
		IdempotencyKey: "wh-ev-1",
		EventCode:      EventCommerceRefundPending,
		BizType:        "PAYMENT_REFUND",
		BizID:          1001,
		Priority:       PriorityP1,
		AudienceJSON:   `{"permission":"commerce:payment:refund"}`,
		VarsJSON:       `{"refund_id":"1001","amount_yuan":"66.00","points_yuan":"0.00","manual_confirm":"false"}`,
		DispatchState:  model.NotifDispatchAccepted,
		TenantID:       "100001",
		CreateTime:     now,
		UpdateTime:     now,
		Status:         1,
	}
	require.NoError(t, db.WithContext(ctx).Create(&evRec).Error)
	hitsBefore := hits.Load()
	require.NoError(t, srv.ProcessWebhookEvent(ctx, evRec.ID.Int64(), "100001"))
	assert.Equal(t, hitsBefore+1, hits.Load())

	// 重试相同事件跳过已 SENT 通道
	require.NoError(t, srv.ProcessWebhookEvent(ctx, evRec.ID.Int64(), "100001"))
	assert.Equal(t, hitsBefore+1, hits.Load())

	// 频控拦截记录 SUPPRESSED / RATE_LIMITED
	evRec2 := evRec
	evRec2.ID = snowflake.NextID()
	evRec2.IdempotencyKey = "wh-ev-2"
	require.NoError(t, db.WithContext(ctx).Create(&evRec2).Error)
	srv.WebhookRateLimitCheck = func(context.Context, string, int64, string) bool { return false }
	require.NoError(t, srv.ProcessWebhookEvent(ctx, evRec2.ID.Int64(), "100001"))
	assert.Equal(t, hitsBefore+1, hits.Load())
	var suppressed model.NotifDelivery
	require.NoError(t, db.WithContext(ctx).
		Where("event_record_id = ? AND channel = ?", evRec2.ID, ChannelWebhook).
		First(&suppressed).Error)
	assert.Equal(t, model.NotifDeliverySuppressed, suppressed.DeliveryStatus)
	assert.Equal(t, "RATE_LIMITED", suppressed.SuppressReason)

	// 陈旧 lock_version 删除通道冲突 -> 48708
	_, err = srv.DeleteWebhookChannel(ctx, &notificationv1.DeleteWebhookChannelRequest{
		Id:          created.Id,
		LockVersion: 1,
	})
	assertBizCode(t, err, xerr.NotifWebhookConflict)

	// 删除通道
	delResp, err := srv.DeleteWebhookChannel(ctx, &notificationv1.DeleteWebhookChannelRequest{
		Id:          created.Id,
		LockVersion: 2,
	})
	require.NoError(t, err)
	assert.True(t, delResp.Deleted)
	_, err = srv.TestWebhookChannel(ctx, &notificationv1.TestWebhookChannelRequest{Id: created.Id})
	assertBizCode(t, err, xerr.NotifWebhookNotFound)
}

func TestWebhook_AllEventsEmptySubscriptionRetryDeadLetterAndBizErrors(t *testing.T) {
	// 1. 全部 5 个内置事件均启用 ChannelWebhook
	allEvents := AllEvents()
	require.Len(t, allEvents, 5)
	for _, def := range allEvents {
		assert.True(t, def.HasChannel(ChannelWebhook), "event %s must enable WEBHOOK channel", def.Code)
	}

	// 2. 飞书 / 钉钉 / 企业微信 HTTP 200 JSON 业务错误码识别
	allowOpts := httputil.RemoteEndpointOptions{AllowPrivateEndpoint: true, SkipDNSLookup: true}
	for _, tc := range []struct {
		name   string
		driver string
		body   string
	}{
		{"feishu code", model.WebhookDriverFeishu, `{"code":19001,"msg":"param invalid"}`},
		{"feishu StatusCode", model.WebhookDriverFeishu, `{"StatusCode":19024,"StatusMessage":"key words not match"}`},
		{"dingtalk errcode", model.WebhookDriverDingTalk, `{"errcode":310000,"errmsg":"sign not match"}`},
		{"wecom errcode", model.WebhookDriverWeCom, `{"errcode":93000,"errmsg":"invalid webhook url"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bizSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer bizSrv.Close()
			_, err := webhook.Send(context.Background(), webhook.NewSafeHTTPClient(allowOpts), allowOpts, tc.driver, bizSrv.URL, nil, nil, webhook.Message{
				EventCode: EventCommerceRefundPending,
				Title:     "t",
				Body:      "b",
			})
			require.Error(t, err)
			ce, ok := err.(*xerr.CodeError)
			require.True(t, ok)
			assert.Equal(t, xerr.NotifWebhookTestFailed, ce.GetCode())
		})
	}

	// 3. 空 event_codes 订阅全部事件 + River 重试原地更新单条记录并转 DEAD_LETTER
	var failHits atomic.Int32
	failSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		failHits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer failSrv.Close()

	kr, err := webhook.NewKeyring("k1", map[string]string{"k1": testBase64Key(t)})
	require.NoError(t, err)
	srv, db := newWebhookTestServer(t, kr, true)
	ctx := notifUserCtx("100001", 9001)

	ch, err := srv.SaveWebhookChannel(ctx, &notificationv1.SaveWebhookChannelRequest{
		Name:        "all-events-hook",
		Driver:      model.WebhookDriverGeneric,
		EndpointUrl: failSrv.URL + "/hook",
		EventCodes:  nil, // 空列表订阅全部事件
		Status:      1,
	})
	require.NoError(t, err)

	now := time.Now().UTC().Truncate(time.Millisecond)
	evRec := model.NotifEventRecord{
		ID:             snowflake.NextID(),
		IdempotencyKey: "wh-empty-sub-1",
		EventCode:      EventDeskNoticePublished,
		BizType:        "NOTICE",
		BizID:          2001,
		Priority:       PriorityP2,
		AudienceJSON:   `{"tenant_all":true}`,
		VarsJSON:       `{"notice_id":"2001","title":"维护公告","category":"1"}`,
		DispatchState:  model.NotifDispatchAccepted,
		TenantID:       "100001",
		CreateTime:     now,
		UpdateTime:     now,
		Status:         1,
	}
	require.NoError(t, db.WithContext(ctx).Create(&evRec).Error)

	// 第 1/2 次尝试 -> FAILED 且 retry_count 累加
	require.Error(t, srv.ProcessWebhookEvent(WithJobAttempt(ctx, 1, 3), evRec.ID.Int64(), "100001"))
	require.Error(t, srv.ProcessWebhookEvent(WithJobAttempt(ctx, 2, 3), evRec.ID.Int64(), "100001"))
	assert.Equal(t, int32(2), failHits.Load())

	var midRows []model.NotifDelivery
	require.NoError(t, db.WithContext(ctx).Where("event_record_id = ? AND channel = ? AND target_id = ?", evRec.ID, ChannelWebhook, ch.Id).Find(&midRows).Error)
	require.Len(t, midRows, 1)
	assert.Equal(t, model.NotifDeliveryFailed, midRows[0].DeliveryStatus)
	assert.Equal(t, int32(2), midRows[0].RetryCount)

	// 第 3 次终次尝试 -> DEAD_LETTER，单行 retry_count=3，dispatch_state=FAILED
	require.Error(t, srv.ProcessWebhookEvent(WithJobAttempt(ctx, 3, 3), evRec.ID.Int64(), "100001"))
	var finalRows []model.NotifDelivery
	require.NoError(t, db.WithContext(ctx).Where("event_record_id = ? AND channel = ? AND target_id = ?", evRec.ID, ChannelWebhook, ch.Id).Find(&finalRows).Error)
	require.Len(t, finalRows, 1)
	assert.Equal(t, model.NotifDeliveryDeadLetter, finalRows[0].DeliveryStatus)
	assert.Equal(t, int32(3), finalRows[0].RetryCount)

	var updatedEv model.NotifEventRecord
	require.NoError(t, db.WithContext(ctx).Where("id = ?", evRec.ID).First(&updatedEv).Error)
	assert.Equal(t, model.NotifDispatchFailed, updatedEv.DispatchState)
}
