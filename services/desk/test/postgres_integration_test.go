//go:build integration

// Package test 验证 PostgreSQL 版本化结构上的公告服务。
package test

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	deskv1 "github.com/go-blade/api/proto/desk/v1"
	notificationv1 "github.com/go-blade/api/proto/notification/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/httputil"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/migration/testkit"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/desk/internal/config"
	"github.com/go-blade/services/desk/internal/model"
	"github.com/go-blade/services/desk/internal/notification"
	"github.com/go-blade/services/desk/internal/notification/webhook"
	"github.com/go-blade/services/desk/internal/server"
	"github.com/go-blade/services/desk/internal/svc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/status"
)

// TestPostgreSQLDeskNotices 验证公告、租户隔离及事务消息。
func TestPostgreSQLDeskNotices(t *testing.T) {
	dir := filepath.Join("..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	exerciseNoticeWorkflow(t, testkit.PostgreSQLDatabase(t, dir))
}

// TestPostgreSQLDeskInbox 验证 PostgreSQL 真实约束下的定向收件箱、订阅偏好、幂等插入、批量消红点与 Outbox 事务一致。
func TestPostgreSQLDeskInbox(t *testing.T) {
	dir := filepath.Join("..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	exerciseInboxWorkflow(t, testkit.PostgreSQLDatabase(t, dir))
}

// TestPostgreSQLNoticeRead_15xNo42P10AndMsPrecision 验证 P0-3（pgx generic plan 零 42P10）与 P1-5（timestamp(3) 毫秒水位线精度）。
func TestPostgreSQLNoticeRead_15xNo42P10AndMsPrecision(t *testing.T) {
	dir := filepath.Join("..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	db := testkit.PostgreSQLDatabase(t, dir)
	svcCtx := svc.NewServiceContext(config.Config{})
	svcCtx.DB = db
	svcCtx.StopOutboxRelay()
	srv := server.NewDeskServer(svcCtx)

	const (
		tenantID = "000000"
		userID   = int64(88001)
	)
	ctx := jwt.WithClaims(tenant.WithTenant(context.Background(), tenantID), &jwt.BladeClaims{
		TenantID: tenantID,
		UserID:   userID,
		DeptID:   10,
		RoleName: "admin",
		Account:  "admin",
	})

	noticeID := snowflake.NextID()
	createdAt := time.Now().UTC().Truncate(time.Second).Add(600 * time.Millisecond)
	require.NoError(t, db.WithContext(database.WithSkipAudit(ctx)).Create(&model.Notice{
		ID:          noticeID,
		TenantID:    tenantID,
		Title:       "毫秒精度公告",
		Category:    1,
		ReleaseTime: createdAt.Format("2006-01-02 15:04:05"),
		Status:      1,
		CreateTime:  createdAt,
		UpdateTime:  createdAt,
	}).Error)

	// 1. 连续 15 次调用 MarkNoticeRead，验证 pgx 切 generic plan 后零 SQLSTATE 42P10。
	for i := 1; i <= 15; i++ {
		resp, err := srv.MarkNoticeRead(ctx, &deskv1.MarkNoticeReadRequest{NoticeId: noticeID.Int64()})
		require.NoError(t, err, "MarkNoticeRead call #%d failed", i)
		assert.Equal(t, int64(0), resp.UnreadCount)
	}

	// 2. 验证 blade_notice.create_time 保持毫秒精度且 MarkAllNoticesRead 水位线无四舍五入漏读。
	var stored model.Notice
	require.NoError(t, db.WithContext(ctx).Where("id = ?", noticeID).First(&stored).Error)
	assert.Equal(t, 600, stored.CreateTime.UTC().Nanosecond()/1e6, "blade_notice.create_time must preserve milliseconds")

	n2ID := snowflake.NextID()
	t2 := time.Now().UTC().Truncate(time.Millisecond)
	require.NoError(t, db.WithContext(database.WithSkipAudit(ctx)).Create(&model.Notice{
		ID:          n2ID,
		TenantID:    tenantID,
		Title:       "最新未读公告",
		Category:    1,
		ReleaseTime: t2.Format("2006-01-02 15:04:05"),
		Status:      1,
		CreateTime:  t2,
		UpdateTime:  t2,
	}).Error)

	allResp, err := srv.MarkAllNoticesRead(ctx, &deskv1.MarkAllNoticesReadRequest{})
	require.NoError(t, err)
	assert.Equal(t, int64(0), allResp.UnreadCount)
}

// TestPostgreSQLNotif_SyncSeqDispatchWebhookDigestAndReplay 验证真实 PG 下 sync_seq、并发幂等、Webhook 乐观锁、Digest SKIP LOCKED 与重放。
func TestPostgreSQLNotif_SyncSeqDispatchWebhookDigestAndReplay(t *testing.T) {
	dir := filepath.Join("..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	db := testkit.PostgreSQLDatabase(t, dir)
	svcCtx := svc.NewServiceContext(config.Config{})
	svcCtx.DB = db
	svcCtx.StopOutboxRelay()

	rawKey := make([]byte, 32)
	_, err := rand.Read(rawKey)
	require.NoError(t, err)
	kr, err := webhook.NewKeyring("k1", map[string]string{"k1": base64.StdEncoding.EncodeToString(rawKey)})
	require.NoError(t, err)

	whSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer whSrv.Close()

	deskSrv := server.NewDeskServer(svcCtx)
	notifSrv := notification.NewNotificationServer(svcCtx)
	notifSrv.WebhookKeyring = kr
	notifSrv.WebhookSSRFOption = httputil.RemoteEndpointOptions{AllowPrivateEndpoint: true, SkipDNSLookup: true}
	notifSrv.WebhookHTTPClient = webhook.NewSafeHTTPClient(notifSrv.WebhookSSRFOption)

	const (
		tenantID = "000000"
		userID   = int64(88002)
	)
	mCtx := tenant.WithTenant(context.Background(), tenantID)
	uCtx := jwt.WithClaims(mCtx, &jwt.BladeClaims{
		TenantID: tenantID,
		UserID:   userID,
		DeptID:   10,
		RoleName: "admin",
		Account:  "admin",
	})

	// 1. 并发 DispatchEvent 强幂等
	req := &notificationv1.DispatchEventRequest{
		TenantId:       tenantID,
		IdempotencyKey: "pg-idem-1",
		EventCode:      notification.EventCommerceRefundPending,
		Audience:       &notificationv1.NotificationAudience{UserIds: []int64{userID}},
		Vars:           map[string]string{"refund_id": "9001", "amount_yuan": "50.00"},
	}
	var wg sync.WaitGroup
	ids := make([]int64, 5)
	errs := make([]error, 5)
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			r, callErr := notifSrv.DispatchEvent(mCtx, req)
			errs[idx] = callErr
			if r != nil {
				ids[idx] = r.EventRecordId
			}
		}(i)
	}
	wg.Wait()
	for i := 0; i < 5; i++ {
		require.NoError(t, errs[i])
		assert.Equal(t, ids[0], ids[i])
	}

	// 2. sync_seq 增量拉取
	syncResp, err := deskSrv.SyncMyInbox(uCtx, &deskv1.SyncMyInboxRequest{AfterSeq: 0, Limit: 10})
	require.NoError(t, err)
	assert.True(t, syncResp.FullResyncRequired)

	// 3. Webhook CRUD + 乐观锁删除
	ch, err := notifSrv.SaveWebhookChannel(uCtx, &notificationv1.SaveWebhookChannelRequest{
		Name:        "pg-hook",
		Driver:      model.WebhookDriverGeneric,
		EndpointUrl: whSrv.URL + "/hook",
		Status:      1,
	})
	require.NoError(t, err)
	_, err = notifSrv.DeleteWebhookChannel(uCtx, &notificationv1.DeleteWebhookChannelRequest{Id: ch.Id, LockVersion: 99})
	require.Error(t, err)
	code, _, ok := xerr.ParseGrpcBizError(status.Convert(err).Message())
	assert.True(t, ok)
	assert.Equal(t, xerr.NotifWebhookConflict, code)

	// 4. Digest FOR UPDATE SKIP LOCKED 认领
	now := time.Now().UTC().Truncate(time.Millisecond)
	bucket := model.NotifDigestBucket{
		ID:          snowflake.NextID(),
		BucketKey:   "pg-bucket-1",
		Channel:     notification.ChannelEmail,
		TargetType:  "USER",
		TargetID:    snowflake.ID(userID),
		EventCode:   notification.EventCommerceRefundPending,
		DigestMode:  model.NotifEmailDigest5M,
		WindowEndAt: now.Add(-time.Minute),
		ItemCount:   1,
		ItemsJSON:   `[{"title":"t","summary":"s"}]`,
		BucketState: model.DigestStateCollecting,
		TenantID:    tenantID,
		CreateTime:  now,
		UpdateTime:  now,
		Status:      1,
	}
	require.NoError(t, db.WithContext(mCtx).Create(&bucket).Error)
	flusher := &notification.DigestFlusher{Server: notifSrv}
	claimed, err := flusher.ClaimDueBuckets(mCtx, now, 10)
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	assert.Equal(t, bucket.ID, claimed[0].ID)

	// 5. ReplayDeliveries 对 Webhook 死信记录重放直发成功
	dl := model.NotifDelivery{
		ID:             snowflake.NextID(),
		EventRecordID:  snowflake.ID(ids[0]),
		EventCode:      notification.EventCommerceRefundPending,
		Channel:        notification.ChannelWebhook,
		TargetType:     notification.WebhookTargetType,
		TargetID:       snowflake.ID(ch.Id),
		TargetMasked:   ch.EndpointHostMasked,
		DeliveryStatus: model.NotifDeliveryDeadLetter,
		TenantID:       tenantID,
		CreateTime:     now,
		UpdateTime:     now,
		Status:         1,
	}
	require.NoError(t, db.WithContext(mCtx).Create(&dl).Error)
	replayResp, err := notifSrv.ReplayDeliveries(uCtx, &notificationv1.ReplayDeliveriesRequest{Ids: []int64{dl.ID.Int64()}})
	require.NoError(t, err)
	assert.Equal(t, int32(1), replayResp.Succeeded)
}
