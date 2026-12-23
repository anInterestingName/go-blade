// Package test 验证 MSG-BE-03 收件箱 sync_seq 差量同步、公告读扩散已读与 notice.deleted Outbox 事件。
package test

import (
	"context"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/api/events"
	deskv1 "github.com/go-blade/api/proto/desk/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/desk/internal/config"
	"github.com/go-blade/services/desk/internal/logic"
	"github.com/go-blade/services/desk/internal/model"
	"github.com/go-blade/services/desk/internal/server"
	"github.com/go-blade/services/desk/internal/svc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

func newMessagingTestDB(t *testing.T) *gorm.DB {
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
	require.NoError(t, db.Use(database.NewDataScopePlugin()))
	require.NoError(t, db.AutoMigrate(
		&model.Notice{},
		&model.NoticeRead{},
		&model.NotifUserState{},
		&model.InboxItem{},
		&model.NotificationPreference{},
		&mq.OutboxRecord{},
	))
	return db
}

func testUserCtx(tenantID string, userID int64, name string) context.Context {
	return jwt.WithClaims(tenant.WithTenant(context.Background(), tenantID), &jwt.BladeClaims{
		TenantID: tenantID,
		UserID:   userID,
		DeptID:   100,
		RoleID:   "2",
		RoleName: "user",
		Account:  name,
		UserName: name,
	})
}

func TestInboxSyncSeq_IncrementalPaginationAndIsolation(t *testing.T) {
	db := newMessagingTestDB(t)
	svcCtx := svc.NewServiceContext(config.Config{})
	svcCtx.DB = db
	svcCtx.StartOutboxRelay(context.Background())
	defer svcCtx.StopOutboxRelay()

	srv := server.NewDeskServer(svcCtx)

	pushedCh := make(chan events.InboxPushedEvent, 32)
	resolvedCh := make(chan events.InboxResolvedEvent, 16)
	require.NoError(t, svcCtx.MQBroker.Subscribe(events.TopicInboxPushed, func(_ context.Context, msg mq.Message) error {
		var ev events.InboxPushedEvent
		if err := msg.DecodeJSON(&ev); err == nil {
			pushedCh <- ev
		}
		return nil
	}, mq.WithBroadcast()))
	require.NoError(t, svcCtx.MQBroker.Subscribe(events.TopicInboxResolved, func(_ context.Context, msg mq.Message) error {
		var ev events.InboxResolvedEvent
		if err := msg.DecodeJSON(&ev); err == nil {
			resolvedCh <- ev
		}
		return nil
	}, mq.WithBroadcast()))

	const (
		tenantA = "100001"
		tenantB = "100002"
		user1   = int64(51001)
		user2   = int64(51002)
	)
	mCtxA := tenant.WithTenant(context.Background(), tenantA)
	mCtxB := tenant.WithTenant(context.Background(), tenantB)
	u1CtxA := testUserCtx(tenantA, user1, "u1a")
	u2CtxA := testUserCtx(tenantA, user2, "u2a")
	u1CtxB := testUserCtx(tenantB, user1, "u1b")

	// 1. SendTargetedNotification 写入 sync_seq 并随 TopicInboxPushed 推送
	biz1 := snowflake.NextID().Int64()
	_, err := srv.SendTargetedNotification(mCtxA, &deskv1.SendTargetedNotificationRequest{
		TenantId:         tenantA,
		RecipientUserIds: []int64{user1, user2},
		EventType:        model.InboxEventPaymentRefundPending,
		BizType:          model.InboxBizTypePaymentRefund,
		BizId:            biz1,
		Title:            "退款待审核-1",
	})
	require.NoError(t, err)

	var pushed1 events.InboxPushedEvent
	select {
	case pushed1 = <-pushedCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for TopicInboxPushed")
	}
	require.Len(t, pushed1.Recipients, 2)
	seqByUser := map[int64]int64{}
	for _, r := range pushed1.Recipients {
		assert.Greater(t, r.SyncSeq, int64(0))
		seqByUser[r.RecipientUserID.Int64()] = r.SyncSeq
	}
	u1Seq1 := seqByUser[user1]

	// after_seq < 0 拒绝
	_, err = srv.SyncMyInbox(u1CtxA, &deskv1.SyncMyInboxRequest{AfterSeq: -1})
	require.Error(t, err)
	assert.Equal(t, codes.InvalidArgument, status.Code(err))

	// after_seq == 0 返回 full_resync_required = true
	resync0, err := srv.SyncMyInbox(u1CtxA, &deskv1.SyncMyInboxRequest{AfterSeq: 0, Limit: 50})
	require.NoError(t, err)
	assert.True(t, resync0.FullResyncRequired)
	assert.False(t, resync0.HasMore)
	assert.Empty(t, resync0.Items)
	assert.Equal(t, u1Seq1, resync0.NextSeq)
	assert.Equal(t, int64(1), resync0.UnreadCount)
	assert.Equal(t, int64(1), resync0.OpenActionCount)

	// 2. 跨租户与跨用户严格隔离
	otherTenantSync, err := srv.SyncMyInbox(u1CtxB, &deskv1.SyncMyInboxRequest{AfterSeq: u1Seq1 - 1, Limit: 50})
	require.NoError(t, err)
	assert.Empty(t, otherTenantSync.Items)
	assert.Equal(t, int64(0), otherTenantSync.UnreadCount)

	// 写入租户 B 同 user1 的消息，确认不影响租户 A 同步
	_, err = srv.SendTargetedNotification(mCtxB, &deskv1.SendTargetedNotificationRequest{
		TenantId:         tenantB,
		RecipientUserIds: []int64{user1},
		EventType:        model.InboxEventPaymentRefundResult,
		BizType:          model.InboxBizTypePaymentRefund,
		BizId:            snowflake.NextID().Int64(),
		Title:            "租户B消息",
	})
	require.NoError(t, err)
	select {
	case <-pushedCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for tenant B pushed event")
	}

	// 3. MarkInboxRead 刷新 sync_seq，增量同步可捕获更新
	listU1, err := srv.ListMyInbox(u1CtxA, &deskv1.ListMyInboxRequest{Current: 1, Size: 10})
	require.NoError(t, err)
	require.Len(t, listU1.Records, 1)
	assert.Equal(t, u1Seq1, listU1.Records[0].SyncSeq)

	_, err = srv.MarkInboxRead(u1CtxA, &deskv1.MarkInboxReadRequest{Id: listU1.Records[0].Id})
	require.NoError(t, err)

	syncAfterRead, err := srv.SyncMyInbox(u1CtxA, &deskv1.SyncMyInboxRequest{AfterSeq: u1Seq1, Limit: 50})
	require.NoError(t, err)
	assert.False(t, syncAfterRead.FullResyncRequired)
	require.Len(t, syncAfterRead.Items, 1)
	assert.True(t, syncAfterRead.Items[0].IsRead)
	assert.Greater(t, syncAfterRead.Items[0].SyncSeq, u1Seq1)
	assert.Equal(t, syncAfterRead.Items[0].SyncSeq, syncAfterRead.NextSeq)
	assert.Equal(t, int64(0), syncAfterRead.UnreadCount)
	assert.Equal(t, int64(1), syncAfterRead.OpenActionCount)
	u1SeqRead := syncAfterRead.Items[0].SyncSeq

	// 4. ResolveInboxByBiz 推进 sync_seq 并随 TopicInboxResolved.SyncSeqs 广播
	_, err = srv.ResolveInboxByBiz(mCtxA, &deskv1.ResolveInboxByBizRequest{
		TenantId:      tenantA,
		BizType:       model.InboxBizTypePaymentRefund,
		BizId:         biz1,
		HandledBy:     user2,
		HandledByName: "运营2",
		HandleResult:  "APPROVED",
	})
	require.NoError(t, err)

	var resolvedEv events.InboxResolvedEvent
	select {
	case resolvedEv = <-resolvedCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for TopicInboxResolved")
	}
	require.Contains(t, resolvedEv.SyncSeqs, user1)
	require.Contains(t, resolvedEv.SyncSeqs, user2)
	assert.Greater(t, resolvedEv.SyncSeqs[user1], u1SeqRead)

	syncAfterResolve, err := srv.SyncMyInbox(u1CtxA, &deskv1.SyncMyInboxRequest{AfterSeq: u1SeqRead, Limit: 50})
	require.NoError(t, err)
	require.Len(t, syncAfterResolve.Items, 1)
	assert.Equal(t, model.InboxActionStatusHandled, syncAfterResolve.Items[0].ActionStatus)
	assert.Equal(t, resolvedEv.SyncSeqs[user1], syncAfterResolve.Items[0].SyncSeq)
	assert.Equal(t, int64(0), syncAfterResolve.OpenActionCount)

	// 5. limit 上限 100 截断与翻页无漏无重
	u2Start := int64(1)
	for i := 0; i < 105; i++ {
		_, err = srv.SendTargetedNotification(mCtxA, &deskv1.SendTargetedNotificationRequest{
			TenantId:         tenantA,
			RecipientUserIds: []int64{user2},
			EventType:        model.InboxEventDirectPurchaseFallback,
			BizType:          model.InboxBizTypeDirectPurchaseFallback,
			BizId:            snowflake.NextID().Int64(),
			Title:            "批量消息",
		})
		require.NoError(t, err)
	}
	page1, err := srv.SyncMyInbox(u2CtxA, &deskv1.SyncMyInboxRequest{AfterSeq: u2Start, Limit: 500})
	require.NoError(t, err)
	assert.False(t, page1.FullResyncRequired)
	assert.True(t, page1.HasMore)
	assert.Len(t, page1.Items, 100)

	page2, err := srv.SyncMyInbox(u2CtxA, &deskv1.SyncMyInboxRequest{AfterSeq: page1.NextSeq, Limit: 500})
	require.NoError(t, err)
	assert.False(t, page2.FullResyncRequired)
	assert.False(t, page2.HasMore)
	assert.Len(t, page2.Items, 6) // 1 resolved + 105 new

	seen := make(map[int64]struct{}, 106)
	for _, it := range append(page1.Items, page2.Items...) {
		_, dup := seen[it.Id]
		assert.False(t, dup, "duplicate item id in incremental sync")
		seen[it.Id] = struct{}{}
	}

	// 6. mark_all 为每条未读行分配唯一递增 sync_seq
	markAll, err := srv.MarkInboxRead(u2CtxA, &deskv1.MarkInboxReadRequest{MarkAll: true})
	require.NoError(t, err)
	assert.Equal(t, int64(105), markAll.UpdatedCount)
	assert.Equal(t, int64(0), markAll.UnreadCount)

	// 7. 清理水位线推进后，早于边界的游标触发 full_resync_required = true
	oldTime := time.Now().UTC().Add(-40 * 24 * time.Hour)
	updCtx := database.WithSkipAudit(tenant.WithCrossTenant(context.Background()))
	updRes := db.WithContext(updCtx).
		Model(&model.InboxItem{}).
		Where("tenant_id = ? AND recipient_user_id = ? AND action_status = ?", tenantA, user1, model.InboxActionStatusHandled).
		Update("create_time", oldTime)
	require.NoError(t, updRes.Error)
	require.Equal(t, int64(1), updRes.RowsAffected)

	enabled := true
	cleaner := logic.NewInboxCleaner(db, config.InboxCleanupConfig{
		Enabled:       &enabled,
		RetentionDays: 30,
	})
	cleanRes, err := cleaner.RunOnce(context.Background())
	require.NoError(t, err)
	assert.Equal(t, int64(1), cleanRes.Deleted)
	assert.GreaterOrEqual(t, model.GetInboxCleanupWatermark(context.Background(), tenantA), resolvedEv.SyncSeqs[user1])
	assert.Equal(t, int64(0), model.GetInboxCleanupWatermark(context.Background(), tenantB))

	staleSync, err := srv.SyncMyInbox(u1CtxA, &deskv1.SyncMyInboxRequest{AfterSeq: u1Seq1, Limit: 50})
	require.NoError(t, err)
	assert.True(t, staleSync.FullResyncRequired)

	// 租户 B 不受租户 A 清理水位线影响
	syncB, syncBErr := srv.SyncMyInbox(u1CtxB, &deskv1.SyncMyInboxRequest{AfterSeq: 1, Limit: 50})
	require.NoError(t, syncBErr)
	assert.False(t, syncB.FullResyncRequired)
}

func TestNoticeReadDiffusion_AndDeleteOutbox(t *testing.T) {
	db := newMessagingTestDB(t)
	svcCtx := svc.NewServiceContext(config.Config{})
	svcCtx.DB = db
	svcCtx.StartOutboxRelay(context.Background())
	defer svcCtx.StopOutboxRelay()

	srv := server.NewDeskServer(svcCtx)

	deletedCh := make(chan events.NoticeDeletedEvent, 8)
	require.NoError(t, svcCtx.MQBroker.Subscribe(events.TopicNoticeDeleted, func(_ context.Context, msg mq.Message) error {
		var ev events.NoticeDeletedEvent
		if err := msg.DecodeJSON(&ev); err == nil {
			deletedCh <- ev
		}
		return nil
	}, mq.WithBroadcast()))

	const (
		tenantA = "100001"
		tenantB = "100002"
		user1   = int64(61001)
		user2   = int64(61002)
	)
	u1CtxA := testUserCtx(tenantA, user1, "u1")
	u2CtxA := testUserCtx(tenantA, user2, "u2")
	u1CtxB := testUserCtx(tenantB, user1, "u1b")

	// 创建 2 条有效公告和 1 条停用公告（停用不计入未读汇总）
	n1, err := srv.SaveNotice(u1CtxA, &deskv1.SaveNoticeRequest{Title: "公告1", Category: 1, Status: 1})
	require.NoError(t, err)
	n2, err := srv.SaveNotice(u1CtxA, &deskv1.SaveNoticeRequest{Title: "公告2", Category: 1, Status: 1})
	require.NoError(t, err)
	_, err = srv.SaveNotice(u1CtxA, &deskv1.SaveNoticeRequest{Title: "停用公告", Category: 1, Status: 2})
	require.NoError(t, err)

	// 初始未读均为 2
	sum1, err := srv.GetNoticeUnreadSummary(u1CtxA, &deskv1.GetNoticeUnreadSummaryRequest{})
	require.NoError(t, err)
	assert.Equal(t, int64(2), sum1.UnreadCount)

	list1, err := srv.ListNotices(u1CtxA, &deskv1.ListNoticesRequest{Current: 1, Size: 10})
	require.NoError(t, err)
	for _, r := range list1.Records {
		assert.False(t, r.IsRead)
	}

	// 跨租户或不存在公告 MarkNoticeRead 返回 NotFound
	_, err = srv.MarkNoticeRead(u1CtxB, &deskv1.MarkNoticeReadRequest{NoticeId: n1.Id})
	require.Error(t, err)
	assert.Equal(t, codes.NotFound, status.Code(err))

	// user1 标记公告1已读（幂等）
	readResp, err := srv.MarkNoticeRead(u1CtxA, &deskv1.MarkNoticeReadRequest{NoticeId: n1.Id})
	require.NoError(t, err)
	assert.Equal(t, int64(1), readResp.UnreadCount)

	readAgain, err := srv.MarkNoticeRead(u1CtxA, &deskv1.MarkNoticeReadRequest{NoticeId: n1.Id})
	require.NoError(t, err)
	assert.Equal(t, int64(1), readAgain.UnreadCount)

	// GetNotice 精确反映本人已读态，不影响 user2
	detail1, err := srv.GetNotice(u1CtxA, &deskv1.GetNoticeRequest{Id: n1.Id})
	require.NoError(t, err)
	assert.True(t, detail1.Notice.IsRead)

	detail2ForU1, err := srv.GetNotice(u1CtxA, &deskv1.GetNoticeRequest{Id: n2.Id})
	require.NoError(t, err)
	assert.False(t, detail2ForU1.Notice.IsRead)

	sumU2, err := srv.GetNoticeUnreadSummary(u2CtxA, &deskv1.GetNoticeUnreadSummaryRequest{})
	require.NoError(t, err)
	assert.Equal(t, int64(2), sumU2.UnreadCount)

	// user2 通过 O(1) 水位线全标已读（不向 blade_notice_read 插入新记录）
	var readRowsBefore int64
	require.NoError(t, db.WithContext(u2CtxA).Model(&model.NoticeRead{}).Where("user_id = ?", user2).Count(&readRowsBefore).Error)
	readAllResp, err := srv.MarkAllNoticesRead(u2CtxA, &deskv1.MarkAllNoticesReadRequest{})
	require.NoError(t, err)
	assert.Equal(t, int64(0), readAllResp.UnreadCount)
	assert.NotEmpty(t, readAllResp.Watermark)

	var readRowsAfter int64
	require.NoError(t, db.WithContext(u2CtxA).Model(&model.NoticeRead{}).Where("user_id = ?", user2).Count(&readRowsAfter).Error)
	assert.Equal(t, readRowsBefore, readRowsAfter)

	listU2, err := srv.ListNotices(u2CtxA, &deskv1.ListNoticesRequest{Current: 1, Size: 10})
	require.NoError(t, err)
	for _, r := range listU2.Records {
		assert.True(t, r.IsRead)
	}

	// 新发布的公告在水位线之后，对 user2 必须为未读
	time.Sleep(5 * time.Millisecond)
	n3, err := srv.SaveNotice(u1CtxA, &deskv1.SaveNoticeRequest{Title: "公告3", Category: 1, Status: 1})
	require.NoError(t, err)
	sumU2After, err := srv.GetNoticeUnreadSummary(u2CtxA, &deskv1.GetNoticeUnreadSummaryRequest{})
	require.NoError(t, err)
	assert.Equal(t, int64(1), sumU2After.UnreadCount)

	detail3ForU2, err := srv.GetNotice(u2CtxA, &deskv1.GetNoticeRequest{Id: n3.Id})
	require.NoError(t, err)
	assert.False(t, detail3ForU2.Notice.IsRead)

	// 跨租户删除不产生事件
	delCross, err := srv.DeleteNotices(u1CtxB, &deskv1.DeleteNoticesRequest{Ids: []int64{n2.Id, n3.Id}})
	require.NoError(t, err)
	assert.Equal(t, int64(0), delCross.Affected)

	// 同租户删除 n2、n3 同事务写入 TopicNoticeDeleted Outbox 事件
	delResp, err := srv.DeleteNotices(u1CtxA, &deskv1.DeleteNoticesRequest{Ids: []int64{n2.Id, n3.Id}})
	require.NoError(t, err)
	assert.Equal(t, int64(2), delResp.Affected)

	var deletedEv events.NoticeDeletedEvent
	select {
	case deletedEv = <-deletedCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for TopicNoticeDeleted")
	}
	assert.Equal(t, tenantA, deletedEv.TenantID)
	assert.NotEmpty(t, deletedEv.DeletedAt)
	gotIDs := make([]int64, 0, len(deletedEv.NoticeIDs))
	for _, id := range deletedEv.NoticeIDs {
		gotIDs = append(gotIDs, id.Int64())
	}
	assert.ElementsMatch(t, []int64{n2.Id, n3.Id}, gotIDs)

	// 删除后 user1 未读归 0
	sum1AfterDel, err := srv.GetNoticeUnreadSummary(u1CtxA, &deskv1.GetNoticeUnreadSummaryRequest{})
	require.NoError(t, err)
	assert.Equal(t, int64(0), sum1AfterDel.UnreadCount)

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var pending int64
		assert.NoError(c, db.Table(mq.OutboxRecord{}.TableName()).
			Where("topic = ? AND status <> ?", events.TopicNoticeDeleted, mq.OutboxStatusSent).
			Count(&pending).Error)
		assert.Equal(c, int64(0), pending)
	}, 5*time.Second, 20*time.Millisecond)
}

func TestNoticeReadDiffusion_NullWatermarkUserState(t *testing.T) {
	db := newMessagingTestDB(t)
	svcCtx := svc.NewServiceContext(config.Config{})
	svcCtx.DB = db
	svcCtx.StopOutboxRelay()

	srv := server.NewDeskServer(svcCtx)

	const (
		tenantA = "100001"
		userID  = int64(71001)
	)
	uCtx := testUserCtx(tenantA, userID, "quiet-user")

	// 预先创建 notice_read_watermark IS NULL 的合法 user_state 行（例如先配置免打扰未点全部已读）
	now := time.Now().UTC()
	require.NoError(t, db.WithContext(uCtx).Create(&model.NotifUserState{
		ID:                  snowflake.NextID(),
		UserID:              snowflake.ID(userID),
		NoticeReadWatermark: nil,
		QuietHoursEnabled:   true,
		QuietStartMin:       1320,
		QuietEndMin:         480,
		Timezone:            "Asia/Shanghai",
		TenantID:            tenantA,
		CreateUser:          snowflake.ID(userID),
		CreateDept:          100,
		CreateTime:          now,
		UpdateUser:          snowflake.ID(userID),
		UpdateTime:          now,
		Status:              1,
		IsDeleted:           0,
	}).Error)

	n1, err := srv.SaveNotice(uCtx, &deskv1.SaveNoticeRequest{Title: "NULL水位线公告1", Category: 1, Status: 1})
	require.NoError(t, err)
	n2, err := srv.SaveNotice(uCtx, &deskv1.SaveNoticeRequest{Title: "NULL水位线公告2", Category: 1, Status: 1})
	require.NoError(t, err)

	sum, err := srv.GetNoticeUnreadSummary(uCtx, &deskv1.GetNoticeUnreadSummaryRequest{})
	require.NoError(t, err)
	assert.Equal(t, int64(2), sum.UnreadCount)

	listResp, err := srv.ListNotices(uCtx, &deskv1.ListNoticesRequest{Current: 1, Size: 10})
	require.NoError(t, err)
	require.Len(t, listResp.Records, 2)
	for _, rec := range listResp.Records {
		assert.False(t, rec.IsRead)
	}

	detailResp, err := srv.GetNotice(uCtx, &deskv1.GetNoticeRequest{Id: n1.Id})
	require.NoError(t, err)
	assert.False(t, detailResp.Notice.IsRead)

	markOne, err := srv.MarkNoticeRead(uCtx, &deskv1.MarkNoticeReadRequest{NoticeId: n1.Id})
	require.NoError(t, err)
	assert.Equal(t, int64(1), markOne.UnreadCount)

	markAll, err := srv.MarkAllNoticesRead(uCtx, &deskv1.MarkAllNoticesReadRequest{})
	require.NoError(t, err)
	assert.Equal(t, int64(0), markAll.UnreadCount)
	assert.NotEmpty(t, markAll.Watermark)

	detail2, err := srv.GetNotice(uCtx, &deskv1.GetNoticeRequest{Id: n2.Id})
	require.NoError(t, err)
	assert.True(t, detail2.Notice.IsRead)
}
