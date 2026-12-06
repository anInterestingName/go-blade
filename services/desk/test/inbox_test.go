// Package test 提供协同工作台个人定向收件箱与多运营消红点的端到端及 PostgreSQL 集成测试。
package test

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"

	"github.com/go-blade/api/events"
	deskv1 "github.com/go-blade/api/proto/desk/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/mq"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/desk/internal/config"
	"github.com/go-blade/services/desk/internal/model"
	"github.com/go-blade/services/desk/internal/server"
	"github.com/go-blade/services/desk/internal/svc"
)

func TestDeskService_Inbox_E2E_Workflow(t *testing.T) {
	db, err := gorm.Open(sqlite.Open("file:desk_inbox_test?mode=memory&cache=shared"), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.Use(database.NewAuditPlugin()))
	require.NoError(t, db.Use(database.NewDataScopePlugin()))

	err = db.AutoMigrate(&model.Notice{}, &model.InboxItem{}, &model.NotificationPreference{}, &mq.OutboxRecord{})
	require.NoError(t, err)

	exerciseInboxWorkflow(t, db)
}

func exerciseInboxWorkflow(t *testing.T, db *gorm.DB) {
	t.Helper()

	svcCtx := svc.NewServiceContext(config.Config{})
	svcCtx.DB = db
	svcCtx.StartOutboxRelay(context.Background())
	defer svcCtx.StopOutboxRelay()

	pushedCh := make(chan events.InboxPushedEvent, 16)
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

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer lis.Close()

	grpcServer := pkgrpc.NewServer()
	deskServer := server.NewDeskServer(svcCtx)
	deskv1.RegisterDeskServiceServer(grpcServer, deskServer)
	go func() { _ = grpcServer.Serve(lis) }()
	defer grpcServer.Stop()

	conn, err := pkgrpc.Dial(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()

	client := deskv1.NewDeskServiceClient(conn)

	const (
		tenantA  = "100001"
		tenantB  = "100002"
		op1ID    = int64(21001)
		op2ID    = int64(21002)
		op3ID    = int64(21003)
		opMuteID = int64(21004)
		buyerID  = int64(31001)
	)
	refundID1 := snowflake.NextID().Int64()
	refundID2 := snowflake.NextID().Int64()

	userCtx := func(tid string, uid int64, name string) context.Context {
		c := tenant.WithTenant(context.Background(), tid)
		return jwt.WithClaims(c, &jwt.BladeClaims{
			TenantID: tid,
			UserID:   uid,
			DeptID:   100,
			RoleID:   "2",
			RoleName: "operator",
			Account:  name,
			UserName: name,
		})
	}
	machineCtx := func(tid string) context.Context {
		return tenant.WithTenant(context.Background(), tid)
	}

	op1Ctx := userCtx(tenantA, op1ID, "运营A")
	op2Ctx := userCtx(tenantA, op2ID, "运营B")
	op3Ctx := userCtx(tenantA, op3ID, "运营C")
	opMuteCtx := userCtx(tenantA, opMuteID, "静音运营")
	buyerCtx := userCtx(tenantA, buyerID, "普通买家")
	otherTenantOp1Ctx := userCtx(tenantB, op1ID, "租户B运营")

	// 1. 验证未保存偏好时缺省规则：inbox_enabled=true, email_enabled=false
	defaultPrefs, err := client.GetNotificationPreferences(opMuteCtx, &deskv1.GetNotificationPreferencesRequest{})
	require.NoError(t, err)
	require.Len(t, defaultPrefs.Records, 3)
	for _, p := range defaultPrefs.Records {
		assert.True(t, p.InboxEnabled, "缺省 inbox_enabled 必须为 true: %s", p.EventType)
		assert.False(t, p.EmailEnabled, "缺省 email_enabled 必须为 false: %s", p.EventType)
	}

	// 2. 验证首次保存 inbox_enabled=false 不会被 GORM default:true 忽略
	savedPref, err := client.SaveNotificationPreference(opMuteCtx, &deskv1.SaveNotificationPreferenceRequest{
		EventType:    model.InboxEventPaymentRefundPending,
		InboxEnabled: false,
		EmailEnabled: false,
	})
	require.NoError(t, err)
	require.NotNil(t, savedPref.Preference)
	assert.False(t, savedPref.Preference.InboxEnabled)

	reloadedPrefs, err := client.GetNotificationPreferences(opMuteCtx, &deskv1.GetNotificationPreferencesRequest{})
	require.NoError(t, err)
	for _, p := range reloadedPrefs.Records {
		if p.EventType == model.InboxEventPaymentRefundPending {
			assert.False(t, p.InboxEnabled)
		} else {
			assert.True(t, p.InboxEnabled)
		}
	}

	// 非法事件类型保存拒绝
	_, err = client.SaveNotificationPreference(opMuteCtx, &deskv1.SaveNotificationPreferenceRequest{
		EventType:    "UNKNOWN_EVENT",
		InboxEnabled: true,
	})
	require.Error(t, err)
	assert.Equal(t, codes.InvalidArgument, status.Code(err))

	// 3. 验证 SendTargetedNotification 剔除关闭订阅者 + 幂等去重 + Outbox 发布
	sendResp, err := client.SendTargetedNotification(machineCtx(tenantA), &deskv1.SendTargetedNotificationRequest{
		TenantId:         tenantA,
		RecipientUserIds: []int64{op1ID, op2ID, opMuteID, op1ID},
		EventType:        model.InboxEventPaymentRefundPending,
		BizType:          model.InboxBizTypePaymentRefund,
		BizId:            refundID1,
		Title:            "新的充值退款申请待审核",
		Summary:          "买家申请退款 100.00 元，请及时处理",
		ActionUrl:        "/commerce/orders?tab=refund-review&refund_id=1",
		ActionStatus:     model.InboxActionStatusOpen,
	})
	require.NoError(t, err)
	assert.Equal(t, int32(2), sendResp.DeliveredCount)
	assert.ElementsMatch(t, []int64{op1ID, op2ID}, sendResp.DeliveredUserIds)

	var pushedEv1 events.InboxPushedEvent
	select {
	case pushedEv1 = <-pushedCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for TopicInboxPushed event")
	}
	assert.Equal(t, tenantA, pushedEv1.TenantID)
	assert.Equal(t, model.InboxEventPaymentRefundPending, pushedEv1.EventType)
	assert.Equal(t, refundID1, pushedEv1.BizID.Int64())
	require.Len(t, pushedEv1.Recipients, 2)

	// 静音运营与普通买家均不可见该待办
	muteList, err := client.ListMyInbox(opMuteCtx, &deskv1.ListMyInboxRequest{Current: 1, Size: 10})
	require.NoError(t, err)
	assert.Equal(t, int64(0), muteList.Total)
	assert.Equal(t, int64(0), muteList.UnreadCount)

	buyerSummary, err := client.GetMyInboxSummary(buyerCtx, &deskv1.GetMyInboxSummaryRequest{})
	require.NoError(t, err)
	assert.Equal(t, int64(0), buyerSummary.UnreadCount)
	assert.Equal(t, int64(0), buyerSummary.OpenActionCount)

	// 幂等重放（含已存在 op1/op2 + 新接收人 op3）：仅新插 op3 并仅推送 op3
	var outboxCountBefore int64
	require.NoError(t, db.Table(mq.OutboxRecord{}.TableName()).Where("topic = ?", events.TopicInboxPushed).Count(&outboxCountBefore).Error)

	replayResp, err := client.SendTargetedNotification(machineCtx(tenantA), &deskv1.SendTargetedNotificationRequest{
		TenantId:         tenantA,
		RecipientUserIds: []int64{op1ID, op2ID, op3ID},
		EventType:        model.InboxEventPaymentRefundPending,
		BizType:          model.InboxBizTypePaymentRefund,
		BizId:            refundID1,
		Title:            "新的充值退款申请待审核",
		Summary:          "买家申请退款 100.00 元，请及时处理",
		ActionUrl:        "/commerce/orders?tab=refund-review&refund_id=1",
	})
	require.NoError(t, err)
	assert.Equal(t, int32(1), replayResp.DeliveredCount)
	assert.Equal(t, []int64{op3ID}, replayResp.DeliveredUserIds)

	var pushedEvReplay events.InboxPushedEvent
	select {
	case pushedEvReplay = <-pushedCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for replay TopicInboxPushed event")
	}
	require.Len(t, pushedEvReplay.Recipients, 1)
	assert.Equal(t, op3ID, pushedEvReplay.Recipients[0].RecipientUserID.Int64())

	// 再次完全重复发送：全部命中 ON CONFLICT DO NOTHING，不写 Outbox
	var outboxCountAfterReplay int64
	require.NoError(t, db.Table(mq.OutboxRecord{}.TableName()).Where("topic = ?", events.TopicInboxPushed).Count(&outboxCountAfterReplay).Error)
	assert.Equal(t, outboxCountBefore+1, outboxCountAfterReplay)

	dupResp, err := client.SendTargetedNotification(machineCtx(tenantA), &deskv1.SendTargetedNotificationRequest{
		TenantId:         tenantA,
		RecipientUserIds: []int64{op1ID, op2ID, op3ID},
		EventType:        model.InboxEventPaymentRefundPending,
		BizType:          model.InboxBizTypePaymentRefund,
		BizId:            refundID1,
		Title:            "新的充值退款申请待审核",
	})
	require.NoError(t, err)
	assert.Equal(t, int32(0), dupResp.DeliveredCount)
	assert.Empty(t, dupResp.DeliveredUserIds)

	var outboxCountAfterDup int64
	require.NoError(t, db.Table(mq.OutboxRecord{}.TableName()).Where("topic = ?", events.TopicInboxPushed).Count(&outboxCountAfterDup).Error)
	assert.Equal(t, outboxCountAfterReplay, outboxCountAfterDup, "全部冲突幂等返回 0 时绝不写重复 Outbox")

	// 4. 跨租户隔离：同 userID 在租户 B 看不到租户 A 的通知
	otherTenantList, err := client.ListMyInbox(otherTenantOp1Ctx, &deskv1.ListMyInboxRequest{Current: 1, Size: 10})
	require.NoError(t, err)
	assert.Equal(t, int64(0), otherTenantList.Total)

	// 5. 运营 A 查询列表并单条已读（保留 open_action_count=1，unread_count 归 0），运营 B 试图标记运营 A 条目返回 NotFound
	op1List, err := client.ListMyInbox(op1Ctx, &deskv1.ListMyInboxRequest{
		Current:      1,
		Size:         10,
		ActionStatus: model.InboxActionStatusOpen,
		UnreadOnly:   true,
	})
	require.NoError(t, err)
	require.Equal(t, int64(1), op1List.Total)
	assert.Equal(t, int64(1), op1List.UnreadCount)
	assert.Equal(t, int64(1), op1List.OpenActionCount)
	op1ItemID := op1List.Records[0].Id

	// 运营 B 不能标记运营 A 的消息
	_, err = client.MarkInboxRead(op2Ctx, &deskv1.MarkInboxReadRequest{Id: op1ItemID})
	require.Error(t, err)
	assert.Equal(t, codes.NotFound, status.Code(err))

	// 租户 B 同 userID 不能标记租户 A 的消息
	_, err = client.MarkInboxRead(otherTenantOp1Ctx, &deskv1.MarkInboxReadRequest{Id: op1ItemID})
	require.Error(t, err)
	assert.Equal(t, codes.NotFound, status.Code(err))

	// 运营 A 自己标记单条已读
	markOneResp, err := client.MarkInboxRead(op1Ctx, &deskv1.MarkInboxReadRequest{Id: op1ItemID})
	require.NoError(t, err)
	assert.Equal(t, int64(1), markOneResp.UpdatedCount)
	assert.Equal(t, int64(0), markOneResp.UnreadCount)
	assert.Equal(t, int64(1), markOneResp.OpenActionCount)

	// 重复标记同一条已读幂等返回 UpdatedCount=0
	markAgainResp, err := client.MarkInboxRead(op1Ctx, &deskv1.MarkInboxReadRequest{Id: op1ItemID})
	require.NoError(t, err)
	assert.Equal(t, int64(0), markAgainResp.UpdatedCount)

	// 6. 构造第二笔待办并验证 mark_all 仅标记本人
	_, err = client.SendTargetedNotification(machineCtx(tenantA), &deskv1.SendTargetedNotificationRequest{
		TenantId:         tenantA,
		RecipientUserIds: []int64{op1ID, op2ID},
		EventType:        model.InboxEventPaymentRefundPending,
		BizType:          model.InboxBizTypePaymentRefund,
		BizId:            refundID2,
		Title:            "第二笔待审核退款",
		ActionStatus:     model.InboxActionStatusOpen,
	})
	require.NoError(t, err)
	select {
	case <-pushedCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for second pushed event")
	}

	// 同时给买家发送一条 INFO 通知（挂在同一 refundID1），验证 ResolveInboxByBiz 不会误改 INFO 行
	_, err = client.SendTargetedNotification(machineCtx(tenantA), &deskv1.SendTargetedNotificationRequest{
		TenantId:         tenantA,
		RecipientUserIds: []int64{buyerID},
		EventType:        model.InboxEventPaymentRefundResult,
		BizType:          model.InboxBizTypePaymentRefund,
		BizId:            refundID1,
		Title:            "退款受理通知",
		ActionStatus:     model.InboxActionStatusInfo,
	})
	require.NoError(t, err)
	select {
	case <-pushedCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for buyer INFO pushed event")
	}

	// 7. ResolveInboxByBiz：多运营消红点归档（op1 已读、op2/op3 未读），同事务写 Outbox
	resolveResp, err := client.ResolveInboxByBiz(machineCtx(tenantA), &deskv1.ResolveInboxByBizRequest{
		TenantId:      tenantA,
		BizType:       model.InboxBizTypePaymentRefund,
		BizId:         refundID1,
		HandledBy:     op1ID,
		HandledByName: "运营A",
		HandleResult:  "APPROVED",
	})
	require.NoError(t, err)
	assert.Equal(t, int32(3), resolveResp.ResolvedCount)
	assert.ElementsMatch(t, []int64{op1ID, op2ID, op3ID}, resolveResp.AffectedUserIds)

	var resolvedEv events.InboxResolvedEvent
	select {
	case resolvedEv = <-resolvedCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for TopicInboxResolved event")
	}
	assert.Equal(t, tenantA, resolvedEv.TenantID)
	assert.Equal(t, refundID1, resolvedEv.BizID.Int64())
	assert.Equal(t, op1ID, resolvedEv.HandledBy.Int64())
	assert.Equal(t, "运营A", resolvedEv.HandledByName)
	assert.Equal(t, "APPROVED", resolvedEv.HandleResult)
	assert.Len(t, resolvedEv.AffectedUserIDs, 3)

	// 运营 C 实时消红点：unread=0, open=0，且全部通知中可查 HANDLED 记录
	op3Summary, err := client.GetMyInboxSummary(op3Ctx, &deskv1.GetMyInboxSummaryRequest{})
	require.NoError(t, err)
	assert.Equal(t, int64(0), op3Summary.UnreadCount)
	assert.Equal(t, int64(0), op3Summary.OpenActionCount)

	op3HandledList, err := client.ListMyInbox(op3Ctx, &deskv1.ListMyInboxRequest{
		Current:      1,
		Size:         10,
		ActionStatus: model.InboxActionStatusHandled,
	})
	require.NoError(t, err)
	require.Len(t, op3HandledList.Records, 1)
	assert.Equal(t, "运营A", op3HandledList.Records[0].HandledByName)
	assert.Equal(t, "APPROVED", op3HandledList.Records[0].HandleResult)
	assert.True(t, op3HandledList.Records[0].IsRead)
	assert.NotEmpty(t, op3HandledList.Records[0].ReadTime)
	assert.NotEmpty(t, op3HandledList.Records[0].HandledAt)

	// 买家 INFO 通知未受 ResolveInboxByBiz 影响
	buyerList, err := client.ListMyInbox(buyerCtx, &deskv1.ListMyInboxRequest{Current: 1, Size: 10})
	require.NoError(t, err)
	require.Len(t, buyerList.Records, 1)
	assert.Equal(t, model.InboxActionStatusInfo, buyerList.Records[0].ActionStatus)
	assert.False(t, buyerList.Records[0].IsRead)

	// 重复调用 ResolveInboxByBiz（无 OPEN 行）：幂等返回 0 且不写 Outbox
	var resolveOutboxBefore int64
	require.NoError(t, db.Table(mq.OutboxRecord{}.TableName()).Where("topic = ?", events.TopicInboxResolved).Count(&resolveOutboxBefore).Error)

	resolveAgain, err := client.ResolveInboxByBiz(machineCtx(tenantA), &deskv1.ResolveInboxByBizRequest{
		TenantId:      tenantA,
		BizType:       model.InboxBizTypePaymentRefund,
		BizId:         refundID1,
		HandledBy:     op2ID,
		HandledByName: "运营B",
		HandleResult:  "REJECTED",
	})
	require.NoError(t, err)
	assert.Equal(t, int32(0), resolveAgain.ResolvedCount)
	assert.Empty(t, resolveAgain.AffectedUserIds)

	var resolveOutboxAfter int64
	require.NoError(t, db.Table(mq.OutboxRecord{}.TableName()).Where("topic = ?", events.TopicInboxResolved).Count(&resolveOutboxAfter).Error)
	assert.Equal(t, resolveOutboxBefore, resolveOutboxAfter)

	// 8. mark_all 仅标记当前用户（op2 对 refundID2 仍未读，op1 对 refundID2 未读）
	markAllOp2, err := client.MarkInboxRead(op2Ctx, &deskv1.MarkInboxReadRequest{MarkAll: true})
	require.NoError(t, err)
	assert.Equal(t, int64(1), markAllOp2.UpdatedCount)
	assert.Equal(t, int64(0), markAllOp2.UnreadCount)
	assert.Equal(t, int64(1), markAllOp2.OpenActionCount)

	op1SumAfterOp2MarkAll, err := client.GetMyInboxSummary(op1Ctx, &deskv1.GetMyInboxSummaryRequest{})
	require.NoError(t, err)
	assert.Equal(t, int64(1), op1SumAfterOp2MarkAll.UnreadCount)

	// 9. 重新开启订阅后，再次收发应恢复接收
	_, err = client.SaveNotificationPreference(opMuteCtx, &deskv1.SaveNotificationPreferenceRequest{
		EventType:    model.InboxEventPaymentRefundPending,
		InboxEnabled: true,
		EmailEnabled: false,
	})
	require.NoError(t, err)
	reEnabledResp, err := client.SendTargetedNotification(machineCtx(tenantA), &deskv1.SendTargetedNotificationRequest{
		TenantId:         tenantA,
		RecipientUserIds: []int64{opMuteID},
		EventType:        model.InboxEventPaymentRefundPending,
		BizType:          model.InboxBizTypePaymentRefund,
		BizId:            refundID2,
		Title:            "恢复订阅后的待审核通知",
	})
	require.NoError(t, err)
	assert.Equal(t, int32(1), reEnabledResp.DeliveredCount)
	assert.Equal(t, []int64{opMuteID}, reEnabledResp.DeliveredUserIds)
	select {
	case <-pushedCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for re-enabled pushed event")
	}

	// 10. 验证 DIRECT_PURCHASE_FALLBACK 定向告知投递（默认 INFO 状态，增加未读计数但不计入 OPEN 待办）
	fallbackID := snowflake.NextID().Int64()
	fallbackResp, err := client.SendTargetedNotification(machineCtx(tenantA), &deskv1.SendTargetedNotificationRequest{
		TenantId:         tenantA,
		RecipientUserIds: []int64{buyerID},
		EventType:        model.InboxEventDirectPurchaseFallback,
		BizType:          model.InboxBizTypeDirectPurchaseFallback,
		BizId:            fallbackID,
		Title:            "下单未成交，实付 ¥10.00 已转入您的余额",
		Summary:          "商品「月卡」下单未成交，实付 ¥10.00 已转入您的余额（商品库存不足），可前往重新购买或申请原路退款。",
		ActionUrl:        "/commerce/my-orders?view=direct",
	})
	require.NoError(t, err)
	assert.Equal(t, int32(1), fallbackResp.DeliveredCount)
	assert.Equal(t, []int64{buyerID}, fallbackResp.DeliveredUserIds)

	var fallbackPushed events.InboxPushedEvent
	select {
	case fallbackPushed = <-pushedCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for DIRECT_PURCHASE_FALLBACK pushed event")
	}
	assert.Equal(t, model.InboxEventDirectPurchaseFallback, fallbackPushed.EventType)
	assert.Equal(t, model.InboxBizTypeDirectPurchaseFallback, fallbackPushed.BizType)

	buyerSumAfterFallback, err := client.GetMyInboxSummary(buyerCtx, &deskv1.GetMyInboxSummaryRequest{})
	require.NoError(t, err)
	assert.Equal(t, int64(2), buyerSumAfterFallback.UnreadCount)
	assert.Equal(t, int64(0), buyerSumAfterFallback.OpenActionCount)

	buyerListAfterFallback, err := client.ListMyInbox(buyerCtx, &deskv1.ListMyInboxRequest{Current: 1, Size: 10})
	require.NoError(t, err)
	require.Len(t, buyerListAfterFallback.Records, 2)
	var fallbackItemID int64
	for _, rec := range buyerListAfterFallback.Records {
		if rec.EventType == model.InboxEventDirectPurchaseFallback {
			fallbackItemID = rec.Id
			assert.Equal(t, model.InboxActionStatusInfo, rec.ActionStatus)
			assert.Equal(t, model.InboxBizTypeDirectPurchaseFallback, rec.BizType)
			assert.False(t, rec.IsRead)
		}
	}
	require.NotZero(t, fallbackItemID)

	// 11. 鉴权上下文边界检查
	_, err = client.ListMyInbox(context.Background(), &deskv1.ListMyInboxRequest{})
	require.Error(t, err)
	assert.Equal(t, codes.Unauthenticated, status.Code(err))

	mismatchCtx := tenant.WithTenant(jwt.WithClaims(context.Background(), &jwt.BladeClaims{
		TenantID: tenantA,
		UserID:   op1ID,
	}), tenantB)
	_, err = deskServer.GetMyInboxSummary(mismatchCtx, &deskv1.GetMyInboxSummaryRequest{})
	require.Error(t, err)
	assert.Equal(t, codes.PermissionDenied, status.Code(err))

	_, err = client.SendTargetedNotification(machineCtx(tenantB), &deskv1.SendTargetedNotificationRequest{
		TenantId:         tenantA,
		RecipientUserIds: []int64{op1ID},
		EventType:        model.InboxEventPaymentRefundPending,
		BizType:          model.InboxBizTypePaymentRefund,
		BizId:            refundID2,
		Title:            "跨租户伪造请求",
	})
	require.Error(t, err)
	assert.Equal(t, codes.PermissionDenied, status.Code(err))

	// 12. 确认 Outbox 状态最终均已成功投递
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var pending int64
		assert.NoError(c, db.Table(mq.OutboxRecord{}.TableName()).
			Where("topic IN ? AND status <> ?", []string{events.TopicInboxPushed, events.TopicInboxResolved}, mq.OutboxStatusSent).
			Count(&pending).Error)
		assert.Equal(c, int64(0), pending)
	}, 5*time.Second, 20*time.Millisecond)
}
