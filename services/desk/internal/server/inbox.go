// Package server 实现 DeskService 的个人定向收件箱、多运营消红点归档与订阅偏好管理契约。
package server

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/go-blade/api/events"
	deskv1 "github.com/go-blade/api/proto/desk/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/desk/internal/model"
	"github.com/go-blade/services/desk/internal/notification"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	maxInboxBizTypeLen      = 32
	maxInboxTitleLen        = 200
	maxInboxSummaryLen      = 500
	maxInboxActionURLLen    = 256
	maxInboxHandledNameLen  = 100
	maxInboxHandleResultLen = 32
	defaultInboxSyncLimit   = 50
	maxInboxSyncLimit       = 100
)

var localInboxSyncSeq atomic.Int64

func (s *DeskServer) allocateInboxSyncSeqs(tx *gorm.DB, count int) ([]int64, error) {
	if count <= 0 {
		return nil, nil
	}
	if s != nil && s.syncSeqFn != nil {
		return s.syncSeqFn(tx, count)
	}
	if tx != nil && tx.Dialector != nil && tx.Dialector.Name() == database.DriverPostgres {
		seqs := make([]int64, 0, count)
		if err := tx.Raw("SELECT nextval('blade_desk_inbox_sync_seq') FROM generate_series(1, ?)", count).Scan(&seqs).Error; err != nil {
			return nil, err
		}
		if len(seqs) != count {
			return nil, fmt.Errorf("allocated %d inbox sync seqs, want %d", len(seqs), count)
		}
		return seqs, nil
	}
	seqs := make([]int64, count)
	for i := range seqs {
		seqs[i] = localInboxSyncSeq.Add(1)
	}
	return seqs, nil
}

func (s *DeskServer) getInboxCleanupWatermark(ctx context.Context, tenantID string) int64 {
	if s != nil && s.cleanupWatermarkFn != nil {
		return s.cleanupWatermarkFn(tenantID)
	}
	return model.GetInboxCleanupWatermark(ctx, tenantID)
}

// SendTargetedNotification 内部机器接口：剔除显式关闭站内订阅的接收人，幂等写入个人定向收件箱并写 Outbox 发布事件。
func (s *DeskServer) SendTargetedNotification(
	ctx context.Context,
	req *deskv1.SendTargetedNotificationRequest,
) (*deskv1.SendTargetedNotificationResponse, error) {
	if s == nil || s.svcCtx == nil || s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "desk database not initialized")
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request cannot be empty")
	}

	tenantID, err := resolveMachineTenant(ctx, req.TenantId)
	if err != nil {
		return nil, err
	}
	dbCtx := tenant.WithTenant(ctx, tenantID)

	eventType := strings.TrimSpace(req.EventType)
	if !model.IsValidInboxEventType(eventType) {
		return nil, status.Error(codes.InvalidArgument, "unsupported inbox event_type")
	}
	bizType := strings.TrimSpace(req.BizType)
	if bizType == "" || utf8.RuneCountInString(bizType) > maxInboxBizTypeLen {
		return nil, status.Error(codes.InvalidArgument, "biz_type is invalid")
	}
	if req.BizId <= 0 {
		return nil, status.Error(codes.InvalidArgument, "biz_id must be greater than 0")
	}
	title := truncateRunes(strings.TrimSpace(req.Title), maxInboxTitleLen)
	if title == "" {
		return nil, status.Error(codes.InvalidArgument, "title cannot be empty")
	}
	summary := truncateRunes(strings.TrimSpace(req.Summary), maxInboxSummaryLen)
	actionURL := truncateRunes(strings.TrimSpace(req.ActionUrl), maxInboxActionURLLen)

	actionStatus := strings.TrimSpace(req.ActionStatus)
	if actionStatus == "" {
		if eventType == model.InboxEventPaymentRefundPending {
			actionStatus = model.InboxActionStatusOpen
		} else {
			actionStatus = model.InboxActionStatusInfo
		}
	}
	if actionStatus != model.InboxActionStatusOpen && actionStatus != model.InboxActionStatusInfo {
		return nil, status.Error(codes.InvalidArgument, "action_status must be OPEN or INFO")
	}

	recipientIDs, err := deduplicatePositiveUserIDs(req.RecipientUserIds)
	if err != nil {
		return nil, err
	}
	if len(recipientIDs) == 0 {
		return &deskv1.SendTargetedNotificationResponse{}, nil
	}

	var disabledUserIDs []int64
	if err := s.svcCtx.DB.WithContext(dbCtx).
		Model(&model.NotificationPreference{}).
		Where("tenant_id = ? AND user_id IN ? AND event_type = ? AND is_deleted = 0 AND inbox_enabled = ?",
			tenantID, recipientIDs, eventType, false).
		Pluck("user_id", &disabledUserIDs).Error; err != nil {
		logger.Component("desk.inbox").Error(dbCtx, "query notification preferences failed",
			logger.Event("desk.inbox.preferences.query.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "query notification preferences failed")
	}
	targetIDs := excludeUserIDs(recipientIDs, disabledUserIDs)
	if len(targetIDs) == 0 {
		return &deskv1.SendTargetedNotificationResponse{}, nil
	}

	now := time.Now().UTC()
	hasOutbox := s.svcCtx.MQBroker != nil && deskHasTable(s.svcCtx.DB, &mq.OutboxRecord{}, "blade_mq_outbox")
	deliveredRecipients := make([]events.InboxPushedRecipient, 0, len(targetIDs))
	deliveredUserIDs := make([]int64, 0, len(targetIDs))
	var pushedEvent events.InboxPushedEvent

	items := make([]model.InboxItem, 0, len(targetIDs))
	for _, uid := range targetIDs {
		items = append(items, model.InboxItem{
			ID:              snowflake.NextID(),
			RecipientUserID: snowflake.ID(uid),
			EventType:       eventType,
			BizType:         bizType,
			BizID:           snowflake.ID(req.BizId),
			Title:           title,
			Summary:         summary,
			ActionURL:       actionURL,
			ActionStatus:    actionStatus,
			HandledByName:   "",
			HandleResult:    "",
			IsRead:          false,
			ChannelMask:     model.InboxChannelMaskInbox,
			TenantID:        tenantID,
			CreateUser:      0,
			CreateDept:      0,
			CreateTime:      now,
			UpdateUser:      0,
			UpdateTime:      now,
			Status:          1,
			IsDeleted:       0,
		})
	}

	err = s.svcCtx.DB.WithContext(dbCtx).Transaction(func(tx *gorm.DB) error {
		seqs, seqErr := s.allocateInboxSyncSeqs(tx, len(items))
		if seqErr != nil {
			return seqErr
		}
		for i := range items {
			items[i].SyncSeq = seqs[i]
		}

		if tx.Dialector != nil && tx.Dialector.Name() == database.DriverPostgres {
			insertedRows, batchErr := insertInboxItemsBatchPostgres(tx, items)
			if batchErr != nil {
				return batchErr
			}
			for _, row := range insertedRows {
				deliveredRecipients = append(deliveredRecipients, events.InboxPushedRecipient{
					ID:              events.ID(row.ID),
					RecipientUserID: events.ID(row.RecipientUserID),
					SyncSeq:         row.SyncSeq,
				})
				deliveredUserIDs = append(deliveredUserIDs, row.RecipientUserID)
			}
		} else {
			for i := range items {
				item := items[i]
				res := tx.Clauses(clause.OnConflict{
					Columns: []clause.Column{
						{Name: "tenant_id"},
						{Name: "recipient_user_id"},
						{Name: "event_type"},
						{Name: "biz_type"},
						{Name: "biz_id"},
					},
					DoNothing: true,
				}).Create(&item)
				if res.Error != nil {
					return res.Error
				}
				if res.RowsAffected > 0 {
					deliveredRecipients = append(deliveredRecipients, events.InboxPushedRecipient{
						ID:              events.ID(item.ID),
						RecipientUserID: events.ID(item.RecipientUserID),
						SyncSeq:         item.SyncSeq,
					})
					deliveredUserIDs = append(deliveredUserIDs, item.RecipientUserID.Int64())
				}
			}
		}

		if len(deliveredRecipients) == 0 {
			return nil
		}

		pushedEvent = events.InboxPushedEvent{
			TenantID:     tenantID,
			EventType:    eventType,
			BizType:      bizType,
			BizID:        events.ID(req.BizId),
			Title:        title,
			Summary:      summary,
			ActionURL:    actionURL,
			ActionStatus: actionStatus,
			CreateTime:   now.Format(time.RFC3339Nano),
			Recipients:   deliveredRecipients,
		}
		if hasOutbox {
			return mq.PublishInTx(dbCtx, tx, events.TopicInboxPushed, pushedEvent, mq.WithKey(tenantID))
		}
		return nil
	})
	if err != nil {
		logger.Component("desk.inbox").Error(dbCtx, "send targeted notification failed",
			logger.Event("desk.inbox.send.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "send targeted notification failed")
	}

	if len(deliveredRecipients) > 0 {
		s.dispatchOutboxOrDirect(dbCtx, hasOutbox, events.TopicInboxPushed, pushedEvent, tenantID)
	}

	return &deskv1.SendTargetedNotificationResponse{
		DeliveredCount:   int32(len(deliveredUserIDs)),
		DeliveredUserIds: deliveredUserIDs,
	}, nil
}

// ResolveInboxByBiz 内部机器接口：按业务单据批量归档 OPEN 待办并清零未读，同事务写 Outbox 广播消红点事件。
func (s *DeskServer) ResolveInboxByBiz(
	ctx context.Context,
	req *deskv1.ResolveInboxByBizRequest,
) (*deskv1.ResolveInboxByBizResponse, error) {
	if s == nil || s.svcCtx == nil || s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "desk database not initialized")
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request cannot be empty")
	}

	tenantID, err := resolveMachineTenant(ctx, req.TenantId)
	if err != nil {
		return nil, err
	}
	dbCtx := tenant.WithTenant(ctx, tenantID)

	bizType := strings.TrimSpace(req.BizType)
	if bizType == "" || utf8.RuneCountInString(bizType) > maxInboxBizTypeLen {
		return nil, status.Error(codes.InvalidArgument, "biz_type is invalid")
	}
	if req.BizId <= 0 {
		return nil, status.Error(codes.InvalidArgument, "biz_id must be greater than 0")
	}

	handledByName := truncateRunes(strings.TrimSpace(req.HandledByName), maxInboxHandledNameLen)
	handleResult := truncateRunes(strings.TrimSpace(req.HandleResult), maxInboxHandleResultLen)
	var handledBy *int64
	updateUser := int64(0)
	if req.HandledBy > 0 {
		hb := req.HandledBy
		handledBy = &hb
		updateUser = hb
	}

	now := time.Now().UTC()
	hasOutbox := s.svcCtx.MQBroker != nil && deskHasTable(s.svcCtx.DB, &mq.OutboxRecord{}, "blade_mq_outbox")
	var resolvedCount int32
	var affectedUserIDs []int64
	var resolvedEvent events.InboxResolvedEvent

	const resolveSQLPG = `
UPDATE blade_desk_inbox
SET action_status = ?,
    handled_by = ?,
    handled_by_name = ?,
    handled_at = ?,
    handle_result = ?,
    is_read = ?,
    read_time = COALESCE(read_time, ?),
    sync_seq = nextval('blade_desk_inbox_sync_seq'),
    update_user = ?,
    update_time = ?
WHERE tenant_id = ?
  AND biz_type = ?
  AND biz_id = ?
  AND action_status = ?
  AND is_deleted = 0
RETURNING recipient_user_id, sync_seq`

	type resolvedRow struct {
		ID              int64 `gorm:"column:id"`
		RecipientUserID int64 `gorm:"column:recipient_user_id"`
		SyncSeq         int64 `gorm:"column:sync_seq"`
	}

	err = s.svcCtx.DB.WithContext(dbCtx).Transaction(func(tx *gorm.DB) error {
		var rows []resolvedRow
		if tx.Dialector != nil && tx.Dialector.Name() == database.DriverPostgres && s.syncSeqFn == nil {
			if err := tx.Raw(
				resolveSQLPG,
				model.InboxActionStatusHandled,
				handledBy,
				handledByName,
				now,
				handleResult,
				true,
				now,
				updateUser,
				now,
				tenantID,
				bizType,
				req.BizId,
				model.InboxActionStatusOpen,
			).Scan(&rows).Error; err != nil {
				return err
			}
		} else {
			if err := tx.Model(&model.InboxItem{}).
				Select("id, recipient_user_id").
				Where("tenant_id = ? AND biz_type = ? AND biz_id = ? AND action_status = ? AND is_deleted = 0",
					tenantID, bizType, req.BizId, model.InboxActionStatusOpen).
				Order("id ASC").
				Find(&rows).Error; err != nil {
				return err
			}
			if len(rows) > 0 {
				seqs, seqErr := s.allocateInboxSyncSeqs(tx, len(rows))
				if seqErr != nil {
					return seqErr
				}
				for i := range rows {
					rows[i].SyncSeq = seqs[i]
					res := tx.Model(&model.InboxItem{}).
						Where("id = ? AND tenant_id = ? AND action_status = ? AND is_deleted = 0",
							rows[i].ID, tenantID, model.InboxActionStatusOpen).
						Updates(map[string]any{
							"action_status":   model.InboxActionStatusHandled,
							"handled_by":      handledBy,
							"handled_by_name": handledByName,
							"handled_at":      now,
							"handle_result":   handleResult,
							"is_read":         true,
							"read_time":       gorm.Expr("COALESCE(read_time, ?)", now),
							"sync_seq":        rows[i].SyncSeq,
							"update_user":     updateUser,
							"update_time":     now,
						})
					if res.Error != nil {
						return res.Error
					}
				}
			}
		}

		if len(rows) == 0 {
			return nil
		}

		rawIDs := make([]int64, 0, len(rows))
		syncSeqs := make(map[int64]int64, len(rows))
		for _, r := range rows {
			rawIDs = append(rawIDs, r.RecipientUserID)
			if r.SyncSeq > syncSeqs[r.RecipientUserID] {
				syncSeqs[r.RecipientUserID] = r.SyncSeq
			}
		}
		resolvedCount = int32(len(rows))
		affectedUserIDs = deduplicateRawIDs(rawIDs)
		eventIDs := make([]events.ID, 0, len(affectedUserIDs))
		for _, uid := range affectedUserIDs {
			eventIDs = append(eventIDs, events.ID(uid))
		}

		resolvedEvent = events.InboxResolvedEvent{
			TenantID:        tenantID,
			BizType:         bizType,
			BizID:           events.ID(req.BizId),
			HandledBy:       events.ID(updateUser),
			HandledByName:   handledByName,
			HandledAt:       now.Format(time.RFC3339Nano),
			HandleResult:    handleResult,
			AffectedUserIDs: eventIDs,
			SyncSeqs:        syncSeqs,
		}
		if hasOutbox {
			return mq.PublishInTx(dbCtx, tx, events.TopicInboxResolved, resolvedEvent, mq.WithKey(tenantID))
		}
		return nil
	})
	if err != nil {
		logger.Component("desk.inbox").Error(dbCtx, "resolve inbox by biz failed",
			logger.Event("desk.inbox.resolve.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "resolve inbox by biz failed")
	}

	if resolvedCount > 0 {
		s.dispatchOutboxOrDirect(dbCtx, hasOutbox, events.TopicInboxResolved, resolvedEvent, tenantID)
	}

	return &deskv1.ResolveInboxByBizResponse{
		ResolvedCount:   resolvedCount,
		AffectedUserIds: affectedUserIDs,
	}, nil
}

// ListMyInbox 分页查询当前登录用户的个人定向收件箱并返回未读与待办计数。
func (s *DeskServer) ListMyInbox(
	ctx context.Context,
	req *deskv1.ListMyInboxRequest,
) (*deskv1.ListMyInboxResponse, error) {
	if s == nil || s.svcCtx == nil || s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "desk database not initialized")
	}
	tenantID, claims, err := requireInboxUserIdentity(ctx)
	if err != nil {
		return nil, err
	}
	dbCtx := tenant.WithTenant(ctx, tenantID)

	var reqCurrent, reqSize int64
	var actionStatus string
	var unreadOnly bool
	if req != nil {
		reqCurrent, reqSize = req.Current, req.Size
		actionStatus = strings.TrimSpace(req.ActionStatus)
		if actionStatus != "" && !model.IsValidInboxActionStatus(actionStatus) {
			return nil, status.Error(codes.InvalidArgument, "invalid action_status filter")
		}
		unreadOnly = req.UnreadOnly
	}
	current, size := database.NormalizePage(reqCurrent, reqSize, 10, 100)

	query := s.svcCtx.DB.WithContext(dbCtx).
		Model(&model.InboxItem{}).
		Where("tenant_id = ? AND recipient_user_id = ? AND is_deleted = 0", tenantID, claims.UserID)
	if actionStatus != "" {
		query = query.Where("action_status = ?", actionStatus)
	}
	if unreadOnly {
		query = query.Where("is_read = ?", false)
	}

	var total int64
	if err := query.Count(&total).Error; err != nil {
		logger.Component("desk.inbox").Error(dbCtx, "count my inbox failed",
			logger.Event("desk.inbox.count.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "count my inbox failed")
	}

	var items []model.InboxItem
	if total > 0 {
		offset := int((current - 1) * size)
		if err := query.Order("create_time desc, id desc").Offset(offset).Limit(int(size)).Find(&items).Error; err != nil {
			logger.Component("desk.inbox").Error(dbCtx, "query my inbox failed",
				logger.Event("desk.inbox.list.failed"),
				logger.Err(err),
			)
			return nil, status.Error(codes.Internal, "query my inbox failed")
		}
	}

	unreadCount, openActionCount, err := queryInboxSummary(dbCtx, s.svcCtx.DB, tenantID, claims.UserID)
	if err != nil {
		logger.Component("desk.inbox").Error(dbCtx, "query inbox summary failed",
			logger.Event("desk.inbox.summary.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "query inbox summary failed")
	}

	records := make([]*deskv1.InboxItem, 0, len(items))
	for _, item := range items {
		records = append(records, toProtoInboxItem(item))
	}

	return &deskv1.ListMyInboxResponse{
		Records:         records,
		Total:           total,
		Size:            size,
		Current:         current,
		UnreadCount:     unreadCount,
		OpenActionCount: openActionCount,
	}, nil
}

// GetMyInboxSummary 获取当前登录用户的个人定向收件箱未读数与待处理计数。
func (s *DeskServer) GetMyInboxSummary(
	ctx context.Context,
	_ *deskv1.GetMyInboxSummaryRequest,
) (*deskv1.GetMyInboxSummaryResponse, error) {
	if s == nil || s.svcCtx == nil || s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "desk database not initialized")
	}
	tenantID, claims, err := requireInboxUserIdentity(ctx)
	if err != nil {
		return nil, err
	}
	dbCtx := tenant.WithTenant(ctx, tenantID)

	unreadCount, openActionCount, err := queryInboxSummary(dbCtx, s.svcCtx.DB, tenantID, claims.UserID)
	if err != nil {
		logger.Component("desk.inbox").Error(dbCtx, "get inbox summary failed",
			logger.Event("desk.inbox.summary.get.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "get inbox summary failed")
	}

	return &deskv1.GetMyInboxSummaryResponse{
		UnreadCount:     unreadCount,
		OpenActionCount: openActionCount,
	}, nil
}

// MarkInboxRead 将当前登录用户本人收件箱中的单条或全部未读通知标记为已读。
func (s *DeskServer) MarkInboxRead(
	ctx context.Context,
	req *deskv1.MarkInboxReadRequest,
) (*deskv1.MarkInboxReadResponse, error) {
	if s == nil || s.svcCtx == nil || s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "desk database not initialized")
	}
	tenantID, claims, err := requireInboxUserIdentity(ctx)
	if err != nil {
		return nil, err
	}
	if req == nil || (!req.MarkAll && req.Id <= 0) {
		return nil, status.Error(codes.InvalidArgument, "id or mark_all must be specified")
	}
	dbCtx := tenant.WithTenant(ctx, tenantID)

	now := time.Now().UTC()
	var updatedCount int64
	var unreadCount int64
	var openActionCount int64

	err = s.svcCtx.DB.WithContext(dbCtx).Transaction(func(tx *gorm.DB) error {
		if req.MarkAll {
			if tx.Dialector != nil && tx.Dialector.Name() == database.DriverPostgres && s.syncSeqFn == nil {
				res := tx.Exec(
					`UPDATE blade_desk_inbox
SET is_read = true, read_time = ?, sync_seq = nextval('blade_desk_inbox_sync_seq'), update_user = ?, update_time = ?
WHERE tenant_id = ? AND recipient_user_id = ? AND is_deleted = 0 AND is_read = false`,
					now, claims.UserID, now, tenantID, claims.UserID,
				)
				if res.Error != nil {
					return res.Error
				}
				updatedCount = res.RowsAffected
			} else {
				var unreadIDs []int64
				if err := tx.Model(&model.InboxItem{}).
					Where("tenant_id = ? AND recipient_user_id = ? AND is_deleted = 0 AND is_read = ?",
						tenantID, claims.UserID, false).
					Order("id ASC").
					Pluck("id", &unreadIDs).Error; err != nil {
					return err
				}
				if len(unreadIDs) > 0 {
					seqs, seqErr := s.allocateInboxSyncSeqs(tx, len(unreadIDs))
					if seqErr != nil {
						return seqErr
					}
					for i, id := range unreadIDs {
						res := tx.Model(&model.InboxItem{}).
							Where("id = ? AND tenant_id = ? AND recipient_user_id = ? AND is_deleted = 0 AND is_read = ?",
								id, tenantID, claims.UserID, false).
							Updates(map[string]any{
								"is_read":     true,
								"read_time":   now,
								"sync_seq":    seqs[i],
								"update_user": snowflake.ID(claims.UserID),
								"update_time": now,
							})
						if res.Error != nil {
							return res.Error
						}
						updatedCount += res.RowsAffected
					}
				}
			}
		} else {
			seqs, seqErr := s.allocateInboxSyncSeqs(tx, 1)
			if seqErr != nil {
				return seqErr
			}
			updates := map[string]any{
				"is_read":     true,
				"read_time":   now,
				"sync_seq":    seqs[0],
				"update_user": snowflake.ID(claims.UserID),
				"update_time": now,
			}
			res := tx.Model(&model.InboxItem{}).
				Where("id = ? AND tenant_id = ? AND recipient_user_id = ? AND is_deleted = 0 AND is_read = ?",
					req.Id, tenantID, claims.UserID, false).
				Updates(updates)
			if res.Error != nil {
				return res.Error
			}
			updatedCount = res.RowsAffected
			if updatedCount == 0 {
				var existsCount int64
				if err := tx.Model(&model.InboxItem{}).
					Where("id = ? AND tenant_id = ? AND recipient_user_id = ? AND is_deleted = 0",
						req.Id, tenantID, claims.UserID).
					Count(&existsCount).Error; err != nil {
					return err
				}
				if existsCount == 0 {
					return status.Error(codes.NotFound, i18n.Text(ctx, "通知记录不存在", "Inbox item not found"))
				}
			}
		}

		var sumErr error
		unreadCount, openActionCount, sumErr = queryInboxSummary(dbCtx, tx, tenantID, claims.UserID)
		return sumErr
	})
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		logger.Component("desk.inbox").Error(dbCtx, "mark inbox read failed",
			logger.Event("desk.inbox.mark_read.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "mark inbox read failed")
	}

	return &deskv1.MarkInboxReadResponse{
		UpdatedCount:    updatedCount,
		UnreadCount:     unreadCount,
		OpenActionCount: openActionCount,
	}, nil
}

// SyncMyInbox 基于单调游标 sync_seq 增量同步当前登录用户的个人定向收件箱。
// 当 after_seq == 0 或游标早于清理窗口边界时返回 full_resync_required = true，引导客户端平滑回退全量刷新。
func (s *DeskServer) SyncMyInbox(
	ctx context.Context,
	req *deskv1.SyncMyInboxRequest,
) (*deskv1.SyncMyInboxResponse, error) {
	if s == nil || s.svcCtx == nil || s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "desk database not initialized")
	}
	tenantID, claims, err := requireInboxUserIdentity(ctx)
	if err != nil {
		return nil, err
	}
	dbCtx := tenant.WithTenant(ctx, tenantID)

	var afterSeq, limit int64
	if req != nil {
		afterSeq = req.AfterSeq
		limit = req.Limit
	}
	if afterSeq < 0 {
		return nil, status.Error(codes.InvalidArgument, "after_seq must not be negative")
	}
	if limit <= 0 {
		limit = defaultInboxSyncLimit
	}
	if limit > maxInboxSyncLimit {
		limit = maxInboxSyncLimit
	}

	unreadCount, openActionCount, err := queryInboxSummary(dbCtx, s.svcCtx.DB, tenantID, claims.UserID)
	if err != nil {
		logger.Component("desk.inbox").Error(dbCtx, "sync inbox summary failed",
			logger.Event("desk.inbox.sync.summary.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "query inbox summary failed")
	}

	var maxSeq int64
	if err := s.svcCtx.DB.WithContext(dbCtx).
		Model(&model.InboxItem{}).
		Select("COALESCE(MAX(sync_seq), 0)").
		Where("tenant_id = ? AND recipient_user_id = ? AND is_deleted = 0", tenantID, claims.UserID).
		Scan(&maxSeq).Error; err != nil {
		logger.Component("desk.inbox").Error(dbCtx, "sync inbox max seq query failed",
			logger.Event("desk.inbox.sync.max_seq.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "query inbox sync cursor failed")
	}

	cleanupWatermark := s.getInboxCleanupWatermark(dbCtx, tenantID)
	if afterSeq == 0 || (cleanupWatermark > 0 && afterSeq < cleanupWatermark) {
		return &deskv1.SyncMyInboxResponse{
			NextSeq:            maxSeq,
			HasMore:            false,
			FullResyncRequired: true,
			UnreadCount:        unreadCount,
			OpenActionCount:    openActionCount,
		}, nil
	}

	var rows []model.InboxItem
	if err := s.svcCtx.DB.WithContext(dbCtx).
		Where("tenant_id = ? AND recipient_user_id = ? AND is_deleted = 0 AND sync_seq > ?", tenantID, claims.UserID, afterSeq).
		Order("sync_seq asc, id asc").
		Limit(int(limit + 1)).
		Find(&rows).Error; err != nil {
		logger.Component("desk.inbox").Error(dbCtx, "sync inbox query failed",
			logger.Event("desk.inbox.sync.query.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "sync inbox failed")
	}

	hasMore := int64(len(rows)) > limit
	if hasMore {
		rows = rows[:limit]
	}

	items := make([]*deskv1.InboxItem, 0, len(rows))
	nextSeq := afterSeq
	if maxSeq > nextSeq {
		nextSeq = maxSeq
	}
	if len(rows) > 0 {
		nextSeq = rows[len(rows)-1].SyncSeq
		for _, item := range rows {
			items = append(items, toProtoInboxItem(item))
		}
	}

	return &deskv1.SyncMyInboxResponse{
		Items:              items,
		NextSeq:            nextSeq,
		HasMore:            hasMore,
		FullResyncRequired: false,
		UnreadCount:        unreadCount,
		OpenActionCount:    openActionCount,
	}, nil
}

// GetNotificationPreferences 读取当前登录用户的通知订阅偏好，缺省事件默认开启站内通知且关闭邮件通知。
func (s *DeskServer) GetNotificationPreferences(
	ctx context.Context,
	_ *deskv1.GetNotificationPreferencesRequest,
) (*deskv1.GetNotificationPreferencesResponse, error) {
	if s == nil || s.svcCtx == nil || s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "desk database not initialized")
	}
	tenantID, claims, err := requireInboxUserIdentity(ctx)
	if err != nil {
		return nil, err
	}
	dbCtx := tenant.WithTenant(ctx, tenantID)

	var saved []model.NotificationPreference
	if err := s.svcCtx.DB.WithContext(dbCtx).
		Where("tenant_id = ? AND user_id = ? AND is_deleted = 0", tenantID, claims.UserID).
		Find(&saved).Error; err != nil {
		logger.Component("desk.inbox").Error(dbCtx, "get notification preferences failed",
			logger.Event("desk.inbox.preferences.get.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "get notification preferences failed")
	}

	byEvent := make(map[string]model.NotificationPreference, len(saved))
	for _, pref := range saved {
		byEvent[pref.EventType] = pref
	}

	known := model.KnownInboxEventTypes()
	records := make([]*deskv1.NotificationPreference, 0, len(known))
	for _, eventType := range known {
		mandatory := notification.IsMandatoryLegacyEventType(eventType)
		if pref, ok := byEvent[eventType]; ok {
			digestMode := notification.NormalizeDigestMode(pref.EmailDigestMode)
			if !notification.IsValidDigestMode(digestMode) {
				digestMode = model.NotifEmailDigestImmediate
			}
			inboxEnabled := pref.InboxEnabled
			if mandatory {
				inboxEnabled = true
			}
			records = append(records, &deskv1.NotificationPreference{
				EventType:       eventType,
				InboxEnabled:    inboxEnabled,
				EmailEnabled:    pref.EmailEnabled,
				EmailDigestMode: digestMode,
				Mandatory:       mandatory,
			})
			continue
		}
		records = append(records, &deskv1.NotificationPreference{
			EventType:       eventType,
			InboxEnabled:    true,
			EmailEnabled:    false,
			EmailDigestMode: model.NotifEmailDigestImmediate,
			Mandatory:       mandatory,
		})
	}

	return &deskv1.GetNotificationPreferencesResponse{
		Records: records,
	}, nil
}

// SaveNotificationPreference 保存当前登录用户的单类事件订阅偏好。
// 强触达（mandatory）事件禁止关闭站内信；email_digest_mode 仅支持 IMMEDIATE | DIGEST_5M | DIGEST_1H。
func (s *DeskServer) SaveNotificationPreference(
	ctx context.Context,
	req *deskv1.SaveNotificationPreferenceRequest,
) (*deskv1.SaveNotificationPreferenceResponse, error) {
	if s == nil || s.svcCtx == nil || s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "desk database not initialized")
	}
	tenantID, claims, err := requireInboxUserIdentity(ctx)
	if err != nil {
		return nil, err
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request cannot be empty")
	}
	eventType := strings.TrimSpace(req.EventType)
	if !model.IsValidInboxEventType(eventType) {
		return nil, status.Error(codes.InvalidArgument, "unsupported inbox event_type")
	}
	mandatory := notification.IsMandatoryLegacyEventType(eventType)
	if mandatory && !req.InboxEnabled {
		return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "强触达通知不支持关闭站内提醒", "Mandatory notifications cannot disable inbox alerts"))
	}
	digestMode := notification.NormalizeDigestMode(req.EmailDigestMode)
	if !notification.IsValidDigestMode(digestMode) {
		return nil, status.Error(codes.InvalidArgument, "unsupported email_digest_mode")
	}
	dbCtx := tenant.WithTenant(ctx, tenantID)

	now := time.Now().UTC()
	pref := model.NotificationPreference{
		ID:              snowflake.NextID(),
		UserID:          snowflake.ID(claims.UserID),
		EventType:       eventType,
		InboxEnabled:    req.InboxEnabled,
		EmailEnabled:    req.EmailEnabled,
		EmailDigestMode: digestMode,
		TenantID:        tenantID,
		CreateUser:      snowflake.ID(claims.UserID),
		CreateDept:      snowflake.ID(claims.DeptID),
		CreateTime:      now,
		UpdateUser:      snowflake.ID(claims.UserID),
		UpdateTime:      now,
		Status:          1,
		IsDeleted:       0,
	}

	if err := s.svcCtx.DB.WithContext(dbCtx).
		Clauses(clause.OnConflict{
			Columns: []clause.Column{
				{Name: "tenant_id"},
				{Name: "user_id"},
				{Name: "event_type"},
			},
			DoUpdates: clause.Assignments(map[string]any{
				"inbox_enabled":     req.InboxEnabled,
				"email_enabled":     req.EmailEnabled,
				"email_digest_mode": digestMode,
				"update_user":       snowflake.ID(claims.UserID),
				"update_time":       now,
			}),
		}).
		Create(&pref).Error; err != nil {
		logger.Component("desk.inbox").Error(dbCtx, "save notification preference failed",
			logger.Event("desk.inbox.preferences.save.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "save notification preference failed")
	}

	return &deskv1.SaveNotificationPreferenceResponse{
		Preference: &deskv1.NotificationPreference{
			EventType:       eventType,
			InboxEnabled:    req.InboxEnabled,
			EmailEnabled:    req.EmailEnabled,
			EmailDigestMode: digestMode,
			Mandatory:       mandatory,
		},
	}, nil
}

func (s *DeskServer) dispatchOutboxOrDirect(ctx context.Context, hasOutbox bool, topic string, payload any, tenantID string) {
	if hasOutbox {
		s.flushOutboxOnce(ctx)
		return
	}
	if s.svcCtx != nil && s.svcCtx.MQBroker != nil {
		_ = s.svcCtx.MQBroker.Publish(ctx, topic, payload, mq.WithKey(tenantID))
	}
}

func resolveMachineTenant(ctx context.Context, reqTenantID string) (string, error) {
	ctxTenant, hasCtxTenant := tenant.ExplicitFromTenant(ctx)
	cleanReq := strings.TrimSpace(reqTenantID)
	if hasCtxTenant && cleanReq != "" && ctxTenant != cleanReq {
		return "", status.Error(codes.PermissionDenied, i18n.Text(ctx, "租户标识不匹配", "Tenant mismatch"))
	}
	if cleanReq != "" {
		return cleanReq, nil
	}
	if hasCtxTenant {
		return ctxTenant, nil
	}
	return "", status.Error(codes.InvalidArgument, "tenant_id is required")
}

func requireInboxUserIdentity(ctx context.Context) (string, *jwt.BladeClaims, error) {
	claims, err := jwt.RequireTenantClaims(ctx)
	if err != nil {
		return "", nil, err
	}
	return claims.TenantID, claims, nil
}

func queryInboxSummary(ctx context.Context, db *gorm.DB, tenantID string, userID int64) (int64, int64, error) {
	var unreadCount int64
	if err := db.WithContext(ctx).
		Model(&model.InboxItem{}).
		Where("tenant_id = ? AND recipient_user_id = ? AND is_deleted = 0 AND is_read = ?", tenantID, userID, false).
		Count(&unreadCount).Error; err != nil {
		return 0, 0, err
	}
	var openActionCount int64
	if err := db.WithContext(ctx).
		Model(&model.InboxItem{}).
		Where("tenant_id = ? AND recipient_user_id = ? AND is_deleted = 0 AND action_status = ?", tenantID, userID, model.InboxActionStatusOpen).
		Count(&openActionCount).Error; err != nil {
		return 0, 0, err
	}
	return unreadCount, openActionCount, nil
}

func toProtoInboxItem(item model.InboxItem) *deskv1.InboxItem {
	out := &deskv1.InboxItem{
		Id:              item.ID.Int64(),
		RecipientUserId: item.RecipientUserID.Int64(),
		EventType:       item.EventType,
		BizType:         item.BizType,
		BizId:           item.BizID.Int64(),
		Title:           item.Title,
		Summary:         item.Summary,
		ActionUrl:       item.ActionURL,
		ActionStatus:    item.ActionStatus,
		HandledByName:   item.HandledByName,
		HandleResult:    item.HandleResult,
		IsRead:          item.IsRead,
		CreateTime:      item.CreateTime.UTC().Format(time.RFC3339Nano),
		SyncSeq:         item.SyncSeq,
	}
	if item.HandledBy != nil {
		out.HandledBy = item.HandledBy.Int64()
	}
	if item.HandledAt != nil && !item.HandledAt.IsZero() {
		out.HandledAt = item.HandledAt.UTC().Format(time.RFC3339Nano)
	}
	if item.ReadTime != nil && !item.ReadTime.IsZero() {
		out.ReadTime = item.ReadTime.UTC().Format(time.RFC3339Nano)
	}
	return out
}

func deduplicatePositiveUserIDs(ids []int64) ([]int64, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	seen := make(map[int64]struct{}, len(ids))
	out := make([]int64, 0, len(ids))
	for _, id := range ids {
		if id <= 0 {
			return nil, status.Error(codes.InvalidArgument, "recipient_user_ids must be positive")
		}
		if _, exists := seen[id]; exists {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out, nil
}

func deduplicateRawIDs(ids []int64) []int64 {
	seen := make(map[int64]struct{}, len(ids))
	out := make([]int64, 0, len(ids))
	for _, id := range ids {
		if _, exists := seen[id]; exists {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}

func excludeUserIDs(all, excluded []int64) []int64 {
	if len(excluded) == 0 {
		return all
	}
	skip := make(map[int64]struct{}, len(excluded))
	for _, id := range excluded {
		skip[id] = struct{}{}
	}
	out := make([]int64, 0, len(all))
	for _, id := range all {
		if _, blocked := skip[id]; !blocked {
			out = append(out, id)
		}
	}
	return out
}

func truncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 || utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	count := 0
	for i := range s {
		if count == maxRunes {
			return s[:i]
		}
		count++
	}
	return s
}

const inboxInsertBatchSize = 500

type inboxInsertedRow struct {
	ID              int64 `gorm:"column:id"`
	RecipientUserID int64 `gorm:"column:recipient_user_id"`
	SyncSeq         int64 `gorm:"column:sync_seq"`
}

// buildInboxBatchInsertPostgresSQL 构造 PostgreSQL 批量幂等写入 blade_desk_inbox 的 INSERT ... ON CONFLICT DO NOTHING RETURNING 语句。
// 每次调用最多接收一批行（22 个绑定参数/行），确保不触及 PostgreSQL 65535 参数上限并精确返回实际插入的 id、recipient_user_id 与 sync_seq。
func buildInboxBatchInsertPostgresSQL(items []model.InboxItem) (string, []any) {
	if len(items) == 0 {
		return "", nil
	}
	const rowPlaceholders = "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
	placeholders := make([]string, len(items))
	args := make([]any, 0, len(items)*22)
	for i, item := range items {
		placeholders[i] = rowPlaceholders
		args = append(args,
			item.ID.Int64(),
			item.RecipientUserID.Int64(),
			item.EventType,
			item.BizType,
			item.BizID.Int64(),
			item.Title,
			item.Summary,
			item.ActionURL,
			item.ActionStatus,
			item.HandledByName,
			item.HandleResult,
			item.IsRead,
			item.ChannelMask,
			item.SyncSeq,
			item.TenantID,
			item.CreateUser.Int64(),
			item.CreateDept.Int64(),
			item.CreateTime,
			item.UpdateUser.Int64(),
			item.UpdateTime,
			item.Status,
			item.IsDeleted,
		)
	}
	sqlStmt := fmt.Sprintf(
		"INSERT INTO %s (id, recipient_user_id, event_type, biz_type, biz_id, title, summary, action_url, action_status, handled_by_name, handle_result, is_read, channel_mask, sync_seq, tenant_id, create_user, create_dept, create_time, update_user, update_time, status, is_deleted) VALUES %s ON CONFLICT (tenant_id, recipient_user_id, event_type, biz_type, biz_id) DO NOTHING RETURNING id, recipient_user_id, sync_seq",
		(model.InboxItem{}).TableName(),
		strings.Join(placeholders, ", "),
	)
	return sqlStmt, args
}

func insertInboxItemsBatchPostgres(tx *gorm.DB, items []model.InboxItem) ([]inboxInsertedRow, error) {
	if len(items) == 0 {
		return nil, nil
	}
	inserted := make([]inboxInsertedRow, 0, len(items))
	for start := 0; start < len(items); start += inboxInsertBatchSize {
		end := start + inboxInsertBatchSize
		if end > len(items) {
			end = len(items)
		}
		sqlStmt, args := buildInboxBatchInsertPostgresSQL(items[start:end])
		var batchRows []inboxInsertedRow
		if err := tx.Raw(sqlStmt, args...).Scan(&batchRows).Error; err != nil {
			return nil, err
		}
		inserted = append(inserted, batchRows...)
	}
	return inserted, nil
}
