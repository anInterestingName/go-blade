package notification

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-blade/api/events"
	mailv1 "github.com/go-blade/api/proto/mail/v1"
	notificationv1 "github.com/go-blade/api/proto/notification/v1"
	"github.com/go-blade/pkg/jwt"
	pkgmail "github.com/go-blade/pkg/mail"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/desk/internal/model"
	"github.com/go-blade/services/desk/internal/notification/webhook"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	// MaxReplayBatchSize 限制单次批量重放投递记录的最大条数。
	MaxReplayBatchSize = 50
	defaultPageSize    = 20
	maxPageSize        = 100
)

// DeliveryReplayerFunc 定义按渠道执行单条投递幂等重放的回调函数。
type DeliveryReplayerFunc func(ctx context.Context, eventRecordID int64, tenantID string, delivery model.NotifDelivery) error

var registeredDeliveryReplayers sync.Map // map[string]DeliveryReplayerFunc

func deliveryReplayerKey(s *NotificationServer, channel string) string {
	return fmt.Sprintf("%p:%s", s, strings.ToUpper(strings.TrimSpace(channel)))
}

// SetDeliveryReplayer 为指定 NotificationServer 的目标渠道注册自定义投递重放函数（例如单测桩或外部扩展）。
func SetDeliveryReplayer(s *NotificationServer, channel string, fn DeliveryReplayerFunc) {
	if s == nil {
		return
	}
	key := deliveryReplayerKey(s, channel)
	if fn == nil {
		registeredDeliveryReplayers.Delete(key)
		return
	}
	registeredDeliveryReplayers.Store(key, fn)
}

func getDeliveryReplayer(s *NotificationServer, channel string) DeliveryReplayerFunc {
	if s == nil {
		return nil
	}
	v, ok := registeredDeliveryReplayers.Load(deliveryReplayerKey(s, channel))
	if !ok {
		return nil
	}
	fn, _ := v.(DeliveryReplayerFunc)
	return fn
}

var deliveryEmailRe = regexp.MustCompile(`[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}`)

func redactDeliveryEmails(s string) string {
	return deliveryEmailRe.ReplaceAllStringFunc(s, func(addr string) string {
		at := strings.IndexByte(addr, '@')
		if at <= 0 {
			return "***"
		}
		if at == 1 {
			return "*" + addr[at:]
		}
		return addr[:1] + "***" + addr[at:]
	})
}

func toProtoDeliveryLog(row model.NotifDelivery) *notificationv1.DeliveryLog {
	out := &notificationv1.DeliveryLog{
		Id:              row.ID.Int64(),
		EventRecordId:   row.EventRecordID.Int64(),
		EventCode:       row.EventCode,
		Channel:         row.Channel,
		TargetType:      row.TargetType,
		TargetId:        row.TargetID.Int64(),
		TargetMasked:    row.TargetMasked,
		DeliveryStatus:  row.DeliveryStatus,
		SuppressReason:  row.SuppressReason,
		RetryCount:      row.RetryCount,
		ErrorCode:       row.ErrorCode,
		ErrorMessage:    redactDeliveryEmails(row.ErrorMessage),
		ProviderReceipt: row.ProviderReceipt,
		LatencyMs:       row.LatencyMs,
		TraceId:         row.TraceID,
		CreateTime:      row.CreateTime.UTC().Format(time.RFC3339Nano),
	}
	if row.LastAttemptAt != nil && !row.LastAttemptAt.IsZero() {
		out.LastAttemptAt = row.LastAttemptAt.UTC().Format(time.RFC3339Nano)
	}
	return out
}

func parseDeliveryTimeFilter(raw string) (time.Time, bool, error) {
	clean := strings.TrimSpace(raw)
	if clean == "" {
		return time.Time{}, false, nil
	}
	if t, err := time.Parse(time.RFC3339Nano, clean); err == nil {
		return t.UTC(), true, nil
	}
	if t, err := time.Parse(time.RFC3339, clean); err == nil {
		return t.UTC(), true, nil
	}
	return time.Time{}, false, status.Error(codes.InvalidArgument, "invalid time filter, expected RFC3339")
}

// ListDeliveryLogs 分页查询当前租户全渠道脱敏投递审计记录。
func (s *NotificationServer) ListDeliveryLogs(
	ctx context.Context,
	req *notificationv1.ListDeliveryLogsRequest,
) (*notificationv1.ListDeliveryLogsResponse, error) {
	if s == nil || s.svcCtx == nil || s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "desk database not initialized")
	}
	claims, err := jwt.RequireTenantClaims(ctx)
	if err != nil {
		return nil, err
	}
	current := int64(1)
	size := int64(defaultPageSize)
	if req != nil {
		if req.Current > 0 {
			current = req.Current
		}
		if req.Size > 0 {
			size = req.Size
		}
	}
	if size > maxPageSize {
		size = maxPageSize
	}

	dbCtx := tenant.WithTenant(ctx, claims.TenantID)
	q := s.svcCtx.DB.WithContext(dbCtx).
		Model(&model.NotifDelivery{}).
		Where("tenant_id = ? AND is_deleted = 0", claims.TenantID)

	if req != nil {
		if eventCode := strings.TrimSpace(req.EventCode); eventCode != "" {
			q = q.Where("event_code = ?", eventCode)
		}
		if ch := strings.ToUpper(strings.TrimSpace(req.Channel)); ch != "" {
			q = q.Where("channel = ?", ch)
		}
		if st := strings.ToUpper(strings.TrimSpace(req.DeliveryStatus)); st != "" {
			q = q.Where("delivery_status = ?", st)
		}
		startAt, hasStart, parseErr := parseDeliveryTimeFilter(req.StartTime)
		if parseErr != nil {
			return nil, parseErr
		}
		if hasStart {
			q = q.Where("create_time >= ?", startAt)
		}
		endAt, hasEnd, parseErr := parseDeliveryTimeFilter(req.EndTime)
		if parseErr != nil {
			return nil, parseErr
		}
		if hasEnd {
			q = q.Where("create_time <= ?", endAt)
		}
	}

	var total int64
	if err := q.Session(&gorm.Session{}).Count(&total).Error; err != nil {
		return nil, status.Error(codes.Internal, "count delivery logs failed")
	}

	var rows []model.NotifDelivery
	offset := int((current - 1) * size)
	if err := q.Order("create_time DESC, id DESC").
		Offset(offset).
		Limit(int(size)).
		Find(&rows).Error; err != nil {
		return nil, status.Error(codes.Internal, "list delivery logs failed")
	}

	records := make([]*notificationv1.DeliveryLog, 0, len(rows))
	for _, r := range rows {
		records = append(records, toProtoDeliveryLog(r))
	}
	return &notificationv1.ListDeliveryLogsResponse{
		Records: records,
		Total:   total,
		Current: current,
		Size:    size,
	}, nil
}

// GetDeliveryLog 查询单条脱敏投递审计详情（严格租户隔离，不存在返回 48712）。
func (s *NotificationServer) GetDeliveryLog(
	ctx context.Context,
	req *notificationv1.GetDeliveryLogRequest,
) (*notificationv1.DeliveryLog, error) {
	if s == nil || s.svcCtx == nil || s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "desk database not initialized")
	}
	claims, err := jwt.RequireTenantClaims(ctx)
	if err != nil {
		return nil, err
	}
	if req == nil || req.Id <= 0 {
		return nil, status.Error(codes.InvalidArgument, "delivery id is required")
	}

	dbCtx := tenant.WithTenant(ctx, claims.TenantID)
	var row model.NotifDelivery
	err = s.svcCtx.DB.WithContext(dbCtx).
		Where("id = ? AND tenant_id = ? AND is_deleted = 0", req.Id, claims.TenantID).
		First(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, xerr.ToGrpcError(xerr.NewCode(xerr.NotifDeliveryNotFound))
	}
	if err != nil {
		return nil, status.Error(codes.Internal, "get delivery log failed")
	}
	return toProtoDeliveryLog(row), nil
}

func isReplayableDeliveryStatus(st string) bool {
	return st == model.NotifDeliveryFailed || st == model.NotifDeliveryDeadLetter
}

type replayOutcome struct {
	ok              bool
	status          string
	suppressReason  string
	errorCode       string
	errorMessage    string
	providerReceipt string
	latencyMs       int32
}

// ReplayDeliveries 单条或批量幂等重放失败/死信投递记录（单批上限 50 条，逐项返回结果不中断批次）。
func (s *NotificationServer) ReplayDeliveries(
	ctx context.Context,
	req *notificationv1.ReplayDeliveriesRequest,
) (*notificationv1.ReplayDeliveriesResponse, error) {
	if s == nil || s.svcCtx == nil || s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "desk database not initialized")
	}
	claims, err := jwt.RequireTenantClaims(ctx)
	if err != nil {
		return nil, err
	}
	if req == nil || len(req.Ids) == 0 {
		return nil, status.Error(codes.InvalidArgument, "delivery ids are required")
	}
	if len(req.Ids) > MaxReplayBatchSize {
		return nil, status.Errorf(codes.InvalidArgument, "replay batch exceeds maximum size %d", MaxReplayBatchSize)
	}

	dbCtx := tenant.WithTenant(ctx, claims.TenantID)
	results := make([]*notificationv1.ReplayDeliveryItem, 0, len(req.Ids))
	var succeeded, failed int32
	seen := make(map[int64]struct{}, len(req.Ids))

	for _, id := range req.Ids {
		if id <= 0 {
			failed++
			results = append(results, &notificationv1.ReplayDeliveryItem{
				Id:           id,
				Ok:           false,
				Status:       "INVALID",
				ErrorMessage: "invalid delivery id",
			})
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}

		var row model.NotifDelivery
		findErr := s.svcCtx.DB.WithContext(dbCtx).
			Where("id = ? AND tenant_id = ? AND is_deleted = 0", id, claims.TenantID).
			First(&row).Error
		if errors.Is(findErr, gorm.ErrRecordNotFound) {
			failed++
			results = append(results, &notificationv1.ReplayDeliveryItem{
				Id:           id,
				Ok:           false,
				Status:       "NOT_FOUND",
				ErrorMessage: fmt.Sprintf("[%d] delivery log not found", xerr.NotifDeliveryNotFound),
			})
			continue
		}
		if findErr != nil {
			failed++
			results = append(results, &notificationv1.ReplayDeliveryItem{
				Id:           id,
				Ok:           false,
				Status:       "ERROR",
				ErrorMessage: "query delivery log failed",
			})
			continue
		}
		if !isReplayableDeliveryStatus(row.DeliveryStatus) {
			failed++
			results = append(results, &notificationv1.ReplayDeliveryItem{
				Id:           id,
				Ok:           false,
				Status:       row.DeliveryStatus,
				ErrorMessage: fmt.Sprintf("[%d] 仅 FAILED 或 DEAD_LETTER 记录允许重放", xerr.NotifDeliveryReplayInvalid),
			})
			continue
		}

		outcome := s.executeDeliveryReplay(dbCtx, row)
		now := time.Now().UTC()
		if !outcome.ok {
			failed++
			safeMsg := truncateStr(redactDeliveryEmails(outcome.errorMessage), 500)
			updates := map[string]any{
				"retry_count":     row.RetryCount + 1,
				"error_message":   safeMsg,
				"last_attempt_at": now,
				"update_time":     now,
			}
			if outcome.errorCode != "" {
				updates["error_code"] = truncateStr(outcome.errorCode, 64)
			}
			if outcome.suppressReason != "" {
				updates["suppress_reason"] = truncateStr(outcome.suppressReason, 48)
			}
			if outcome.latencyMs > 0 {
				updates["latency_ms"] = outcome.latencyMs
			}
			_ = s.svcCtx.DB.WithContext(dbCtx).
				Model(&model.NotifDelivery{}).
				Where("id = ? AND tenant_id = ? AND is_deleted = 0", row.ID, claims.TenantID).
				Updates(updates).Error
			outStatus := outcome.status
			if outStatus == "" {
				outStatus = row.DeliveryStatus
			}
			results = append(results, &notificationv1.ReplayDeliveryItem{
				Id:           id,
				Ok:           false,
				Status:       outStatus,
				ErrorMessage: safeMsg,
			})
			continue
		}

		updates := map[string]any{
			"delivery_status": model.NotifDeliverySent,
			"retry_count":     row.RetryCount + 1,
			"suppress_reason": "",
			"error_code":      "",
			"error_message":   "",
			"last_attempt_at": now,
			"update_time":     now,
		}
		if outcome.providerReceipt != "" {
			updates["provider_receipt"] = truncateStr(outcome.providerReceipt, 128)
		}
		if outcome.latencyMs > 0 {
			updates["latency_ms"] = outcome.latencyMs
		}
		_ = s.svcCtx.DB.WithContext(dbCtx).
			Model(&model.NotifDelivery{}).
			Where("id = ? AND tenant_id = ? AND is_deleted = 0", row.ID, claims.TenantID).
			Updates(updates).Error
		succeeded++
		results = append(results, &notificationv1.ReplayDeliveryItem{
			Id:     id,
			Ok:     true,
			Status: model.NotifDeliverySent,
		})
	}

	return &notificationv1.ReplayDeliveriesResponse{
		Succeeded: succeeded,
		Failed:    failed,
		Results:   results,
	}, nil
}

func (s *NotificationServer) hasExistingSentDelivery(ctx context.Context, row model.NotifDelivery) bool {
	var sentCount int64
	_ = s.svcCtx.DB.WithContext(ctx).
		Model(&model.NotifDelivery{}).
		Where("tenant_id = ? AND event_record_id = ? AND channel = ? AND target_id = ? AND id <> ? AND delivery_status = ? AND is_deleted = 0",
			row.TenantID, row.EventRecordID, row.Channel, row.TargetID, row.ID, model.NotifDeliverySent).
		Count(&sentCount).Error
	return sentCount > 0
}

func (s *NotificationServer) executeDeliveryReplay(ctx context.Context, row model.NotifDelivery) replayOutcome {
	// 1. 优先调用显式注册的自定义重放器。
	if fn := getDeliveryReplayer(s, row.Channel); fn != nil {
		if err := fn(ctx, row.EventRecordID.Int64(), row.TenantID, row); err != nil {
			return replayOutcome{
				ok:           false,
				status:       row.DeliveryStatus,
				errorMessage: err.Error(),
			}
		}
		return replayOutcome{ok: true, status: model.NotifDeliverySent}
	}

	// 2. 幂等校验：同一事件+渠道+目标若已存在 SENT 投递记录，直接视为已送达不再重复外发。
	if s.hasExistingSentDelivery(ctx, row) {
		return replayOutcome{ok: true, status: model.NotifDeliverySent}
	}

	switch strings.ToUpper(strings.TrimSpace(row.Channel)) {
	case ChannelWebhook:
		return s.replayWebhookDelivery(ctx, row)
	case ChannelInbox:
		return s.replayInboxDelivery(ctx, row)
	case ChannelEmail:
		return s.replayEmailDelivery(ctx, row)
	default:
		return replayOutcome{
			ok:           false,
			status:       row.DeliveryStatus,
			errorMessage: fmt.Sprintf("replay handler unavailable for channel %s", row.Channel),
		}
	}
}

func (s *NotificationServer) resolveSingleReplayTarget(ctx context.Context, tenantID string, targetUserID int64, localeHint string) (ResolvedTarget, bool, error) {
	if targetUserID <= 0 {
		return ResolvedTarget{}, false, nil
	}
	if s.ResolveTargets != nil {
		targets, err := s.ResolveTargets(ctx, tenantID, &notificationv1.NotificationAudience{
			UserIds: []int64{targetUserID},
		})
		if err != nil {
			return ResolvedTarget{}, false, err
		}
		for _, t := range targets {
			if t.UserID == targetUserID {
				return t, true, nil
			}
		}
		return ResolvedTarget{}, false, nil
	}
	return ResolvedTarget{UserID: targetUserID, PreferredLocale: localeHint}, true, nil
}

// replayInboxDelivery 仅针对单条投递记录对应的 target_id 定向补发站内信（绕过偏好/免打扰抑制，绝不波及同事件其他用户）。
func (s *NotificationServer) replayInboxDelivery(ctx context.Context, row model.NotifDelivery) replayOutcome {
	dbCtx := tenant.WithTenant(ctx, row.TenantID)
	var rec model.NotifEventRecord
	if err := s.svcCtx.DB.WithContext(dbCtx).
		Where("id = ? AND tenant_id = ? AND is_deleted = 0", row.EventRecordID, row.TenantID).
		First(&rec).Error; err != nil {
		return replayOutcome{
			ok:           false,
			status:       row.DeliveryStatus,
			errorMessage: "event record not found for inbox replay",
		}
	}
	def, ok := LookupEvent(rec.EventCode)
	if !ok {
		return replayOutcome{
			ok:           false,
			status:       row.DeliveryStatus,
			errorMessage: fmt.Sprintf("unsupported event code: %s", rec.EventCode),
		}
	}
	var storedAud StoredAudience
	if err := json.Unmarshal([]byte(rec.AudienceJSON), &storedAud); err != nil {
		return replayOutcome{ok: false, status: row.DeliveryStatus, errorMessage: "decode audience_json failed"}
	}
	var vars map[string]string
	if err := json.Unmarshal([]byte(rec.VarsJSON), &vars); err != nil {
		return replayOutcome{ok: false, status: row.DeliveryStatus, errorMessage: "decode vars_json failed"}
	}

	target, found, resolveErr := s.resolveSingleReplayTarget(dbCtx, row.TenantID, row.TargetID.Int64(), rec.LocaleHint)
	if resolveErr != nil {
		return replayOutcome{ok: false, status: row.DeliveryStatus, errorMessage: resolveErr.Error()}
	}
	if !found {
		metrics.RecordNotifDelivery(ChannelInbox, metrics.NotifDeliveryStatusSuppressed, 0)
		return replayOutcome{
			ok:             false,
			status:         model.NotifDeliverySuppressed,
			suppressReason: SuppressChannelUnavailable,
			errorCode:      "TARGET_UNAVAILABLE",
			errorMessage:   "target user not found or inactive",
		}
	}

	now := time.Now().UTC().Truncate(time.Millisecond)
	legacyEventType := def.LegacyEventType
	if legacyEventType == "" {
		legacyEventType = rec.EventCode
	}
	actionStatus := storedAud.ActionStatus
	if actionStatus == "" {
		if rec.EventCode == EventCommerceRefundPending {
			actionStatus = model.InboxActionStatusOpen
		} else {
			actionStatus = model.InboxActionStatusInfo
		}
	}
	loc := strings.TrimSpace(target.PreferredLocale)
	if !IsValidLocale(loc) {
		loc = rec.LocaleHint
	}
	if !IsValidLocale(loc) {
		loc = LocaleZhCN
	}

	bizType := rec.BizType
	if bizType == "" {
		bizType = rec.EventCode
	}
	bizID := rec.BizID
	if bizID == 0 {
		bizID = rec.ID
	}

	hasOutbox := s.svcCtx.MQBroker != nil && s.svcCtx.DB.Migrator().HasTable(&mq.OutboxRecord{})
	var inserted bool
	var pushedEvent events.InboxPushedEvent
	start := time.Now()
	err := s.svcCtx.DB.WithContext(dbCtx).Transaction(func(tx *gorm.DB) error {
		seqs, seqErr := s.allocateSyncSeqs(tx, 1)
		if seqErr != nil {
			return seqErr
		}
		titleTpl, bodyTpl, urlTpl, format, _, tplErr := loadEffectiveTemplateWithDB(dbCtx, tx, row.TenantID, rec.EventCode, ChannelInbox, loc)
		if tplErr != nil {
			return tplErr
		}
		title, body, actionURL := RenderTemplate(titleTpl, bodyTpl, urlTpl, format, vars)
		if storedAud.ActionURL != "" {
			actionURL = storedAud.ActionURL
		}
		title = truncateStr(title, 200)
		body = truncateStr(body, 500)
		actionURL = truncateStr(actionURL, 256)

		item := model.InboxItem{
			ID:              snowflake.NextID(),
			RecipientUserID: snowflake.ID(target.UserID),
			EventType:       truncateStr(legacyEventType, 48),
			BizType:         truncateStr(bizType, 32),
			BizID:           bizID,
			Title:           title,
			Summary:         body,
			ActionURL:       actionURL,
			ActionStatus:    actionStatus,
			IsRead:          false,
			ChannelMask:     model.InboxChannelMaskInbox,
			SyncSeq:         seqs[0],
			EventCode:       rec.EventCode,
			Priority:        rec.Priority,
			GroupKey:        storedAud.GroupKey,
			MetadataJSON:    "{}",
			TenantID:        row.TenantID,
			CreateTime:      now,
			UpdateTime:      now,
			Status:          1,
			IsDeleted:       0,
		}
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
			inserted = true
			pushedEvent = events.InboxPushedEvent{
				TenantID:     row.TenantID,
				EventType:    truncateStr(legacyEventType, 48),
				BizType:      truncateStr(bizType, 32),
				BizID:        events.ID(bizID),
				Title:        title,
				Summary:      body,
				ActionURL:    actionURL,
				ActionStatus: actionStatus,
				CreateTime:   now.Format(time.RFC3339Nano),
				Recipients: []events.InboxPushedRecipient{
					{
						ID:              events.ID(item.ID),
						RecipientUserID: events.ID(item.RecipientUserID),
						SyncSeq:         item.SyncSeq,
					},
				},
			}
			if hasOutbox {
				if err := mq.PublishInTx(dbCtx, tx, events.TopicInboxPushed, pushedEvent, mq.WithKey(row.TenantID)); err != nil {
					return err
				}
			}
		}
		return nil
	})
	dur := time.Since(start)
	latencyMs := int32(dur.Milliseconds())
	if err != nil {
		metrics.RecordNotifDelivery(ChannelInbox, metrics.NotifDeliveryStatusFailed, dur)
		return replayOutcome{
			ok:           false,
			status:       row.DeliveryStatus,
			errorMessage: err.Error(),
			latencyMs:    latencyMs,
		}
	}
	metrics.RecordNotifDelivery(ChannelInbox, metrics.NotifDeliveryStatusSent, dur)
	if inserted {
		if hasOutbox {
			s.svcCtx.FlushOutboxOnce(dbCtx)
		} else if s.svcCtx.MQBroker != nil {
			_ = s.svcCtx.MQBroker.Publish(dbCtx, events.TopicInboxPushed, pushedEvent, mq.WithKey(row.TenantID))
		}
	}
	return replayOutcome{
		ok:        true,
		status:    model.NotifDeliverySent,
		latencyMs: latencyMs,
	}
}

// replayEmailDelivery 仅针对单条投递记录对应的 target_id 直接立即发信，
// 绕过 Digest 聚合桶、免打扰与偏好抑制，且绝不波及同事件其他接收人或产生重复审计行。
func (s *NotificationServer) replayEmailDelivery(ctx context.Context, row model.NotifDelivery) replayOutcome {
	dbCtx := tenant.WithTenant(ctx, row.TenantID)
	var rec model.NotifEventRecord
	if err := s.svcCtx.DB.WithContext(dbCtx).
		Where("id = ? AND tenant_id = ? AND is_deleted = 0", row.EventRecordID, row.TenantID).
		First(&rec).Error; err != nil {
		return replayOutcome{
			ok:           false,
			status:       row.DeliveryStatus,
			errorMessage: "event record not found for email replay",
		}
	}
	def, ok := LookupEvent(rec.EventCode)
	if !ok || !def.HasChannel(ChannelEmail) {
		return replayOutcome{
			ok:             false,
			status:         model.NotifDeliverySuppressed,
			suppressReason: SuppressChannelUnavailable,
			errorMessage:   "email channel unavailable for event",
		}
	}
	var storedAud StoredAudience
	if err := json.Unmarshal([]byte(rec.AudienceJSON), &storedAud); err != nil {
		return replayOutcome{ok: false, status: row.DeliveryStatus, errorMessage: "decode audience_json failed"}
	}
	var vars map[string]string
	if err := json.Unmarshal([]byte(rec.VarsJSON), &vars); err != nil {
		return replayOutcome{ok: false, status: row.DeliveryStatus, errorMessage: "decode vars_json failed"}
	}

	target, found, resolveErr := s.resolveSingleReplayTarget(dbCtx, row.TenantID, row.TargetID.Int64(), rec.LocaleHint)
	if resolveErr != nil {
		return replayOutcome{ok: false, status: row.DeliveryStatus, errorMessage: resolveErr.Error()}
	}
	if !found {
		metrics.RecordNotifDelivery(ChannelEmail, metrics.NotifDeliveryStatusSuppressed, 0)
		return replayOutcome{
			ok:             false,
			status:         model.NotifDeliverySuppressed,
			suppressReason: SuppressChannelUnavailable,
			errorCode:      "TARGET_UNAVAILABLE",
			errorMessage:   "target user not found or inactive",
		}
	}

	email := strings.TrimSpace(target.Email)
	if email == "" {
		metrics.RecordNotifDelivery(ChannelEmail, metrics.NotifDeliveryStatusSuppressed, 0)
		return replayOutcome{
			ok:             false,
			status:         model.NotifDeliverySuppressed,
			suppressReason: SuppressChannelUnavailable,
			errorCode:      "EMAIL_MISSING",
			errorMessage:   "用户未绑定有效邮箱",
		}
	}
	sendFn := getMailSender(s)
	if sendFn == nil {
		metrics.RecordNotifDelivery(ChannelEmail, metrics.NotifDeliveryStatusSuppressed, 0)
		return replayOutcome{
			ok:             false,
			status:         model.NotifDeliverySuppressed,
			suppressReason: SuppressChannelUnavailable,
			errorCode:      "MAIL_CLIENT_UNAVAILABLE",
			errorMessage:   "邮件发送客户端未装配",
		}
	}

	loc := strings.TrimSpace(target.PreferredLocale)
	if !IsValidLocale(loc) {
		loc = rec.LocaleHint
	}
	if !IsValidLocale(loc) {
		loc = LocaleZhCN
	}
	titleTpl, bodyTpl, urlTpl, format, _, tplErr := s.LoadEffectiveTemplate(dbCtx, row.TenantID, rec.EventCode, ChannelEmail, loc)
	if tplErr != nil {
		return replayOutcome{
			ok:           false,
			status:       row.DeliveryStatus,
			errorMessage: tplErr.Error(),
		}
	}
	title, body, actionURL := RenderTemplate(titleTpl, bodyTpl, urlTpl, format, vars)
	if storedAud.ActionURL != "" {
		actionURL = storedAud.ActionURL
	}
	mailVars := map[string]string{
		"title":      truncateStr(flattenMailVar(title), 180),
		"summary":    truncateStr(flattenMailVar(body), 500),
		"actionUrl":  truncateStr(flattenMailVar(actionURL), 256),
		"occurredAt": rec.CreateTime.UTC().Format("2006-01-02 15:04:05 UTC"),
	}

	machineCtx, cancel := buildCleanMachineContext(ctx, row.TenantID)
	start := time.Now()
	resp, sendErr := sendFn(machineCtx, &mailv1.SendMailRequest{
		TenantId:  row.TenantID,
		SceneCode: pkgmail.SceneNotificationAlert,
		Locale:    loc,
		To:        email,
		Variables: mailVars,
		Ephemeral: false,
	})
	cancel()
	dur := time.Since(start)
	latencyMs := int32(dur.Milliseconds())
	if resp != nil && resp.GetLatencyMs() > 0 {
		latencyMs = resp.GetLatencyMs()
	}
	if sendErr != nil {
		var bizCode int
		var parsed bool
		if st, ok := status.FromError(sendErr); ok {
			bizCode, _, parsed = xerr.ParseGrpcBizError(st.Message())
		}
		if parsed && (bizCode == xerr.MailUnavailable || bizCode == xerr.MailCredentialRequired) {
			metrics.RecordNotifDelivery(ChannelEmail, metrics.NotifDeliveryStatusSuppressed, time.Duration(latencyMs)*time.Millisecond)
			return replayOutcome{
				ok:             false,
				status:         model.NotifDeliverySuppressed,
				suppressReason: SuppressChannelUnavailable,
				errorCode:      "MAIL_UNAVAILABLE",
				errorMessage:   truncateStr(sanitizeErrorMsg(sendErr.Error(), email), 400),
				latencyMs:      latencyMs,
			}
		}
		metrics.RecordNotifDelivery(ChannelEmail, metrics.NotifDeliveryStatusFailed, time.Duration(latencyMs)*time.Millisecond)
		return replayOutcome{
			ok:           false,
			status:       row.DeliveryStatus,
			errorCode:    "EMAIL_SEND_FAILED",
			errorMessage: truncateStr(sanitizeErrorMsg(sendErr.Error(), email), 400),
			latencyMs:    latencyMs,
		}
	}

	legacyEventType := def.LegacyEventType
	if legacyEventType == "" {
		legacyEventType = rec.EventCode
	}
	bizType := rec.BizType
	if bizType == "" {
		bizType = rec.EventCode
	}
	bizID := rec.BizID
	if bizID == 0 {
		bizID = rec.ID
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	_ = s.svcCtx.DB.WithContext(dbCtx).
		Model(&model.InboxItem{}).
		Where("tenant_id = ? AND recipient_user_id = ? AND event_type = ? AND biz_type = ? AND biz_id = ? AND is_deleted = 0",
			row.TenantID, target.UserID, truncateStr(legacyEventType, 48), truncateStr(bizType, 32), bizID).
		Updates(map[string]any{
			"channel_mask": gorm.Expr("channel_mask | ?", model.InboxChannelMaskEmail),
			"update_time":  now,
		}).Error

	receipt := ""
	if resp != nil {
		receipt = truncateStr(resp.GetProviderMessageId(), 128)
	}
	metrics.RecordNotifDelivery(ChannelEmail, metrics.NotifDeliveryStatusSent, time.Duration(latencyMs)*time.Millisecond)
	return replayOutcome{
		ok:              true,
		status:          model.NotifDeliverySent,
		providerReceipt: receipt,
		latencyMs:       latencyMs,
	}
}

func (s *NotificationServer) replayWebhookDelivery(ctx context.Context, row model.NotifDelivery) replayOutcome {
	dbCtx := tenant.WithTenant(ctx, row.TenantID)
	var rec model.NotifEventRecord
	if err := s.svcCtx.DB.WithContext(dbCtx).
		Where("id = ? AND tenant_id = ? AND is_deleted = 0", row.EventRecordID, row.TenantID).
		First(&rec).Error; err != nil {
		return replayOutcome{
			ok:           false,
			status:       row.DeliveryStatus,
			errorMessage: "event record not found for webhook replay",
		}
	}

	var ch model.NotifWebhookChannel
	if err := s.svcCtx.DB.WithContext(dbCtx).
		Where("id = ? AND tenant_id = ? AND is_deleted = 0", row.TargetID, row.TenantID).
		First(&ch).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return replayOutcome{
				ok:             false,
				status:         model.NotifDeliverySuppressed,
				suppressReason: "CHANNEL_UNAVAILABLE",
				errorCode:      strconv.Itoa(xerr.NotifWebhookNotFound),
				errorMessage:   "webhook channel not found",
			}
		}
		return replayOutcome{
			ok:           false,
			status:       row.DeliveryStatus,
			errorMessage: err.Error(),
		}
	}
	if ch.Status != 1 {
		return replayOutcome{
			ok:             false,
			status:         model.NotifDeliverySuppressed,
			suppressReason: "CHANNEL_UNAVAILABLE",
			errorMessage:   "webhook channel is disabled",
		}
	}

	var storedAud StoredAudience
	_ = json.Unmarshal([]byte(rec.AudienceJSON), &storedAud)
	var vars map[string]string
	_ = json.Unmarshal([]byte(rec.VarsJSON), &vars)
	locale := rec.LocaleHint
	if !IsValidLocale(locale) {
		locale = LocaleZhCN
	}
	titleTpl, bodyTpl, urlTpl, format, _, tplErr := loadEffectiveTemplateWithDB(dbCtx, s.svcCtx.DB, row.TenantID, rec.EventCode, ChannelWebhook, locale)
	if tplErr != nil {
		return replayOutcome{
			ok:           false,
			status:       row.DeliveryStatus,
			errorMessage: tplErr.Error(),
		}
	}
	title, body, actionURL := RenderTemplate(titleTpl, bodyTpl, urlTpl, format, vars)
	if storedAud.ActionURL != "" {
		actionURL = storedAud.ActionURL
	}

	start := time.Now()
	receipt, sendErr := s.SendWebhookDirect(dbCtx, row.TenantID, row.TargetID.Int64(), webhook.Message{
		EventCode: rec.EventCode,
		Title:     title,
		Body:      body,
		ActionURL: actionURL,
		Timestamp: time.Now().UTC(),
		TraceID:   rec.TraceID,
	})
	dur := time.Since(start)
	latencyMs := int32(dur.Milliseconds())
	if sendErr != nil {
		errCode := ""
		var ce *xerr.CodeError
		if errors.As(sendErr, &ce) {
			errCode = strconv.Itoa(ce.GetCode())
		}
		metrics.RecordNotifDelivery(ChannelWebhook, metrics.NotifDeliveryStatusFailed, dur)
		return replayOutcome{
			ok:           false,
			status:       row.DeliveryStatus,
			errorCode:    errCode,
			errorMessage: sendErr.Error(),
			latencyMs:    latencyMs,
		}
	}
	metrics.RecordNotifDelivery(ChannelWebhook, metrics.NotifDeliveryStatusSent, dur)
	return replayOutcome{
		ok:              true,
		status:          model.NotifDeliverySent,
		providerReceipt: truncateStr(receipt.Summary, 128),
		latencyMs:       latencyMs,
	}
}
