package notification

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-blade/api/events"
	notificationv1 "github.com/go-blade/api/proto/notification/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/desk/internal/model"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	// RealtimeDeliveryRiverKind 站内实时通知投递作业在 River 中的唯一 Kind。
	RealtimeDeliveryRiverKind = "desk_notif_realtime_delivery"
)

// RealtimeDeliveryArgs 定义 notif_realtime 队列的 River 作业载荷。
type RealtimeDeliveryArgs struct {
	EventRecordID int64  `json:"event_record_id"`
	TenantID      string `json:"tenant_id"`
}

// Kind 返回实时站内信投递作业的唯一 River Kind。
func (RealtimeDeliveryArgs) Kind() string {
	return RealtimeDeliveryRiverKind
}

var localNotifSyncSeq atomic.Int64

func (s *NotificationServer) allocateSyncSeqs(tx *gorm.DB, count int) ([]int64, error) {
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
		seqs[i] = localNotifSyncSeq.Add(1)
	}
	return seqs, nil
}

// ProcessRealtimeEvent 执行单个通知事件的站内信（blade_desk_inbox）落库、sync_seq 推进、Outbox 广播与脱敏审计写入。
func (s *NotificationServer) ProcessRealtimeEvent(ctx context.Context, eventRecordID int64, tenantID string) error {
	if s == nil || s.svcCtx == nil || s.svcCtx.DB == nil {
		return errors.New("desk database not initialized")
	}
	dbCtx := tenant.WithTenant(ctx, tenantID)

	var rec model.NotifEventRecord
	if err := s.svcCtx.DB.WithContext(dbCtx).
		Where("id = ? AND tenant_id = ? AND is_deleted = 0", eventRecordID, tenantID).
		First(&rec).Error; err != nil {
		return err
	}
	def, ok := LookupEvent(rec.EventCode)
	if !ok {
		return fmt.Errorf("unsupported event code: %s", rec.EventCode)
	}

	var storedAud StoredAudience
	if err := json.Unmarshal([]byte(rec.AudienceJSON), &storedAud); err != nil {
		return fmt.Errorf("decode audience_json: %w", err)
	}
	var vars map[string]string
	if err := json.Unmarshal([]byte(rec.VarsJSON), &vars); err != nil {
		return fmt.Errorf("decode vars_json: %w", err)
	}

	pbAud := &notificationv1.NotificationAudience{
		UserIds:    storedAud.UserIDs,
		RoleIds:    storedAud.RoleIDs,
		Permission: storedAud.Permission,
		DeptIds:    storedAud.DeptIDs,
		TenantAll:  storedAud.TenantAll,
	}

	var targets []ResolvedTarget
	if s.ResolveTargets != nil {
		var err error
		targets, err = s.ResolveTargets(dbCtx, tenantID, pbAud)
		if err != nil {
			return err
		}
	} else {
		seen := make(map[int64]struct{}, len(storedAud.UserIDs))
		for _, uid := range storedAud.UserIDs {
			if uid <= 0 {
				continue
			}
			if _, dup := seen[uid]; dup {
				continue
			}
			seen[uid] = struct{}{}
			targets = append(targets, ResolvedTarget{UserID: uid, PreferredLocale: rec.LocaleHint})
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

	allowedTargets := make([]ResolvedTarget, 0, len(targets))
	suppressedDeliveries := make([]model.NotifDelivery, 0)
	for _, t := range targets {
		allow := true
		reason := ""
		if s.RuleEvaluator != nil {
			allow, reason, _ = s.RuleEvaluator(dbCtx, s.svcCtx.DB, tenantID, t.UserID, rec.EventCode, ChannelInbox, now)
		} else if !def.Mandatory && def.LegacyEventType != "" {
			var disabledCount int64
			_ = s.svcCtx.DB.WithContext(dbCtx).
				Model(&model.NotificationPreference{}).
				Where("tenant_id = ? AND user_id = ? AND event_type = ? AND is_deleted = 0 AND inbox_enabled = ?",
					tenantID, t.UserID, def.LegacyEventType, false).
				Count(&disabledCount).Error
			if disabledCount > 0 {
				allow = false
				reason = "PREFERENCE_OFF"
			}
		}
		if def.Mandatory {
			allow = true
			reason = ""
		}
		if !allow {
			suppressedDeliveries = append(suppressedDeliveries, model.NotifDelivery{
				ID:             snowflake.NextID(),
				EventRecordID:  rec.ID,
				EventCode:      rec.EventCode,
				Channel:        ChannelInbox,
				TargetType:     "USER",
				TargetID:       snowflake.ID(t.UserID),
				TargetMasked:   maskUserTarget(t.UserID),
				DeliveryStatus: model.NotifDeliverySuppressed,
				SuppressReason: reason,
				TraceID:        rec.TraceID,
				LastAttemptAt:  &now,
				TenantID:       tenantID,
				CreateTime:     now,
				UpdateTime:     now,
				Status:         1,
				IsDeleted:      0,
			})
			continue
		}
		allowedTargets = append(allowedTargets, t)
	}

	hasOutbox := s.svcCtx.MQBroker != nil && s.svcCtx.DB.Migrator().HasTable(&mq.OutboxRecord{})
	hasDeliveryTable := s.svcCtx.DB.Migrator().HasTable(&model.NotifDelivery{})
	deliveredRecipients := make([]events.InboxPushedRecipient, 0, len(allowedTargets))
	var pushedEvent events.InboxPushedEvent
	start := time.Now()

	err := s.svcCtx.DB.WithContext(dbCtx).Transaction(func(tx *gorm.DB) error {
		if hasDeliveryTable && len(suppressedDeliveries) > 0 {
			if err := tx.Create(&suppressedDeliveries).Error; err != nil {
				return err
			}
		}

		if len(allowedTargets) > 0 {
			seqs, seqErr := s.allocateSyncSeqs(tx, len(allowedTargets))
			if seqErr != nil {
				return seqErr
			}
			var firstTitle, firstSummary, firstActionURL string
			sentDeliveries := make([]model.NotifDelivery, 0, len(allowedTargets))

			for i, t := range allowedTargets {
				loc := strings.TrimSpace(t.PreferredLocale)
				if !IsValidLocale(loc) {
					loc = rec.LocaleHint
				}
				if !IsValidLocale(loc) {
					loc = LocaleZhCN
				}
				titleTpl, bodyTpl, urlTpl, format, _, tplErr := loadEffectiveTemplateWithDB(dbCtx, tx, tenantID, rec.EventCode, ChannelInbox, loc)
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
				if i == 0 {
					firstTitle, firstSummary, firstActionURL = title, body, actionURL
				}

				bizType := rec.BizType
				if bizType == "" {
					bizType = rec.EventCode
				}
				bizID := rec.BizID
				if bizID == 0 {
					bizID = rec.ID
				}
				item := model.InboxItem{
					ID:              snowflake.NextID(),
					RecipientUserID: snowflake.ID(t.UserID),
					EventType:       truncateStr(legacyEventType, 48),
					BizType:         truncateStr(bizType, 32),
					BizID:           bizID,
					Title:           title,
					Summary:         body,
					ActionURL:       actionURL,
					ActionStatus:    actionStatus,
					IsRead:          false,
					ChannelMask:     model.InboxChannelMaskInbox,
					SyncSeq:         seqs[i],
					EventCode:       rec.EventCode,
					Priority:        rec.Priority,
					GroupKey:        storedAud.GroupKey,
					MetadataJSON:    "{}",
					TenantID:        tenantID,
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
					deliveredRecipients = append(deliveredRecipients, events.InboxPushedRecipient{
						ID:              events.ID(item.ID),
						RecipientUserID: events.ID(item.RecipientUserID),
						SyncSeq:         item.SyncSeq,
					})
					sentDeliveries = append(sentDeliveries, model.NotifDelivery{
						ID:             snowflake.NextID(),
						EventRecordID:  rec.ID,
						EventCode:      rec.EventCode,
						Channel:        ChannelInbox,
						TargetType:     "USER",
						TargetID:       snowflake.ID(t.UserID),
						TargetMasked:   maskUserTarget(t.UserID),
						DeliveryStatus: model.NotifDeliverySent,
						TraceID:        rec.TraceID,
						LastAttemptAt:  &now,
						TenantID:       tenantID,
						CreateTime:     now,
						UpdateTime:     now,
						Status:         1,
						IsDeleted:      0,
					})
				}
			}

			if hasDeliveryTable && len(sentDeliveries) > 0 {
				if err := tx.Create(&sentDeliveries).Error; err != nil {
					return err
				}
			}

			if len(deliveredRecipients) > 0 {
				bizType := rec.BizType
				if bizType == "" {
					bizType = rec.EventCode
				}
				bizID := rec.BizID
				if bizID == 0 {
					bizID = rec.ID
				}
				pushedEvent = events.InboxPushedEvent{
					TenantID:     tenantID,
					EventType:    truncateStr(legacyEventType, 48),
					BizType:      truncateStr(bizType, 32),
					BizID:        events.ID(bizID),
					Title:        firstTitle,
					Summary:      firstSummary,
					ActionURL:    firstActionURL,
					ActionStatus: actionStatus,
					CreateTime:   now.Format(time.RFC3339Nano),
					Recipients:   deliveredRecipients,
				}
				if hasOutbox {
					if err := mq.PublishInTx(dbCtx, tx, events.TopicInboxPushed, pushedEvent, mq.WithKey(tenantID)); err != nil {
						return err
					}
				}
			}
		}

		if err := tx.Model(&model.NotifEventRecord{}).
			Where("id = ? AND tenant_id = ?", rec.ID, tenantID).
			Updates(map[string]any{
				"dispatch_state":           model.NotifDispatchDispatched,
				"resolved_recipient_count": int32(len(targets)),
				"update_time":              now,
			}).Error; err != nil {
			return err
		}
		return reconcileEventDispatchState(dbCtx, tx, tenantID, rec.ID.Int64())
	})
	if err != nil {
		metrics.RecordNotifDelivery(ChannelInbox, metrics.NotifDeliveryStatusFailed, time.Since(start))
		return err
	}
	dur := time.Since(start)
	for range suppressedDeliveries {
		metrics.RecordNotifDelivery(ChannelInbox, metrics.NotifDeliveryStatusSuppressed, 0)
	}
	if len(deliveredRecipients) > 0 {
		for range deliveredRecipients {
			metrics.RecordNotifDelivery(ChannelInbox, metrics.NotifDeliveryStatusSent, dur)
		}
		if hasOutbox {
			s.svcCtx.FlushOutboxOnce(dbCtx)
		} else if s.svcCtx.MQBroker != nil {
			_ = s.svcCtx.MQBroker.Publish(dbCtx, events.TopicInboxPushed, pushedEvent, mq.WithKey(tenantID))
		}
	}
	return nil
}

func maskUserTarget(userID int64) string {
	return fmt.Sprintf("user:%d", userID)
}
