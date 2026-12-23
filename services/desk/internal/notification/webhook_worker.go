package notification

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/desk/internal/model"
	"github.com/go-blade/services/desk/internal/notification/webhook"
	"gorm.io/gorm"
)

const (
	// WebhookDeliveryRiverKind Webhook 异步投递作业在 River 中的唯一 Kind。
	WebhookDeliveryRiverKind = "desk_notif_webhook_delivery"
	// WebhookTargetType 标记投递审计中的 Webhook 通道目标类型。
	WebhookTargetType = "WEBHOOK_CHANNEL"
)

// WebhookDeliveryArgs 定义 notif_webhook 队列的 River 作业载荷。
type WebhookDeliveryArgs struct {
	EventRecordID int64  `json:"event_record_id"`
	TenantID      string `json:"tenant_id"`
}

// Kind 返回 Webhook 异步投递作业的唯一 River Kind。
func (WebhookDeliveryArgs) Kind() string {
	return WebhookDeliveryRiverKind
}

// ProcessWebhookEvent 在事务外向订阅该事件的租户活跃 Webhook 通道投递通知。
// 严格按 blade_notif_delivery SENT 记录幂等跳过，防止部分失败经 River 重试时重复推送。
func (s *NotificationServer) ProcessWebhookEvent(ctx context.Context, eventRecordID int64, tenantID string) error {
	if s == nil || s.svcCtx == nil || s.svcCtx.DB == nil {
		return errors.New("desk database not initialized")
	}
	dbCtx := tenant.WithTenant(ctx, tenantID)
	if !s.svcCtx.DB.Migrator().HasTable(&model.NotifWebhookChannel{}) {
		return nil
	}

	var rec model.NotifEventRecord
	if err := s.svcCtx.DB.WithContext(dbCtx).
		Where("id = ? AND tenant_id = ? AND is_deleted = 0", eventRecordID, tenantID).
		First(&rec).Error; err != nil {
		return err
	}

	var storedAud StoredAudience
	_ = json.Unmarshal([]byte(rec.AudienceJSON), &storedAud)
	var vars map[string]string
	_ = json.Unmarshal([]byte(rec.VarsJSON), &vars)

	var channels []model.NotifWebhookChannel
	if err := s.svcCtx.DB.WithContext(dbCtx).
		Where("tenant_id = ? AND status = 1 AND is_deleted = 0", tenantID).
		Order("id asc").
		Find(&channels).Error; err != nil {
		return err
	}
	if len(channels) == 0 {
		return nil
	}

	locale := rec.LocaleHint
	if !IsValidLocale(locale) {
		locale = LocaleZhCN
	}
	titleTpl, bodyTpl, urlTpl, format, _, tplErr := loadEffectiveTemplateWithDB(dbCtx, s.svcCtx.DB, tenantID, rec.EventCode, ChannelWebhook, locale)
	if tplErr != nil {
		return tplErr
	}
	title, body, actionURL := RenderTemplate(titleTpl, bodyTpl, urlTpl, format, vars)
	if storedAud.ActionURL != "" {
		actionURL = storedAud.ActionURL
	}

	hasDeliveryTable := s.svcCtx.DB.Migrator().HasTable(&model.NotifDelivery{})
	attempt, maxAttempts := JobAttemptFromContext(ctx)
	isFinalAttempt := maxAttempts > 0 && attempt >= maxAttempts
	var firstErr error
	now := time.Now().UTC().Truncate(time.Millisecond)

	for _, ch := range channels {
		if !webhookChannelSubscribesEvent(ch, rec.EventCode) {
			continue
		}

		// 幂等防重：部分失败经 River 重试时跳过已 SENT 通道。
		if hasDeliveryTable {
			var sentCount int64
			_ = s.svcCtx.DB.WithContext(dbCtx).
				Model(&model.NotifDelivery{}).
				Where("tenant_id = ? AND event_record_id = ? AND channel = ? AND target_type = ? AND target_id = ? AND delivery_status = ? AND is_deleted = 0",
					tenantID, rec.ID, ChannelWebhook, WebhookTargetType, ch.ID, model.NotifDeliverySent).
				Count(&sentCount).Error
			if sentCount > 0 {
				continue
			}
		}

		if s.WebhookRateLimitCheck != nil {
			if allowed := s.WebhookRateLimitCheck(dbCtx, tenantID, ch.ID.Int64(), rec.EventCode); !allowed {
				s.upsertWebhookDeliveryAudit(dbCtx, hasDeliveryTable, model.NotifDelivery{
					ID:             snowflake.NextID(),
					EventRecordID:  rec.ID,
					EventCode:      rec.EventCode,
					Channel:        ChannelWebhook,
					TargetType:     WebhookTargetType,
					TargetID:       ch.ID,
					TargetMasked:   ch.EndpointHostMasked,
					DeliveryStatus: model.NotifDeliverySuppressed,
					SuppressReason: "RATE_LIMITED",
					TraceID:        rec.TraceID,
					LastAttemptAt:  &now,
					TenantID:       tenantID,
					CreateTime:     now,
					UpdateTime:     now,
					Status:         1,
					IsDeleted:      0,
				}, false)
				metrics.RecordNotifDelivery(ChannelWebhook, metrics.NotifDeliveryStatusSuppressed, 0)
				continue
			}
		}

		start := time.Now()
		endpointURL, secret, headers, decErr := s.decryptWebhookChannel(ch)
		if decErr != nil {
			dur := time.Since(start)
			errCode := fmt.Sprintf("%d", xerr.NotifWebhookKeyringUnavailable)
			s.upsertWebhookDeliveryAudit(dbCtx, hasDeliveryTable, model.NotifDelivery{
				ID:             snowflake.NextID(),
				EventRecordID:  rec.ID,
				EventCode:      rec.EventCode,
				Channel:        ChannelWebhook,
				TargetType:     WebhookTargetType,
				TargetID:       ch.ID,
				TargetMasked:   ch.EndpointHostMasked,
				DeliveryStatus: model.NotifDeliverySuppressed,
				SuppressReason: "CHANNEL_UNAVAILABLE",
				ErrorCode:      errCode,
				ErrorMessage:   "webhook credential keyring unavailable",
				LatencyMs:      int32(dur.Milliseconds()),
				TraceID:        rec.TraceID,
				LastAttemptAt:  &now,
				TenantID:       tenantID,
				CreateTime:     now,
				UpdateTime:     now,
				Status:         1,
				IsDeleted:      0,
			}, false)
			metrics.RecordNotifDelivery(ChannelWebhook, metrics.NotifDeliveryStatusSuppressed, dur)
			continue
		}

		receipt, sendErr := webhook.Send(
			dbCtx,
			s.WebhookHTTPClient,
			s.webhookSSRFOpts(),
			ch.Driver,
			string(endpointURL),
			secret,
			headers,
			webhook.Message{
				EventCode: rec.EventCode,
				Title:     title,
				Body:      body,
				ActionURL: actionURL,
				Timestamp: now,
				TraceID:   rec.TraceID,
			},
		)
		webhook.ClearBytes(endpointURL)
		webhook.ClearBytes(secret)
		dur := time.Since(start)

		if sendErr != nil {
			errCode := ""
			errMsg := "webhook delivery failed"
			var ce *xerr.CodeError
			if errors.As(sendErr, &ce) {
				errCode = strconv.Itoa(ce.GetCode())
				errMsg = truncateStr(ce.GetMsg(), 500)
			}
			isPermanent := errCode == strconv.Itoa(xerr.NotifWebhookSSRFBlocked)
			deliveryStatus := model.NotifDeliveryFailed
			metricStatus := metrics.NotifDeliveryStatusFailed
			if isFinalAttempt || isPermanent {
				deliveryStatus = model.NotifDeliveryDeadLetter
				metricStatus = metrics.NotifDeliveryStatusDeadLetter
			}
			s.upsertWebhookDeliveryAudit(dbCtx, hasDeliveryTable, model.NotifDelivery{
				ID:             snowflake.NextID(),
				EventRecordID:  rec.ID,
				EventCode:      rec.EventCode,
				Channel:        ChannelWebhook,
				TargetType:     WebhookTargetType,
				TargetID:       ch.ID,
				TargetMasked:   ch.EndpointHostMasked,
				DeliveryStatus: deliveryStatus,
				ErrorCode:      errCode,
				ErrorMessage:   errMsg,
				LatencyMs:      receipt.LatencyMs,
				TraceID:        rec.TraceID,
				LastAttemptAt:  &now,
				TenantID:       tenantID,
				CreateTime:     now,
				UpdateTime:     now,
				Status:         1,
				IsDeleted:      0,
			}, true)
			metrics.RecordNotifDelivery(ChannelWebhook, metricStatus, dur)
			if firstErr == nil && !isPermanent {
				firstErr = sendErr
			}
			continue
		}

		s.upsertWebhookDeliveryAudit(dbCtx, hasDeliveryTable, model.NotifDelivery{
			ID:              snowflake.NextID(),
			EventRecordID:   rec.ID,
			EventCode:       rec.EventCode,
			Channel:         ChannelWebhook,
			TargetType:      WebhookTargetType,
			TargetID:        ch.ID,
			TargetMasked:    ch.EndpointHostMasked,
			DeliveryStatus:  model.NotifDeliverySent,
			ProviderReceipt: truncateStr(receipt.Summary, 128),
			LatencyMs:       receipt.LatencyMs,
			TraceID:         rec.TraceID,
			LastAttemptAt:   &now,
			TenantID:        tenantID,
			CreateTime:      now,
			UpdateTime:      now,
			Status:          1,
			IsDeleted:       0,
		}, false)
		metrics.RecordNotifDelivery(ChannelWebhook, metrics.NotifDeliveryStatusSent, dur)
	}
	_ = reconcileEventDispatchState(dbCtx, s.svcCtx.DB, tenantID, rec.ID.Int64())
	return firstErr
}

// upsertWebhookDeliveryAudit 按 (tenant_id, event_record_id, channel, target_id) 原地更新单条审计记录，
// 避免 River 重试堆叠多条重复 FAILED 记录。
func (s *NotificationServer) upsertWebhookDeliveryAudit(ctx context.Context, hasTable bool, row model.NotifDelivery, incRetry bool) {
	if !hasTable || s == nil || s.svcCtx == nil || s.svcCtx.DB == nil {
		return
	}
	var existing model.NotifDelivery
	err := s.svcCtx.DB.WithContext(ctx).
		Where("tenant_id = ? AND event_record_id = ? AND channel = ? AND target_id = ? AND is_deleted = 0",
			row.TenantID, row.EventRecordID, row.Channel, row.TargetID).
		Order("id desc").
		First(&existing).Error
	if err == nil {
		nextRetry := existing.RetryCount
		if incRetry {
			nextRetry++
		}
		_ = s.svcCtx.DB.WithContext(ctx).
			Model(&model.NotifDelivery{}).
			Where("id = ? AND tenant_id = ? AND is_deleted = 0", existing.ID, row.TenantID).
			Updates(map[string]any{
				"target_type":      row.TargetType,
				"target_masked":    row.TargetMasked,
				"delivery_status":  row.DeliveryStatus,
				"suppress_reason":  row.SuppressReason,
				"retry_count":      nextRetry,
				"error_code":       row.ErrorCode,
				"error_message":    row.ErrorMessage,
				"provider_receipt": row.ProviderReceipt,
				"latency_ms":       row.LatencyMs,
				"trace_id":         row.TraceID,
				"last_attempt_at":  row.LastAttemptAt,
				"update_time":      row.UpdateTime,
			}).Error
		return
	}
	if errors.Is(err, gorm.ErrRecordNotFound) {
		if incRetry && row.RetryCount == 0 {
			row.RetryCount = 1
		}
		_ = s.svcCtx.DB.WithContext(ctx).Create(&row).Error
	}
}

func webhookChannelSubscribesEvent(ch model.NotifWebhookChannel, eventCode string) bool {
	// 与前端提示对齐：空订阅表示接收全部支持 Webhook 的事件。
	if ch.EventCodesJSON == "" || ch.EventCodesJSON == "[]" || ch.EventCodesJSON == "null" {
		return true
	}
	var codes []string
	if err := json.Unmarshal([]byte(ch.EventCodesJSON), &codes); err != nil {
		return false
	}
	if len(codes) == 0 {
		return true
	}
	return slices.Contains(codes, eventCode)
}

// SendWebhookDirect 供 DigestFlushWorker 或重放器按指定通道 ID 在事务外直发 Webhook。
func (s *NotificationServer) SendWebhookDirect(ctx context.Context, tenantID string, channelID int64, msg webhook.Message) (webhook.DeliveryReceipt, error) {
	if s == nil || s.svcCtx == nil || s.svcCtx.DB == nil {
		return webhook.DeliveryReceipt{}, errors.New("desk database not initialized")
	}
	dbCtx := tenant.WithTenant(ctx, tenantID)
	var ch model.NotifWebhookChannel
	if err := s.svcCtx.DB.WithContext(dbCtx).
		Where("id = ? AND tenant_id = ? AND is_deleted = 0", channelID, tenantID).
		First(&ch).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return webhook.DeliveryReceipt{}, xerr.NewCode(xerr.NotifWebhookNotFound)
		}
		return webhook.DeliveryReceipt{}, err
	}
	endpointURL, secret, headers, err := s.decryptWebhookChannel(ch)
	if err != nil {
		return webhook.DeliveryReceipt{}, err
	}
	defer webhook.ClearBytes(endpointURL)
	defer webhook.ClearBytes(secret)
	return webhook.Send(dbCtx, s.WebhookHTTPClient, s.webhookSSRFOpts(), ch.Driver, string(endpointURL), secret, headers, msg)
}
