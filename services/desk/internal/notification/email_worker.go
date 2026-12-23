package notification

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
	"unicode"

	mailv1 "github.com/go-blade/api/proto/mail/v1"
	notificationv1 "github.com/go-blade/api/proto/notification/v1"
	pkgmail "github.com/go-blade/pkg/mail"
	"github.com/go-blade/pkg/metrics"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/desk/internal/model"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

const (
	// EmailDeliveryRiverKind 邮件通知异步投递作业在 River 中的唯一 Kind。
	EmailDeliveryRiverKind = "desk_notif_email_delivery"
)

// EmailDeliveryArgs 定义 notif_email 队列的 River 作业载荷。
type EmailDeliveryArgs struct {
	EventRecordID int64  `json:"event_record_id"`
	TenantID      string `json:"tenant_id"`
}

// Kind 返回邮件通知投递作业的唯一 River Kind。
func (EmailDeliveryArgs) Kind() string {
	return EmailDeliveryRiverKind
}

// MailSenderFunc 抽象调用 system.MailService.SendMail 的函数，便于生产装配与单测注入。
type MailSenderFunc func(ctx context.Context, req *mailv1.SendMailRequest) (*mailv1.SendMailResponse, error)

var (
	registeredMailSenders  sync.Map // map[*NotificationServer]MailSenderFunc
	registeredRateLimiters sync.Map // map[*NotificationServer]*RateLimiter
)

// SetRateLimiter 为指定 NotificationServer 绑定通知滑动窗口频控器。
func SetRateLimiter(s *NotificationServer, rl *RateLimiter) {
	if s == nil {
		return
	}
	if rl == nil {
		registeredRateLimiters.Delete(s)
		return
	}
	registeredRateLimiters.Store(s, rl)
}

func getRateLimiter(s *NotificationServer) *RateLimiter {
	if s == nil {
		return nil
	}
	v, ok := registeredRateLimiters.Load(s)
	if !ok {
		return nil
	}
	rl, _ := v.(*RateLimiter)
	return rl
}

// SetMailSender 为指定 NotificationServer 绑定外部邮件发送函数（生产应传入关闭 gRPC 自动重试的 MACHINE 客户端）。
func SetMailSender(s *NotificationServer, fn MailSenderFunc) {
	if s == nil {
		return
	}
	if fn == nil {
		registeredMailSenders.Delete(s)
		return
	}
	registeredMailSenders.Store(s, fn)
}

func getMailSender(s *NotificationServer) MailSenderFunc {
	if s == nil {
		return nil
	}
	v, ok := registeredMailSenders.Load(s)
	if !ok {
		return nil
	}
	fn, _ := v.(MailSenderFunc)
	return fn
}

// NewGRPCMailSender 基于复用连接构造纯 MACHINE 身份的 MailService.SendMail 调用器（禁用自动重试由 River 控退避）。
func NewGRPCMailSender(conn *grpc.ClientConn) MailSenderFunc {
	if conn == nil {
		return nil
	}
	client := mailv1.NewMailServiceClient(conn)
	return func(ctx context.Context, req *mailv1.SendMailRequest) (*mailv1.SendMailResponse, error) {
		return client.SendMail(ctx, req, pkgrpc.WithoutRetry())
	}
}

// buildCleanMachineContext 构造剥离全部用户 Claims/Metadata 的纯净机器上下文（保留超时预算与租户归属）。
func buildCleanMachineContext(parent context.Context, tenantID string) (context.Context, context.CancelFunc) {
	base := context.Background()
	var cancel context.CancelFunc = func() {}
	if parent != nil {
		if deadline, ok := parent.Deadline(); ok {
			base, cancel = context.WithDeadline(base, deadline)
		} else {
			base, cancel = context.WithTimeout(base, pkgmail.DefaultDeliveryTimeout)
		}
	} else {
		base, cancel = context.WithTimeout(base, pkgmail.DefaultDeliveryTimeout)
	}
	return tenant.WithTenant(base, tenantID), cancel
}

func flattenMailVar(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	lastSpace := false
	for _, r := range s {
		if r == '\r' || r == '\n' || unicode.IsControl(r) {
			if !lastSpace {
				b.WriteByte(' ')
				lastSpace = true
			}
			continue
		}
		lastSpace = r == ' '
		b.WriteRune(r)
	}
	return strings.TrimSpace(b.String())
}

// ProcessEmailEvent 使用已绑定的 MailSender 执行单个通知事件的邮件异步投递。
func (s *NotificationServer) ProcessEmailEvent(ctx context.Context, eventRecordID int64, tenantID string) error {
	return s.ProcessEmailEventWithSender(ctx, eventRecordID, tenantID, getMailSender(s))
}

// ProcessEmailEventWithSender 在数据库事务外执行邮件投递，成功后回填 blade_desk_inbox.channel_mask |= 2 并写入脱敏 blade_notif_delivery 流水。
func (s *NotificationServer) ProcessEmailEventWithSender(
	ctx context.Context,
	eventRecordID int64,
	tenantID string,
	sendFn MailSenderFunc,
) error {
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
	if !ok || !def.HasChannel(ChannelEmail) {
		return nil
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

	hasDeliveryTable := s.svcCtx.DB.Migrator().HasTable(&model.NotifDelivery{})
	hasDigestTable := s.svcCtx.DB.Migrator().HasTable(&model.NotifDigestBucket{})
	rateLimiter := getRateLimiter(s)
	evalFn := s.RuleEvaluator
	if evalFn == nil {
		evalFn = EvaluateRule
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

	var firstRetryableErr error
	for _, t := range targets {
		now := time.Now().UTC().Truncate(time.Millisecond)
		// 幂等防重发：同一事件对同一目标若已存在 SENT 投递流水，River 重试时直接跳过避免重复发信。
		if hasDeliveryTable {
			var sentCount int64
			if qErr := s.svcCtx.DB.WithContext(dbCtx).
				Model(&model.NotifDelivery{}).
				Where("tenant_id = ? AND event_record_id = ? AND channel = ? AND target_id = ? AND delivery_status = ? AND is_deleted = 0",
					tenantID, rec.ID, ChannelEmail, t.UserID, model.NotifDeliverySent).
				Count(&sentCount).Error; qErr == nil && sentCount > 0 {
				continue
			}
		}

		email := strings.TrimSpace(t.Email)
		masked := maskUserTarget(t.UserID)
		if email != "" {
			masked = pkgmail.MaskEmail(email)
		}

		allow, suppressReason, digestMode := evalFn(dbCtx, s.svcCtx.DB, tenantID, t.UserID, rec.EventCode, ChannelEmail, now)
		if !allow {
			metrics.RecordNotifDelivery(ChannelEmail, metrics.NotifDeliveryStatusSuppressed, 0)
			s.upsertDeliveryAudit(dbCtx, hasDeliveryTable, model.NotifDelivery{
				ID:             snowflake.NextID(),
				EventRecordID:  rec.ID,
				EventCode:      rec.EventCode,
				Channel:        ChannelEmail,
				TargetType:     "USER",
				TargetID:       snowflake.ID(t.UserID),
				TargetMasked:   masked,
				DeliveryStatus: model.NotifDeliverySuppressed,
				SuppressReason: suppressReason,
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

		// 强触达事件（mandatory）严禁被长窗口 Digest 延迟或被频控抑制，保持即时投递。
		if !def.Mandatory && hasDigestTable && (digestMode == model.NotifEmailDigest5M || digestMode == model.NotifEmailDigest1H) {
			loc := strings.TrimSpace(t.PreferredLocale)
			if !IsValidLocale(loc) {
				loc = rec.LocaleHint
			}
			if !IsValidLocale(loc) {
				loc = LocaleZhCN
			}
			titleTpl, bodyTpl, urlTpl, format, _, tplErr := s.LoadEffectiveTemplate(dbCtx, tenantID, rec.EventCode, ChannelEmail, loc)
			if tplErr != nil {
				return tplErr
			}
			title, body, actionURL := RenderTemplate(titleTpl, bodyTpl, urlTpl, format, vars)
			if storedAud.ActionURL != "" {
				actionURL = storedAud.ActionURL
			}
			if _, dErr := EnqueueDigestItem(dbCtx, s.svcCtx.DB, DigestEnqueueInput{
				TenantID:   tenantID,
				Channel:    ChannelEmail,
				TargetType: "USER",
				TargetID:   t.UserID,
				EventCode:  rec.EventCode,
				DigestMode: digestMode,
				Now:        now,
				Item: DigestItemSnapshot{
					EventRecordID: rec.ID.String(),
					Title:         title,
					Summary:       body,
					ActionURL:     actionURL,
					OccurredAt:    rec.CreateTime.UTC().Format(time.RFC3339),
				},
			}); dErr != nil {
				if firstRetryableErr == nil {
					firstRetryableErr = dErr
				}
			}
			continue
		}

		if !def.Mandatory && rateLimiter != nil && !rateLimiter.Allow(dbCtx, tenantID, ChannelEmail, t.UserID, rec.EventCode) {
			metrics.RecordNotifDelivery(ChannelEmail, metrics.NotifDeliveryStatusSuppressed, 0)
			s.upsertDeliveryAudit(dbCtx, hasDeliveryTable, model.NotifDelivery{
				ID:             snowflake.NextID(),
				EventRecordID:  rec.ID,
				EventCode:      rec.EventCode,
				Channel:        ChannelEmail,
				TargetType:     "USER",
				TargetID:       snowflake.ID(t.UserID),
				TargetMasked:   masked,
				DeliveryStatus: model.NotifDeliverySuppressed,
				SuppressReason: SuppressRateLimited,
				ErrorCode:      "RATE_LIMITED",
				ErrorMessage:   "触发邮件滑动窗口频控",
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

		if email == "" {
			metrics.RecordNotifDelivery(ChannelEmail, metrics.NotifDeliveryStatusSuppressed, 0)
			s.upsertDeliveryAudit(dbCtx, hasDeliveryTable, model.NotifDelivery{
				ID:             snowflake.NextID(),
				EventRecordID:  rec.ID,
				EventCode:      rec.EventCode,
				Channel:        ChannelEmail,
				TargetType:     "USER",
				TargetID:       snowflake.ID(t.UserID),
				TargetMasked:   maskUserTarget(t.UserID),
				DeliveryStatus: model.NotifDeliverySuppressed,
				SuppressReason: SuppressChannelUnavailable,
				ErrorCode:      "EMAIL_MISSING",
				ErrorMessage:   "用户未绑定有效邮箱",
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

		if sendFn == nil {
			metrics.RecordNotifDelivery(ChannelEmail, metrics.NotifDeliveryStatusSuppressed, 0)
			s.upsertDeliveryAudit(dbCtx, hasDeliveryTable, model.NotifDelivery{
				ID:             snowflake.NextID(),
				EventRecordID:  rec.ID,
				EventCode:      rec.EventCode,
				Channel:        ChannelEmail,
				TargetType:     "USER",
				TargetID:       snowflake.ID(t.UserID),
				TargetMasked:   masked,
				DeliveryStatus: model.NotifDeliverySuppressed,
				SuppressReason: SuppressChannelUnavailable,
				ErrorCode:      "MAIL_CLIENT_UNAVAILABLE",
				ErrorMessage:   "邮件发送客户端未装配",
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

		loc := strings.TrimSpace(t.PreferredLocale)
		if !IsValidLocale(loc) {
			loc = rec.LocaleHint
		}
		if !IsValidLocale(loc) {
			loc = LocaleZhCN
		}
		titleTpl, bodyTpl, urlTpl, format, _, tplErr := s.LoadEffectiveTemplate(dbCtx, tenantID, rec.EventCode, ChannelEmail, loc)
		if tplErr != nil {
			return tplErr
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

		// 严格在数据库事务外以干净 MACHINE 上下文发起远程发信 RPC。
		machineCtx, cancel := buildCleanMachineContext(ctx, tenantID)
		start := time.Now()
		resp, sendErr := sendFn(machineCtx, &mailv1.SendMailRequest{
			TenantId:  tenantID,
			SceneCode: pkgmail.SceneNotificationAlert,
			Locale:    loc,
			To:        email,
			Variables: mailVars,
			Ephemeral: false,
		})
		cancel()
		latencyMs := int32(time.Since(start).Milliseconds())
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
				s.upsertDeliveryAudit(dbCtx, hasDeliveryTable, model.NotifDelivery{
					ID:             snowflake.NextID(),
					EventRecordID:  rec.ID,
					EventCode:      rec.EventCode,
					Channel:        ChannelEmail,
					TargetType:     "USER",
					TargetID:       snowflake.ID(t.UserID),
					TargetMasked:   masked,
					DeliveryStatus: model.NotifDeliverySuppressed,
					SuppressReason: SuppressChannelUnavailable,
					ErrorCode:      "MAIL_UNAVAILABLE",
					ErrorMessage:   truncateStr(sanitizeErrorMsg(sendErr.Error(), email), 400),
					LatencyMs:      latencyMs,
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

			attempt, maxAttempts := JobAttemptFromContext(ctx)
			deliveryStatus := model.NotifDeliveryFailed
			metricStatus := metrics.NotifDeliveryStatusFailed
			if maxAttempts > 0 && attempt >= maxAttempts {
				deliveryStatus = model.NotifDeliveryDeadLetter
				metricStatus = metrics.NotifDeliveryStatusDeadLetter
			}
			metrics.RecordNotifDelivery(ChannelEmail, metricStatus, time.Duration(latencyMs)*time.Millisecond)
			s.upsertDeliveryAudit(dbCtx, hasDeliveryTable, model.NotifDelivery{
				ID:             snowflake.NextID(),
				EventRecordID:  rec.ID,
				EventCode:      rec.EventCode,
				Channel:        ChannelEmail,
				TargetType:     "USER",
				TargetID:       snowflake.ID(t.UserID),
				TargetMasked:   masked,
				DeliveryStatus: deliveryStatus,
				ErrorCode:      "EMAIL_SEND_FAILED",
				ErrorMessage:   truncateStr(sanitizeErrorMsg(sendErr.Error(), email), 400),
				LatencyMs:      latencyMs,
				TraceID:        rec.TraceID,
				LastAttemptAt:  &now,
				TenantID:       tenantID,
				CreateTime:     now,
				UpdateTime:     now,
				Status:         1,
				IsDeleted:      0,
			})
			if firstRetryableErr == nil {
				firstRetryableErr = sendErr
			}
			continue
		}

		// 发信成功后置位 blade_desk_inbox.channel_mask |= 2 并记录脱敏投递审计。
		_ = s.svcCtx.DB.WithContext(dbCtx).
			Model(&model.InboxItem{}).
			Where("tenant_id = ? AND recipient_user_id = ? AND event_type = ? AND biz_type = ? AND biz_id = ? AND is_deleted = 0",
				tenantID, t.UserID, truncateStr(legacyEventType, 48), truncateStr(bizType, 32), bizID).
			Updates(map[string]any{
				"channel_mask": gorm.Expr("channel_mask | ?", model.InboxChannelMaskEmail),
				"update_time":  now,
			}).Error

		receipt := ""
		if resp != nil {
			receipt = truncateStr(resp.GetProviderMessageId(), 128)
		}
		metrics.RecordNotifDelivery(ChannelEmail, metrics.NotifDeliveryStatusSent, time.Duration(latencyMs)*time.Millisecond)
		s.upsertDeliveryAudit(dbCtx, hasDeliveryTable, model.NotifDelivery{
			ID:              snowflake.NextID(),
			EventRecordID:   rec.ID,
			EventCode:       rec.EventCode,
			Channel:         ChannelEmail,
			TargetType:      "USER",
			TargetID:        snowflake.ID(t.UserID),
			TargetMasked:    masked,
			DeliveryStatus:  model.NotifDeliverySent,
			ProviderReceipt: receipt,
			LatencyMs:       latencyMs,
			TraceID:         rec.TraceID,
			LastAttemptAt:   &now,
			TenantID:        tenantID,
			CreateTime:      now,
			UpdateTime:      now,
			Status:          1,
			IsDeleted:       0,
		})
	}
	_ = reconcileEventDispatchState(dbCtx, s.svcCtx.DB, tenantID, rec.ID.Int64())
	return firstRetryableErr
}

// upsertDeliveryAudit 按 (tenant_id, event_record_id, channel, target_id) 原地更新单条投递审计行并递增 retry_count，
// 避免 River 重试持续堆叠重复 FAILED 记录。
func (s *NotificationServer) upsertDeliveryAudit(ctx context.Context, hasTable bool, row model.NotifDelivery) {
	if !hasTable || s == nil || s.svcCtx == nil || s.svcCtx.DB == nil {
		return
	}
	db := s.svcCtx.DB.WithContext(ctx)
	var existing model.NotifDelivery
	err := db.Select("id", "retry_count").
		Where("tenant_id = ? AND event_record_id = ? AND channel = ? AND target_id = ? AND is_deleted = 0",
			row.TenantID, row.EventRecordID, row.Channel, row.TargetID).
		Order("id asc").
		First(&existing).Error
	if err == nil && existing.ID > 0 {
		_ = db.Model(&model.NotifDelivery{}).
			Where("id = ? AND tenant_id = ?", existing.ID, row.TenantID).
			Updates(map[string]any{
				"target_masked":    row.TargetMasked,
				"delivery_status":  row.DeliveryStatus,
				"suppress_reason":  row.SuppressReason,
				"error_code":       row.ErrorCode,
				"error_message":    row.ErrorMessage,
				"provider_receipt": row.ProviderReceipt,
				"latency_ms":       row.LatencyMs,
				"retry_count":      existing.RetryCount + 1,
				"last_attempt_at":  row.LastAttemptAt,
				"update_time":      row.UpdateTime,
			}).Error
		return
	}
	_ = db.Create(&row).Error
}

func (s *NotificationServer) writeDeliveryAudit(ctx context.Context, hasTable bool, row model.NotifDelivery) {
	if !hasTable || s == nil || s.svcCtx == nil || s.svcCtx.DB == nil {
		return
	}
	_ = s.svcCtx.DB.WithContext(ctx).Create(&row).Error
}

func sanitizeErrorMsg(msg, rawEmail string) string {
	if rawEmail != "" {
		msg = strings.ReplaceAll(msg, rawEmail, pkgmail.MaskEmail(rawEmail))
	}
	return flattenMailVar(msg)
}
