package notification

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	mailv1 "github.com/go-blade/api/proto/mail/v1"
	notificationv1 "github.com/go-blade/api/proto/notification/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/job"
	pkgmail "github.com/go-blade/pkg/mail"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/desk/internal/model"
	"github.com/riverqueue/river"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	// DigestFlushRiverKind 摘要聚合桶刷新作业在 River 中的唯一 Kind（挂载 default 队列）。
	DigestFlushRiverKind = "desk_notif_digest_flush"
	// DefaultDigestFlushBatchSize 单轮最多认领刷新的到期摘要桶数量。
	DefaultDigestFlushBatchSize = 20
	// DigestFlushingLeaseTimeout FLUSHING 状态租约超时时长，超过后允许其他副本重新认领防止进程崩溃永久卡死。
	DigestFlushingLeaseTimeout = 5 * time.Minute
)

// DigestFlushArgs 定义周期性 DigestFlushWorker 的 River 作业载荷。
type DigestFlushArgs struct{}

// Kind 返回摘要聚合桶刷新作业的唯一 River Kind。
func (DigestFlushArgs) Kind() string {
	return DigestFlushRiverKind
}

// DigestWebhookSenderFunc 抽象将聚合摘要推送至指定租户 Webhook 通道的回调。
type DigestWebhookSenderFunc func(ctx context.Context, tenantID string, channelID int64, eventCode, title, summary string, itemCount int32) error

// DigestFlusher 负责认领到期摘要桶并在数据库事务之外投递邮件或 Webhook 摘要。
type DigestFlusher struct {
	Server        *NotificationServer
	MailSender    MailSenderFunc
	WebhookSender DigestWebhookSenderFunc
	NowFn         func() time.Time
	BatchSize     int
}

// ClaimDueBuckets 在短事务内认领到期 COLLECTING 桶并原子置为 FLUSHING。
// PostgreSQL 使用 FOR UPDATE SKIP LOCKED 避免多副本竞争；非 PG（SQLite）使用 CAS 回退。
func (f *DigestFlusher) ClaimDueBuckets(ctx context.Context, now time.Time, limit int) ([]model.NotifDigestBucket, error) {
	if f == nil || f.Server == nil || f.Server.svcCtx == nil || f.Server.svcCtx.DB == nil {
		return nil, errors.New("digest flusher database not initialized")
	}
	if limit <= 0 {
		limit = DefaultDigestFlushBatchSize
	}
	db := f.Server.svcCtx.DB
	ts := now.UTC().Truncate(time.Millisecond)
	staleBefore := ts.Add(-DigestFlushingLeaseTimeout)
	crossCtx := tenant.WithCrossTenant(ctx)

	var claimed []model.NotifDigestBucket
	err := db.WithContext(crossCtx).Transaction(func(tx *gorm.DB) error {
		var due []model.NotifDigestBucket
		q := tx.Where("is_deleted = 0 AND ((bucket_state = ? AND window_end_at <= ?) OR (bucket_state = ? AND update_time <= ?))",
			model.DigestStateCollecting, ts,
			model.DigestStateFlushing, staleBefore).
			Order("window_end_at asc, id asc").
			Limit(limit)
		if tx.Dialector != nil && tx.Dialector.Name() == database.DriverPostgres {
			q = q.Clauses(clause.Locking{Strength: "UPDATE", Options: "SKIP LOCKED"})
		}
		if err := q.Find(&due).Error; err != nil {
			return err
		}
		if len(due) == 0 {
			return nil
		}

		for _, b := range due {
			res := tx.Model(&model.NotifDigestBucket{}).
				Where("id = ? AND tenant_id = ? AND ((bucket_state = ? AND window_end_at <= ?) OR (bucket_state = ? AND update_time <= ?))",
					b.ID, b.TenantID, model.DigestStateCollecting, ts, model.DigestStateFlushing, staleBefore).
				Updates(map[string]any{
					"bucket_state": model.DigestStateFlushing,
					"update_time":  ts,
				})
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected > 0 {
				b.BucketState = model.DigestStateFlushing
				b.UpdateTime = ts
				claimed = append(claimed, b)
			}
		}
		return nil
	})
	return claimed, err
}

// FlushDueBuckets 认领到期摘要桶并严格在数据库事务之外渲染模板、投递渠道与回填终态。
func (f *DigestFlusher) FlushDueBuckets(ctx context.Context) (int, error) {
	now := time.Now().UTC()
	if f != nil && f.NowFn != nil {
		now = f.NowFn().UTC()
	}
	limit := DefaultDigestFlushBatchSize
	if f != nil && f.BatchSize > 0 {
		limit = f.BatchSize
	}

	claimed, err := f.ClaimDueBuckets(ctx, now, limit)
	if err != nil {
		return 0, err
	}
	if len(claimed) == 0 {
		return 0, nil
	}

	db := f.Server.svcCtx.DB
	hasDeliveryTable := db.Migrator().HasTable(&model.NotifDelivery{})
	flushed := 0
	var firstErr error

	for _, b := range claimed {
		bCtx := tenant.WithTenant(ctx, b.TenantID)
		var items []DigestItemSnapshot
		_ = json.Unmarshal([]byte(b.ItemsJSON), &items)
		title, summary, windowLabel := buildDigestMessageContent(b, items)

		var sendErr error
		var suppressed bool
		var suppressReason string
		var rawEmail string
		var targetMasked = maskUserTarget(b.TargetID.Int64())
		var providerReceipt string
		var latencyMs int32
		var deliveryEventRecordID snowflake.ID
		if len(items) > 0 && items[0].EventRecordID != "" {
			var parsedID int64
			_, _ = fmt.Sscanf(items[0].EventRecordID, "%d", &parsedID)
			deliveryEventRecordID = snowflake.ID(parsedID)
		}

		switch b.Channel {
		case ChannelEmail:
			email, loc, resolveErr := f.resolveUserEmail(bCtx, b.TenantID, b.TargetID.Int64())
			if resolveErr != nil {
				sendErr = resolveErr
				break
			}
			rawEmail = email
			if email == "" {
				suppressed = true
				suppressReason = SuppressChannelUnavailable
			} else {
				targetMasked = pkgmail.MaskEmail(email)
				sender := f.MailSender
				if sender == nil {
					sender = getMailSender(f.Server)
				}
				if sender == nil {
					suppressed = true
					suppressReason = SuppressChannelUnavailable
				} else {
					machineCtx, cancel := buildCleanMachineContext(ctx, b.TenantID)
					start := time.Now()
					resp, err := sender(machineCtx, &mailv1.SendMailRequest{
						TenantId:  b.TenantID,
						SceneCode: pkgmail.SceneNotificationDigest,
						Locale:    loc,
						To:        email,
						Variables: map[string]string{
							"title":       truncateStr(flattenMailVar(title), 180),
							"summary":     truncateStr(flattenMailVar(summary), 500),
							"itemCount":   fmt.Sprintf("%d", b.ItemCount),
							"windowLabel": windowLabel,
							"actionUrl":   "/desk/notice",
						},
						Ephemeral: false,
					})
					cancel()
					latencyMs = int32(time.Since(start).Milliseconds())
					if resp != nil {
						providerReceipt = truncateStr(resp.GetProviderMessageId(), 128)
						if resp.GetLatencyMs() > 0 {
							latencyMs = resp.GetLatencyMs()
						}
					}
					if err != nil {
						if st, ok := status.FromError(err); ok {
							if code, _, parsed := xerr.ParseGrpcBizError(st.Message()); parsed &&
								(code == xerr.MailUnavailable || code == xerr.MailCredentialRequired) {
								suppressed = true
								suppressReason = SuppressChannelUnavailable
								break
							}
						}
						sendErr = err
					}
				}
			}
		case ChannelWebhook:
			targetMasked = fmt.Sprintf("webhook:%d", b.TargetID.Int64())
			if f.WebhookSender == nil {
				suppressed = true
				suppressReason = SuppressChannelUnavailable
			} else {
				start := time.Now()
				sendErr = f.WebhookSender(bCtx, b.TenantID, b.TargetID.Int64(), b.EventCode, title, summary, b.ItemCount)
				latencyMs = int32(time.Since(start).Milliseconds())
			}
		default:
			suppressed = true
			suppressReason = SuppressChannelUnavailable
		}

		finalState := model.DigestStateSent
		deliveryStatus := model.NotifDeliverySent
		metricStatus := metrics.NotifDeliveryStatusSent
		errCode := ""
		errMsg := ""
		if suppressed {
			deliveryStatus = model.NotifDeliverySuppressed
			metricStatus = metrics.NotifDeliveryStatusSuppressed
		} else if sendErr != nil {
			finalState = model.DigestStateFailed
			deliveryStatus = model.NotifDeliveryFailed
			metricStatus = metrics.NotifDeliveryStatusFailed
			errCode = "DIGEST_SEND_FAILED"
			errMsg = truncateStr(sanitizeErrorMsg(sendErr.Error(), rawEmail), 400)
			if firstErr == nil {
				firstErr = sendErr
			}
		}
		metrics.RecordNotifDelivery(b.Channel, metricStatus, time.Duration(latencyMs)*time.Millisecond)

		doneAt := time.Now().UTC().Truncate(time.Millisecond)
		_ = db.WithContext(bCtx).Model(&model.NotifDigestBucket{}).
			Where("id = ? AND tenant_id = ?", b.ID, b.TenantID).
			Updates(map[string]any{
				"bucket_state": finalState,
				"update_time":  doneAt,
			}).Error

		f.Server.writeDeliveryAudit(bCtx, hasDeliveryTable, model.NotifDelivery{
			ID:              snowflake.NextID(),
			EventRecordID:   deliveryEventRecordID,
			EventCode:       b.EventCode,
			Channel:         b.Channel,
			TargetType:      b.TargetType,
			TargetID:        b.TargetID,
			TargetMasked:    targetMasked,
			DeliveryStatus:  deliveryStatus,
			SuppressReason:  suppressReason,
			ErrorCode:       errCode,
			ErrorMessage:    errMsg,
			ProviderReceipt: providerReceipt,
			LatencyMs:       latencyMs,
			LastAttemptAt:   &doneAt,
			TenantID:        b.TenantID,
			CreateTime:      doneAt,
			UpdateTime:      doneAt,
			Status:          1,
			IsDeleted:       0,
		})
		flushed++
	}
	return flushed, firstErr
}

func (f *DigestFlusher) resolveUserEmail(ctx context.Context, tenantID string, userID int64) (string, string, error) {
	if f.Server == nil || f.Server.ResolveTargets == nil || userID <= 0 {
		return "", LocaleZhCN, nil
	}
	targets, err := f.Server.ResolveTargets(ctx, tenantID, &notificationv1.NotificationAudience{
		UserIds: []int64{userID},
	})
	if err != nil {
		return "", LocaleZhCN, err
	}
	if len(targets) == 0 {
		return "", LocaleZhCN, nil
	}
	loc := strings.TrimSpace(targets[0].PreferredLocale)
	if !IsValidLocale(loc) {
		loc = LocaleZhCN
	}
	return strings.TrimSpace(targets[0].Email), loc, nil
}

func buildDigestMessageContent(b model.NotifDigestBucket, items []DigestItemSnapshot) (title, summary, windowLabel string) {
	evName := b.EventCode
	if def, ok := LookupEvent(b.EventCode); ok && def.NameZh != "" {
		evName = def.NameZh
	}
	windowLabel = "最近 5 分钟"
	if b.DigestMode == model.NotifEmailDigest1H {
		windowLabel = "最近 1 小时"
	}
	title = fmt.Sprintf("%s 摘要（%d 条）", evName, b.ItemCount)

	parts := make([]string, 0, min(len(items), 5)+1)
	for i, it := range items {
		if i >= 5 {
			break
		}
		if it.Title != "" {
			parts = append(parts, it.Title)
		}
	}
	if b.OverflowCount > 0 {
		parts = append(parts, fmt.Sprintf("另有 %d 条超出快照上限未逐一展开", b.OverflowCount))
	} else if len(items) > 5 {
		parts = append(parts, fmt.Sprintf("其余 %d 条请登录站内查看", len(items)-5))
	}
	if len(parts) == 0 {
		summary = fmt.Sprintf("%s内共收到 %d 条通知，请登录系统查看。", windowLabel, b.ItemCount)
	} else {
		summary = strings.Join(parts, "；")
	}
	return title, summary, windowLabel
}

// RegisterDigestFlushWorker 将周期性 DigestFlushWorker 注册到 river_desk default 队列。
func RegisterDigestFlushWorker(rt *job.RiverRuntime, flusher *DigestFlusher, interval time.Duration) error {
	if rt == nil || flusher == nil || flusher.Server == nil {
		return nil
	}
	if interval <= 0 {
		interval = time.Minute
	}
	timeout := interval
	if timeout < 30*time.Second {
		timeout = 30 * time.Second
	}
	if err := job.AddRiverTask[DigestFlushArgs](rt, func(taskCtx context.Context) error {
		_, err := flusher.FlushDueBuckets(taskCtx)
		return err
	}, timeout); err != nil {
		return err
	}
	return rt.AddPeriodicInterval(interval, func() (river.JobArgs, *river.InsertOpts) {
		return DigestFlushArgs{}, &river.InsertOpts{
			Queue:       river.QueueDefault,
			MaxAttempts: 3,
			UniqueOpts: river.UniqueOpts{
				ByPeriod: interval,
				ByQueue:  true,
			},
		}
	}, &job.PeriodicJobOptions{
		ID:         DigestFlushRiverKind,
		RunOnStart: false,
	})
}
