// Package notification 实现统一通知触达中台（事件目录、模板引擎、接入幂等、分车道异步投递与治理契约）。
package notification

import (
	"context"
	"errors"
	"net/http"
	"time"

	notificationv1 "github.com/go-blade/api/proto/notification/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/httputil"
	"github.com/go-blade/pkg/job"
	"github.com/go-blade/services/desk/internal/model"
	"github.com/go-blade/services/desk/internal/notification/webhook"
	"github.com/go-blade/services/desk/internal/svc"
	"github.com/riverqueue/river"
	"google.golang.org/grpc"
	"gorm.io/gorm"
)

type jobAttemptKey struct{}

type jobAttemptInfo struct {
	attempt     int
	maxAttempts int
}

// WithJobAttempt 将当前 River 作业的重试序号与最大重试次数写入上下文。
func WithJobAttempt(ctx context.Context, attempt, maxAttempts int) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, jobAttemptKey{}, jobAttemptInfo{
		attempt:     attempt,
		maxAttempts: maxAttempts,
	})
}

// JobAttemptFromContext 从上下文读取当前 River 作业的重试序号与最大重试次数（缺失返回 0, 0）。
func JobAttemptFromContext(ctx context.Context) (attempt int, maxAttempts int) {
	if ctx == nil {
		return 0, 0
	}
	info, ok := ctx.Value(jobAttemptKey{}).(jobAttemptInfo)
	if !ok {
		return 0, 0
	}
	return info.attempt, info.maxAttempts
}

// reconcileEventDispatchState 根据该事件关联的 blade_notif_delivery 记录汇总推进 dispatch_state。
func reconcileEventDispatchState(ctx context.Context, db *gorm.DB, tenantID string, eventRecordID int64) error {
	if db == nil || eventRecordID <= 0 {
		return nil
	}
	if !db.Migrator().HasTable(&model.NotifDelivery{}) || !db.Migrator().HasTable(&model.NotifEventRecord{}) {
		return nil
	}
	type statusCount struct {
		Status string `gorm:"column:delivery_status"`
		Cnt    int64  `gorm:"column:cnt"`
	}
	var rows []statusCount
	if err := db.WithContext(ctx).
		Model(&model.NotifDelivery{}).
		Select("delivery_status, COUNT(*) AS cnt").
		Where("tenant_id = ? AND event_record_id = ? AND is_deleted = 0", tenantID, eventRecordID).
		Group("delivery_status").
		Scan(&rows).Error; err != nil {
		return err
	}
	if len(rows) == 0 {
		return nil
	}
	var sentOrSuppressed, failedOrDL, pending int64
	for _, r := range rows {
		switch r.Status {
		case model.NotifDeliverySent, model.NotifDeliverySuppressed:
			sentOrSuppressed += r.Cnt
		case model.NotifDeliveryFailed, model.NotifDeliveryDeadLetter:
			failedOrDL += r.Cnt
		case model.NotifDeliveryPending:
			pending += r.Cnt
		}
	}
	if pending > 0 {
		return nil
	}
	var nextState string
	switch {
	case failedOrDL == 0 && sentOrSuppressed > 0:
		nextState = model.NotifDispatchDispatched
	case failedOrDL > 0 && sentOrSuppressed > 0:
		nextState = model.NotifDispatchPartialFailed
	case failedOrDL > 0 && sentOrSuppressed == 0:
		nextState = model.NotifDispatchFailed
	default:
		return nil
	}
	return db.WithContext(ctx).
		Model(&model.NotifEventRecord{}).
		Where("id = ? AND tenant_id = ? AND is_deleted = 0", eventRecordID, tenantID).
		Updates(map[string]any{
			"dispatch_state": nextState,
			"update_time":    time.Now().UTC().Truncate(time.Millisecond),
		}).Error
}

const (
	// RiverQueueRealtime 实时站内信投递队列名（并发 8）。
	RiverQueueRealtime = "notif_realtime"
	// RiverQueueEmail 邮件异步投递队列名（并发 4）。
	RiverQueueEmail = "notif_email"
	// RiverQueueWebhook Webhook / IM 机器人异步投递队列名（并发 4）。
	RiverQueueWebhook = "notif_webhook"
)

// ResolvedTarget 描述受众解析后的单个有效用户投递目标。
type ResolvedTarget struct {
	UserID          int64
	Email           string
	PreferredLocale string
}

// TargetResolverFunc 定义根据受众规格解析活跃用户列表的回调（默认对接 system.ResolveNotificationTargets）。
type TargetResolverFunc func(ctx context.Context, tenantID string, audience *notificationv1.NotificationAudience) ([]ResolvedTarget, error)

// RuleEvaluatorFunc 定义单个用户×事件×通道的投递规则判断回调（由 MSG-BE-06 rules.go 挂载）。
type RuleEvaluatorFunc func(ctx context.Context, db *gorm.DB, tenantID string, userID int64, eventCode, channel string, now time.Time) (allow bool, suppressReason string, digestMode string)

// EnqueueFunc 定义事务内将通知事件投入 River 异步队列的回调（如 job.InsertInGormTx）。
type EnqueueFunc func(ctx context.Context, tx *gorm.DB, eventRecordID int64, tenantID string) error

// WebhookRateLimitFunc 定义 Webhook 投递前滑动窗口频控回调（由 MSG-BE-09 ratelimit.go 挂载）。
type WebhookRateLimitFunc func(ctx context.Context, tenantID string, channelID int64, eventCode string) bool

// NotificationServer 实现 notificationv1.NotificationServiceServer 契约。
// Delivery 查询与重放方法由 delivery_server.go（MSG-BE-10）实现。
type NotificationServer struct {
	notificationv1.UnimplementedNotificationServiceServer
	svcCtx                *svc.ServiceContext
	ResolveTargets        TargetResolverFunc
	RuleEvaluator         RuleEvaluatorFunc
	EnqueueRealtime       EnqueueFunc
	EnqueueEmail          EnqueueFunc
	EnqueueWebhook        EnqueueFunc
	WebhookKeyring        *webhook.Keyring
	WebhookHTTPClient     *http.Client
	WebhookSSRFOption     httputil.RemoteEndpointOptions
	WebhookRateLimitCheck WebhookRateLimitFunc
	syncSeqFn             func(tx *gorm.DB, count int) ([]int64, error)
}

// NewNotificationServer 构造 NotificationServer 实例并默认挂载统一规则引擎 EvaluateRule。
func NewNotificationServer(svcCtx *svc.ServiceContext) *NotificationServer {
	return &NotificationServer{
		svcCtx:        svcCtx,
		RuleEvaluator: EvaluateRule,
	}
}

// NewSystemTargetResolver 构造基于 SystemService.ResolveNotificationTargets 的干净机器上下文受众解析器。
func NewSystemTargetResolver(conn *grpc.ClientConn) TargetResolverFunc {
	if conn == nil {
		return nil
	}
	client := systemv1.NewSystemServiceClient(conn)
	return func(ctx context.Context, tenantID string, audience *notificationv1.NotificationAudience) ([]ResolvedTarget, error) {
		if audience == nil {
			return nil, nil
		}
		machineCtx, cancel := buildCleanMachineContext(ctx, tenantID)
		defer cancel()
		resp, err := client.ResolveNotificationTargets(machineCtx, &systemv1.ResolveNotificationTargetsRequest{
			TenantId:   tenantID,
			UserIds:    audience.UserIds,
			RoleIds:    audience.RoleIds,
			Permission: audience.Permission,
			DeptIds:    audience.DeptIds,
			TenantAll:  audience.TenantAll,
		})
		if err != nil {
			return nil, err
		}
		targets := make([]ResolvedTarget, 0, len(resp.GetTargets()))
		for _, t := range resp.GetTargets() {
			if t == nil || t.UserId <= 0 {
				continue
			}
			targets = append(targets, ResolvedTarget{
				UserID:          t.UserId,
				Email:           t.Email,
				PreferredLocale: t.PreferredLocale,
			})
		}
		return targets, nil
	}
}

type realtimeDeliveryWorker struct {
	river.WorkerDefaults[RealtimeDeliveryArgs]
	srv *NotificationServer
}

func (w *realtimeDeliveryWorker) Work(ctx context.Context, j *river.Job[RealtimeDeliveryArgs]) error {
	if w == nil || w.srv == nil {
		return errors.New("realtime delivery worker not initialized")
	}
	ctx = WithJobAttempt(ctx, j.Attempt, j.MaxAttempts)
	return w.srv.ProcessRealtimeEvent(ctx, j.Args.EventRecordID, j.Args.TenantID)
}

type emailDeliveryWorker struct {
	river.WorkerDefaults[EmailDeliveryArgs]
	srv *NotificationServer
}

func (w *emailDeliveryWorker) Work(ctx context.Context, j *river.Job[EmailDeliveryArgs]) error {
	if w == nil || w.srv == nil {
		return errors.New("email delivery worker not initialized")
	}
	ctx = WithJobAttempt(ctx, j.Attempt, j.MaxAttempts)
	return w.srv.ProcessEmailEvent(ctx, j.Args.EventRecordID, j.Args.TenantID)
}

type webhookDeliveryWorker struct {
	river.WorkerDefaults[WebhookDeliveryArgs]
	srv *NotificationServer
}

func (w *webhookDeliveryWorker) Work(ctx context.Context, j *river.Job[WebhookDeliveryArgs]) error {
	if w == nil || w.srv == nil {
		return errors.New("webhook delivery worker not initialized")
	}
	ctx = WithJobAttempt(ctx, j.Attempt, j.MaxAttempts)
	return w.srv.ProcessWebhookEvent(ctx, j.Args.EventRecordID, j.Args.TenantID)
}

// BindRiverWorkers 在共享 river_desk 运行时注册 notif_realtime、notif_email 与 notif_webhook 队列 Worker 并绑定事务入队回调。
func (s *NotificationServer) BindRiverWorkers(rt *job.RiverRuntime, schema string) error {
	if s == nil || rt == nil {
		return nil
	}
	if err := job.AddRiverWorker[RealtimeDeliveryArgs](rt, &realtimeDeliveryWorker{srv: s}); err != nil {
		return err
	}
	if err := job.AddRiverWorker[EmailDeliveryArgs](rt, &emailDeliveryWorker{srv: s}); err != nil {
		return err
	}
	if err := job.AddRiverWorker[WebhookDeliveryArgs](rt, &webhookDeliveryWorker{srv: s}); err != nil {
		return err
	}
	s.EnqueueRealtime = func(ctx context.Context, tx *gorm.DB, eventRecordID int64, tenantID string) error {
		_, err := job.InsertInGormTx(ctx, tx, schema, RealtimeDeliveryArgs{
			EventRecordID: eventRecordID,
			TenantID:      tenantID,
		}, &river.InsertOpts{
			Queue:       RiverQueueRealtime,
			MaxAttempts: 5,
		})
		return err
	}
	s.EnqueueEmail = func(ctx context.Context, tx *gorm.DB, eventRecordID int64, tenantID string) error {
		_, err := job.InsertInGormTx(ctx, tx, schema, EmailDeliveryArgs{
			EventRecordID: eventRecordID,
			TenantID:      tenantID,
		}, &river.InsertOpts{
			Queue:       RiverQueueEmail,
			MaxAttempts: 3,
		})
		return err
	}
	s.EnqueueWebhook = func(ctx context.Context, tx *gorm.DB, eventRecordID int64, tenantID string) error {
		_, err := job.InsertInGormTx(ctx, tx, schema, WebhookDeliveryArgs{
			EventRecordID: eventRecordID,
			TenantID:      tenantID,
		}, &river.InsertOpts{
			Queue:       RiverQueueWebhook,
			MaxAttempts: 3,
		})
		return err
	}
	return nil
}
