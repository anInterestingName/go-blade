// Package servicefulfillment 管理业务服务的持久任务、重投与结果核对。
package servicefulfillment

import (
	"context"
	"errors"
	"net"
	"strconv"
	"strings"
	"time"

	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/job"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/asset"
	"github.com/go-blade/services/commerce/internal/config"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

var fulfillmentWorkerLogger = logger.Component("commerce.servicefulfillment.worker")

// TaskStatus 返回可向订单页展示的稳定状态。
func TaskStatus(state int32) string {
	switch fv1.FulfillmentStatus(state) {
	case 0:
		return "DISPATCH_PENDING"
	case fulfillment.Processing:
		return "PROCESSING"
	case fulfillment.Delivered:
		return "DELIVERED"
	case fulfillment.NotDelivered:
		return "NOT_DELIVERED"
	default:
		return "UNCERTAIN"
	}
}

// ParseTaskStatus 解析已知的枚举履约状态并映射为持久任务状态值；UNCERTAIN 表示非已知终态/中间态，不对应单一数值。
func ParseTaskStatus(raw string) (int32, bool) {
	switch raw {
	case "DISPATCH_PENDING":
		return 0, true
	case "PROCESSING":
		return int32(fulfillment.Processing), true
	case "DELIVERED":
		return int32(fulfillment.Delivered), true
	case "NOT_DELIVERED":
		return int32(fulfillment.NotDelivered), true
	default:
		return 0, false
	}
}

// IsValidTaskStatus 判断是否为订单对外暴露的合法履约状态字符串。
func IsValidTaskStatus(raw string) bool {
	if raw == "UNCERTAIN" {
		return true
	}
	_, ok := ParseTaskStatus(raw)
	return ok
}

// KnownTaskStates 返回有明确映射的持久任务状态数值切片，与 TaskStatus 保持一致。
func KnownTaskStates() []int32 {
	return []int32{0, int32(fulfillment.Processing), int32(fulfillment.Delivered), int32(fulfillment.NotDelivered)}
}

// Enqueue 在买家扣分事务中保存固定履约标识和成交权益快照。
func Enqueue(ctx context.Context, s *domain.Session, order model.Order, binding model.ServiceBinding, item model.OrderItem, terms *fv1.PurchaseTerms) error {
	now := domain.Now()
	snapshot := binding.DisplayJSON
	if terms != nil {
		var err error
		snapshot, err = withTaskSnapshotField(snapshot, purchaseTermsField, terms)
		if err != nil {
			return err
		}
		snapshot, err = withTaskSnapshotField(snapshot, productIDField, item.ProductID.String())
		if err != nil {
			return err
		}
	}
	task := model.FulfillmentTask{
		ID: snowflake.NextID(), OrderID: order.ID, BuyerID: order.BuyerID, ProviderCode: binding.ProviderCode,
		VersionID: binding.VersionID, Quantity: item.Quantity, DisplayJSON: snapshot,
		TenantID: s.Tenant, NextAttempt: &now, CreateTime: now, UpdateTime: now,
	}
	return s.DB.WithContext(database.WithSensitiveSQL(ctx)).Create(&task).Error
}

const (
	fulfillmentBaseRetryDelay      = 5 * time.Second
	fulfillmentMaxRetryDelay       = 15 * time.Minute
	fulfillmentStaleAlertThreshold = 30 * time.Minute
	fulfillmentLeaseDuration       = 30 * time.Second
	fulfillmentClaimBatch          = 8
	fulfillmentRunBatchCap         = 20
)

func fulfillmentRetryBackoff(elapsed time.Duration) time.Duration {
	switch {
	case elapsed < time.Minute:
		return fulfillmentBaseRetryDelay
	case elapsed < 5*time.Minute:
		return 15 * time.Second
	case elapsed < 15*time.Minute:
		return time.Minute
	case elapsed < 30*time.Minute:
		return 5 * time.Minute
	default:
		return fulfillmentMaxRetryDelay
	}
}

// Worker 在租户内用可过期领取和 CAS 拦截重复并发派发。
type Worker struct {
	// DB 是商城连接池。
	DB *gorm.DB
	// Tenant 是商城经营租户。
	Tenant string
	// Providers 是可信路由，保留已停售商品的交付方。
	Providers Providers
}

func (w Worker) isPostgres() bool {
	return w.DB != nil && w.DB.Dialector != nil && w.DB.Dialector.Name() == database.DriverPostgres
}

func (w Worker) pollDB() *gorm.DB {
	if gl, ok := w.DB.Logger.(*database.GormLogger); ok && gl.LogLevel > gormlogger.Warn {
		return w.DB.Session(&gorm.Session{Logger: gl.LogMode(gormlogger.Warn)})
	}
	return w.DB
}

func (w Worker) taskTable(queryCtx context.Context, db *gorm.DB) *gorm.DB {
	return db.WithContext(queryCtx).Table((model.FulfillmentTask{}).TableName()).Where("tenant_id = ?", w.Tenant)
}

// Run 持续消费到期任务，在商城停机时取消调用并等候可恢复租约。
func (w Worker) Run(ctx context.Context) {
	var lastQuoteCleanup time.Time
	job.RunLoop(ctx, job.LoopConfig{
		Name:       "commerce_service_fulfillment",
		Service:    "commerce",
		Interval:   time.Second,
		RunOnStart: false,
	}, func(loopCtx context.Context) (bool, error) {
		if lastQuoteCleanup.IsZero() || time.Since(lastQuoteCleanup) >= upgradeQuoteCleanupInterval {
			lastQuoteCleanup = time.Now()
			_, _ = w.CleanupExpiredUpgradeQuotes(loopCtx, domain.Now())
		}
		if w.isPostgres() {
			var worked bool
			processed := 0
			for processed < fulfillmentRunBatchCap && loopCtx.Err() == nil {
				limit := min(fulfillmentClaimBatch, fulfillmentRunBatchCap-processed)
				n, err := w.dispatchBatchPG(loopCtx, limit)
				if n > 0 {
					worked = true
					processed += n
				}
				if err != nil || n == 0 {
					return worked, err
				}
			}
			return worked, nil
		}
		var worked bool
		for batch := 0; batch < fulfillmentRunBatchCap && loopCtx.Err() == nil; batch++ {
			found, err := w.DispatchOne(loopCtx)
			if found {
				worked = true
			}
			if err != nil || !found {
				return worked, err
			}
		}
		return worked, nil
	})
}

// DispatchOne 处理一个到期任务。网络调用发生在领取提交之后。
func (w Worker) DispatchOne(ctx context.Context) (bool, error) {
	if w.isPostgres() {
		n, err := w.dispatchBatchPG(ctx, 1)
		return n > 0, err
	}
	return w.dispatchOneCAS(ctx)
}

func (w Worker) dispatchBatchPG(ctx context.Context, limit int) (int, error) {
	if limit <= 0 {
		limit = 1
	}
	ctx = tenant.WithTenant(database.WithSensitiveSQL(ctx), w.Tenant)
	now := domain.Now()
	token := snowflake.NextID()
	next := now.Add(fulfillmentLeaseDuration)
	claimed, err := w.claimTasksPG(ctx, now, next, token, limit)
	if err != nil {
		if !errors.Is(ctx.Err(), context.Canceled) {
			logFulfillmentTaskError(ctx, w.Tenant, nil, "claim_task", fulfillmentErrorCategory(err))
		}
		return 0, err
	}
	if len(claimed) == 0 {
		return 0, nil
	}
	var firstErr error
	for _, task := range claimed {
		if ctx.Err() != nil {
			return len(claimed), ctx.Err()
		}
		if err := w.processClaimedTask(ctx, task, token, next); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return len(claimed), firstErr
}

// claimTasksPG 在 PostgreSQL 下使用 FOR UPDATE SKIP LOCKED 一次原子认领最多 limit 条到期履约任务并写入租约，
// 通过 RETURNING 保留认领前的原始 state（区分首次派发 0、回查 Processing/Uncertain 与待退款 NotDelivered），
// 提交释放行锁后再由调用方发起外部 gRPC 履约调用。
func (w Worker) claimTasksPG(ctx context.Context, now, next time.Time, token snowflake.ID, limit int) ([]model.FulfillmentTask, error) {
	claimCtx := database.WithSkipTracing(ctx)
	var rows []model.FulfillmentTask
	var err error
	if len(w.Providers) == 0 {
		err = w.pollDB().WithContext(claimCtx).Raw(`
WITH candidate AS (
	SELECT id, state AS prev_state
	FROM blade_commerce_fulfillment_task
	WHERE tenant_id = ?
	  AND next_attempt <= GREATEST(?, (CURRENT_TIMESTAMP AT TIME ZONE 'UTC')::timestamp(3))
	  AND state = ?
	ORDER BY next_attempt, id
	FOR UPDATE SKIP LOCKED
	LIMIT ?
)
UPDATE blade_commerce_fulfillment_task AS t
SET lease_token = ?,
    next_attempt = ?,
    update_time = ?,
    state = CASE WHEN t.state = ? THEN t.state ELSE ? END
FROM candidate
WHERE t.id = candidate.id
  AND t.tenant_id = ?
RETURNING t.id, t.order_id, t.buyer_id, t.provider_code, t.version_id, t.quantity,
          t.display_json, candidate.prev_state AS state, t.resource_id, t.failure_code,
          t.next_attempt, t.lease_token, t.tenant_id, t.create_time, t.update_time`,
			w.Tenant, now, int32(fulfillment.NotDelivered), limit,
			token, next, now, int32(fulfillment.NotDelivered), int32(fulfillment.Uncertain),
			w.Tenant,
		).Scan(&rows).Error
	} else {
		err = w.pollDB().WithContext(claimCtx).Raw(`
WITH candidate AS (
	SELECT id, state AS prev_state
	FROM blade_commerce_fulfillment_task
	WHERE tenant_id = ?
	  AND next_attempt <= GREATEST(?, (CURRENT_TIMESTAMP AT TIME ZONE 'UTC')::timestamp(3))
	ORDER BY next_attempt, id
	FOR UPDATE SKIP LOCKED
	LIMIT ?
)
UPDATE blade_commerce_fulfillment_task AS t
SET lease_token = ?,
    next_attempt = ?,
    update_time = ?,
    state = CASE WHEN t.state = ? THEN t.state ELSE ? END
FROM candidate
WHERE t.id = candidate.id
  AND t.tenant_id = ?
RETURNING t.id, t.order_id, t.buyer_id, t.provider_code, t.version_id, t.quantity,
          t.display_json, candidate.prev_state AS state, t.resource_id, t.failure_code,
          t.next_attempt, t.lease_token, t.tenant_id, t.create_time, t.update_time`,
			w.Tenant, now, limit,
			token, next, now, int32(fulfillment.NotDelivered), int32(fulfillment.Uncertain),
			w.Tenant,
		).Scan(&rows).Error
	}
	return rows, err
}

func (w Worker) dispatchOneCAS(ctx context.Context) (bool, error) {
	ctx = tenant.WithTenant(database.WithSensitiveSQL(ctx), w.Tenant)
	now := domain.Now()
	var due []model.FulfillmentTask
	query := w.taskTable(database.WithSkipTracing(ctx), w.pollDB()).Where("next_attempt <= ?", now)
	if len(w.Providers) == 0 {
		query = query.Where("state = ?", int32(fulfillment.NotDelivered))
	}
	err := query.Order("next_attempt,id").Limit(1).Find(&due).Error
	if err != nil {
		if !errors.Is(ctx.Err(), context.Canceled) {
			logFulfillmentTaskError(ctx, w.Tenant, nil, "scan_due_tasks", fulfillmentErrorCategory(err))
		}
		return false, err
	}
	if len(due) == 0 {
		return false, nil
	}
	task := due[0]
	token := snowflake.NextID()
	next := now.Add(fulfillmentLeaseDuration)
	confirmed := task.State == int32(fulfillment.NotDelivered)
	lease := map[string]any{"lease_token": token, "next_attempt": next, "update_time": now}
	if !confirmed {
		lease["state"] = int32(fulfillment.Uncertain)
	}
	claim := w.taskTable(ctx, w.DB).Where("id = ? AND lease_token = ? AND next_attempt <= ?", task.ID, task.LeaseToken, now).
		Updates(lease)
	if claim.Error != nil {
		logFulfillmentTaskError(ctx, w.Tenant, &task, "claim_task", fulfillmentErrorCategory(claim.Error))
		return false, claim.Error
	}
	if claim.RowsAffected == 0 {
		return true, nil
	}
	return true, w.processClaimedTask(ctx, task, token, next)
}

func (w Worker) processClaimedTask(ctx context.Context, task model.FulfillmentTask, token snowflake.ID, next time.Time) error {
	if task.State == int32(fulfillment.NotDelivered) {
		if err := w.refund(ctx, task, token); err != nil {
			logFulfillmentTaskError(ctx, w.Tenant, &task, "refund_task", fulfillmentErrorCategory(err))
			return err
		}
		return nil
	}
	result, dispatchStage, dispatchReason := w.dispatch(ctx, &task)
	now := domain.Now()
	elapsed := time.Duration(0)
	if !task.CreateTime.IsZero() {
		if d := now.Sub(task.CreateTime); d > 0 {
			elapsed = d
		}
	}
	backoff := fulfillmentRetryBackoff(elapsed)
	retry := now.Add(backoff)
	changes := map[string]any{"state": int32(fulfillment.Uncertain), "next_attempt": retry, "update_time": now}
	shouldRefund := result.GetStatus() == fulfillment.NotDelivered
	switch result.GetStatus() {
	case fulfillment.Processing:
		changes["state"] = int32(fulfillment.Processing)
		minRetry := now.Add(fulfillmentBaseRetryDelay)
		changes["next_attempt"] = minRetry
		if period := result.GetReservation(); period != nil && task.ProviderCode == config.VPNProviderCode {
			snapshot, err := withTaskSnapshotField(task.DisplayJSON, reservationField, period)
			if err != nil {
				logFulfillmentTaskError(ctx, w.Tenant, &task, "encode_reservation_snapshot", fulfillmentErrorCategory(err))
				return err
			}
			changes["display_json"] = snapshot
		}
		if scheduled := time.Unix(result.GetNextCheckAt(), 0).UTC(); scheduled.After(minRetry) {
			if limit := now.Add(24 * time.Hour); scheduled.After(limit) {
				scheduled = limit
			}
			changes["next_attempt"] = scheduled
		}
	case fulfillment.Delivered:
		switch strings.ToLower(result.GetCancelState()) {
		case "cancelling":
			changes["state"], changes["next_attempt"] = int32(fulfillment.Processing), now.Add(fulfillmentBaseRetryDelay)
		case "cancelled":
			failureCode := result.GetFailureCode()
			if failureCode == "" {
				failureCode = "buyer_cancelled"
			}
			changes["state"], changes["resource_id"], changes["failure_code"], changes["next_attempt"] = int32(fulfillment.NotDelivered), "", failureCode, next
			shouldRefund = true
		default:
			changes["state"], changes["resource_id"], changes["next_attempt"] = int32(fulfillment.Delivered), result.GetResourceId(), nil
			if expiry := result.GetRenewedExpiresAt(); expiry != 0 && task.ProviderCode == config.VPNProviderCode {
				snapshot, err := withTaskSnapshotField(task.DisplayJSON, renewedExpiryField, expiry)
				if err != nil {
					logFulfillmentTaskError(ctx, w.Tenant, &task, "encode_renewed_expiry_snapshot", fulfillmentErrorCategory(err))
					return err
				}
				changes["display_json"] = snapshot
			}
		}
	case fulfillment.NotDelivered:
		changes["state"], changes["resource_id"], changes["failure_code"], changes["next_attempt"] = int32(fulfillment.NotDelivered), "", result.GetFailureCode(), next
	default:
		if elapsed >= fulfillmentStaleAlertThreshold {
			stage := dispatchStage
			if stage == "" {
				stage = "dispatch_uncertain"
			}
			reason := dispatchReason
			if reason == "" {
				reason = "fulfillment_uncertain"
			}
			fulfillmentWorkerLogger.Warn(ctx, "商城持久履约任务持续未决超过滞留阈值",
				logger.Event("commerce.fulfillment.task_stale"),
				logger.Bool("alert", true),
				logger.String("severity", "warning"),
				logger.String("task_id", task.ID.String()),
				logger.String("order_id", task.OrderID.String()),
				logger.String("provider_code", task.ProviderCode),
				logger.String(logger.FieldTenantID, w.Tenant),
				logger.String("stage", stage),
				logger.String("reason", reason),
				logger.String("ctx_err", contextErrorCategory(ctx)),
				logger.Int64("stale_seconds", int64(elapsed.Seconds())),
				logger.Int64("next_retry_seconds", int64(backoff.Seconds())),
			)
		}
	}
	if ctx.Err() != nil {
		logFulfillmentTaskError(ctx, w.Tenant, &task, "save_task_result", fulfillmentErrorCategory(ctx.Err()))
		return ctx.Err()
	}
	saved := w.taskTable(ctx, w.DB).Where("id = ? AND lease_token = ?", task.ID, token).Updates(changes)
	if saved.Error != nil {
		logFulfillmentTaskError(ctx, w.Tenant, &task, "save_task_result", fulfillmentErrorCategory(saved.Error))
		return saved.Error
	}
	if saved.RowsAffected != 1 || !shouldRefund {
		return nil
	}
	if err := w.refund(ctx, task, token); err != nil {
		logFulfillmentTaskError(ctx, w.Tenant, &task, "refund_task", fulfillmentErrorCategory(err))
		return err
	}
	return nil
}

// refund 把退款入账、解锁升级源单与结束重试放在同一事务。失败时保留已确认的履约结论和可过期租约。
func (w Worker) refund(ctx context.Context, task model.FulfillmentTask, token snowflake.ID) error {
	s := domain.Session{DB: w.DB, Tenant: w.Tenant}
	return s.Transaction(ctx, func(tx *domain.Session) error {
		finish := tx.Table("fulfillment_task").Where("id = ? AND lease_token = ? AND state = ? AND next_attempt IS NOT NULL AND failure_code <> '' AND (resource_id = '' OR failure_code = 'buyer_cancelled')",
			task.ID, token, int32(fulfillment.NotDelivered)).Updates(map[string]any{"resource_id": "", "next_attempt": nil, "update_time": domain.Now()})
		if finish.Error != nil || finish.RowsAffected != 1 {
			return finish.Error
		}
		if err := unlockUpgradeSourceOrder(tx, task.OrderID, task.BuyerID); err != nil {
			return err
		}
		return asset.RefundFulfillment(ctx, tx, task)
	})
}

func unlockUpgradeSourceOrder(tx *domain.Session, orderID, buyerID snowflake.ID) error {
	var ord model.Order
	if err := domain.Lock(tx.Live("order").Where("id = ? AND buyer_id = ?", orderID, buyerID)).
		Select("id, vpn_change_action, credit_source_order_id").Take(&ord).Error; err != nil {
		return err
	}
	if ord.VPNChangeAction != "upgrade" || ord.CreditSourceOrderID == nil || *ord.CreditSourceOrderID <= 0 {
		return nil
	}
	var src model.Order
	if err := domain.Lock(tx.Live("order").Where("id = ? AND buyer_id = ?", *ord.CreditSourceOrderID, buyerID)).
		Select("id, upgrade_credit_locked").Take(&src).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil
		}
		return err
	}
	if !src.UpgradeCreditLocked {
		return nil
	}
	var activeCount int64
	if err := tx.Live("order").
		Where("id <> ? AND buyer_id = ? AND status = 1 AND vpn_change_action = 'upgrade' AND credit_source_order_id = ?", orderID, buyerID, src.ID).
		Where("NOT EXISTS (SELECT 1 FROM blade_commerce_fulfillment_task t WHERE t.tenant_id = blade_commerce_order.tenant_id AND t.order_id = blade_commerce_order.id AND t.state = ?)", int32(fulfillment.NotDelivered)).
		Count(&activeCount).Error; err != nil {
		return err
	}
	if activeCount > 0 {
		return nil
	}
	return tx.Live("order").Where("id = ? AND upgrade_credit_locked = true", src.ID).
		Updates(map[string]any{"upgrade_credit_locked": false, "update_time": domain.Now()}).Error
}

func (w Worker) dispatch(ctx context.Context, task *model.FulfillmentTask) (*fv1.FulfillmentResult, string, string) {
	provider, err := w.Providers.resolve(ctx, task.ProviderCode)
	if err != nil {
		reason := fulfillmentErrorCategory(err)
		logFulfillmentTaskError(ctx, w.Tenant, task, "resolve_provider", reason)
		return nil, "resolve_provider", reason
	}
	callCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	request := &fv1.GetFulfillmentRequest{FulfillmentId: task.ID.String(), BuyerId: task.BuyerID.String()}
	var productID string
	var terms *fv1.PurchaseTerms
	if task.ProviderCode == config.VPNProviderCode {
		if err := readTaskSnapshotField(task.DisplayJSON, purchaseTermsField, &terms); err != nil {
			reason := fulfillmentErrorCategory(err)
			logFulfillmentTaskError(callCtx, w.Tenant, task, "read_purchase_terms", reason)
			return nil, "read_purchase_terms", reason
		}
		if err := readTaskSnapshotField(task.DisplayJSON, productIDField, &productID); err != nil {
			reason := fulfillmentErrorCategory(err)
			logFulfillmentTaskError(callCtx, w.Tenant, task, "read_product_id", reason)
			return nil, "read_product_id", reason
		}
	}
	var result *fv1.FulfillmentResult
	stage := "submit_fulfillment"
	if task.State != 0 {
		stage = "get_fulfillment"
		result, err = provider.Client.GetFulfillment(callCtx, request)
	}
	if task.State == 0 || status.Code(err) == codes.NotFound {
		stage = "submit_fulfillment"
		result, err = provider.Client.SubmitFulfillment(callCtx, &fv1.SubmitFulfillmentRequest{
			FulfillmentId: request.FulfillmentId, OrderId: task.OrderID.String(), BuyerId: request.BuyerId,
			VersionId: task.VersionID, Quantity: task.Quantity, PurchaseTerms: terms, ProductId: productID,
		})
	}
	if err != nil {
		reason := fulfillmentErrorCategory(err)
		logFulfillmentTaskError(callCtx, w.Tenant, task, stage, reason)
		return nil, stage, reason
	}
	if direct := terms.GetDirectRenewal(); direct != nil {
		if result.GetReservation() != nil || result.GetStatus() == fulfillment.Delivered &&
			(result.GetRenewedExpiresAt() != direct.GetExpiresAt() || result.GetResourceId() != direct.GetSubscriptionId()) {
			logFulfillmentTaskError(callCtx, w.Tenant, task, "verify_direct_renewal", "direct_renewal_mismatch")
			return nil, "verify_direct_renewal", "direct_renewal_mismatch"
		}
	}
	return result, "", ""
}

func logFulfillmentTaskError(ctx context.Context, tenantID string, task *model.FulfillmentTask, stage, reason string) {
	attrs := make([]logger.Attr, 0, 8)
	attrs = append(attrs, logger.Event("commerce.fulfillment.task_failed"))
	if task != nil {
		attrs = append(attrs,
			logger.String("task_id", task.ID.String()),
			logger.String("order_id", task.OrderID.String()),
			logger.String("provider_code", task.ProviderCode),
		)
	}
	if tenantID != "" {
		attrs = append(attrs, logger.String(logger.FieldTenantID, tenantID))
	}
	attrs = append(attrs,
		logger.String("stage", stage),
		logger.String("reason", reason),
		logger.String("ctx_err", contextErrorCategory(ctx)),
	)
	fulfillmentWorkerLogger.WithCallerSkip(1).Error(ctx, "商城持久履约任务处理失败", attrs...)
}

func contextErrorCategory(ctx context.Context) string {
	if ctx == nil || ctx.Err() == nil {
		return "none"
	}
	return fulfillmentErrorCategory(ctx.Err())
}

// fulfillmentErrorCategory 将履约后台错误归并为安全分类码，避免泄露表名、SQL 参数或下游敏感报文。
func fulfillmentErrorCategory(err error) string {
	if err == nil {
		return "none"
	}
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "context_deadline_exceeded"
	case errors.Is(err, context.Canceled):
		return "context_canceled"
	case errors.Is(err, gorm.ErrRecordNotFound):
		return "db_not_found"
	}
	var ce *xerr.CodeError
	if errors.As(err, &ce) {
		return "biz_code_" + strconv.Itoa(ce.Code)
	}
	if st, ok := status.FromError(err); ok && st.Code() != codes.OK {
		return "grpc_" + strings.ToLower(st.Code().String())
	}
	switch database.ClassifyError(err) {
	case database.ErrorDuplicateKey:
		return "db_duplicate_key"
	case database.ErrorDeadlock:
		return "db_deadlock"
	case database.ErrorSerialization:
		return "db_serialization"
	case database.ErrorLockUnavailable:
		return "db_lock_unavailable"
	}
	var sqlState interface{ SQLState() string }
	if errors.As(err, &sqlState) {
		if code := sqlState.SQLState(); isSafeFulfillmentSQLState(code) {
			return "db_sqlstate_" + code
		}
		return "db_error"
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		if netErr.Timeout() {
			return "network_timeout"
		}
		return "network_error"
	}
	return "internal_error"
}

func isSafeFulfillmentSQLState(code string) bool {
	if len(code) != 5 {
		return false
	}
	for i := 0; i < len(code); i++ {
		c := code[i]
		if !((c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z')) {
			return false
		}
	}
	return true
}
