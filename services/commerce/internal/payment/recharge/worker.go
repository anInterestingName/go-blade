// Package recharge 补查在途支付并处理持久的积分到账任务。
package recharge

import (
	"context"
	"errors"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/go-blade/api/events"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/job"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/asset"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/go-blade/services/commerce/internal/payment/promo"
	"gorm.io/gorm"
)

var rechargeWorkerLogger = logger.Component("commerce.payment.worker")

const workerInterval = 3 * time.Second
const checkLeaseDuration = 45 * time.Second
const creditRetryDelay = 30 * time.Second
const workBatch = 8
const epayExpiredCheckInterval = 15 * time.Minute
const epayPromoReleaseTimeout = 30 * time.Minute
const epayCheckPeriod = 7 * 24 * time.Hour

func openPayments(s *domain.Session) *gorm.DB {
	return s.Table("payment_order").Where("state IN ('CREATED','UNKNOWN','PENDING')")
}

func isPostgresSession(session *domain.Session) bool {
	return session != nil && session.DB != nil && session.DB.Dialector != nil && session.DB.Dialector.Name() == database.DriverPostgres
}

// Run 并发运行积分入账、在途支付查单与原路退款三条独立高频轮询通道，避免外部渠道超时阻塞积分入账。
// 退款待审核通知的 24 小时低频补偿已统一迁入 RiverRuntime（commerce_refund_notify_compensate）。
func (s Service) Run(ctx context.Context) {
	if s.Configuration.DB == nil || s.Configuration.Tenant == "" || s.Configuration.Keys == nil {
		return
	}
	var wg sync.WaitGroup
	wg.Go(func() { s.runCreditLoop(ctx) })
	wg.Go(func() { s.runPaymentLoop(ctx) })
	wg.Go(func() { s.runRefundLoop(ctx) })
	wg.Wait()
}

func (s Service) runCreditLoop(ctx context.Context) {
	job.RunLoop(ctx, job.LoopConfig{
		Name:       "commerce_recharge_credit",
		Service:    "commerce",
		Interval:   workerInterval,
		RunOnStart: true,
	}, func(loopCtx context.Context) (bool, error) {
		callCtx, session := s.systemSession(loopCtx)
		return s.runCreditBatch(callCtx, session)
	})
}

func (s Service) runPaymentLoop(ctx context.Context) {
	job.RunLoop(ctx, job.LoopConfig{
		Name:       "commerce_recharge_payment",
		Service:    "commerce",
		Interval:   workerInterval,
		RunOnStart: true,
	}, func(loopCtx context.Context) (bool, error) {
		callCtx, session := s.systemSession(loopCtx)
		return s.runPaymentBatch(callCtx, session)
	})
}

func (s Service) runRefundLoop(ctx context.Context) {
	job.RunLoop(ctx, job.LoopConfig{
		Name:       "commerce_recharge_refund",
		Service:    "commerce",
		Interval:   workerInterval,
		RunOnStart: true,
	}, func(loopCtx context.Context) (bool, error) {
		callCtx, session := s.systemSession(loopCtx)
		return s.runRefundBatch(callCtx, session)
	})
}

func (s Service) runBatch(ctx context.Context) {
	ctx, session := s.systemSession(ctx)
	_, _ = s.runCreditBatch(ctx, session)
	if ctx.Err() != nil {
		return
	}
	_, _ = s.runPaymentBatch(ctx, session)
	if ctx.Err() != nil {
		return
	}
	_, _ = s.runRefundBatch(ctx, session)
}

func (s Service) runCreditBatch(ctx context.Context, session *domain.Session) (bool, error) {
	if isPostgresSession(session) {
		return s.runCreditBatchPG(ctx, session)
	}
	return s.runCreditBatchCAS(ctx, session)
}

func (s Service) runCreditBatchPG(ctx context.Context, session *domain.Session) (bool, error) {
	poll := s.pollSession(ctx, session)
	now := domain.Now()
	var probe []snowflake.ID
	if err := poll.DB.Raw(`
SELECT id
FROM blade_commerce_recharge_order
WHERE tenant_id = ?
  AND is_deleted = 0
  AND credit_state = 'PENDING'
  AND next_credit_at <= ?
ORDER BY next_credit_at, id
FOR UPDATE SKIP LOCKED
LIMIT 1`, poll.Tenant, now).Scan(&probe).Error; err != nil {
		if ctx.Err() == nil {
			rechargeWorkerLogger.Error(ctx, "充值到账待办读取失败",
				logger.Event("commerce.recharge.worker.credit_scan_failed"),
				logger.String("reason", errorCategory(err)),
			)
		}
		return false, err
	}
	if len(probe) == 0 {
		return false, nil
	}
	var worked bool
	var firstErr error
	var failedSeen map[snowflake.ID]struct{}
	for range workBatch {
		if ctx.Err() != nil {
			return worked, ctx.Err()
		}
		id, claimed, isDirect, lease, err := claimOrCreditNextPGWithPub(ctx, session, s.EventPublisher)
		if !claimed {
			if err != nil && ctx.Err() == nil {
				if firstErr == nil {
					firstErr = err
				}
				rechargeWorkerLogger.Error(ctx, "充值到账待办读取失败",
					logger.Event("commerce.recharge.worker.credit_scan_failed"),
					logger.String("reason", errorCategory(err)),
				)
			}
			return worked, firstErr
		}
		worked = true
		if isDirect && err == nil {
			if fulfillErr := s.fulfillDirectPurchase(ctx, session, id); fulfillErr != nil && ctx.Err() == nil {
				if firstErr == nil {
					firstErr = fulfillErr
				}
				rechargeWorkerLogger.Error(ctx, "直付实收自动成交待重试",
					logger.Event("commerce.recharge.worker.direct_fulfill_retry"),
					logger.String("recharge_id", id.String()),
					logger.String("reason", errorCategory(fulfillErr)),
				)
				recordDirectCreditRetry(ctx, session, id, lease, fulfillErr)
				if failedSeen == nil {
					failedSeen = make(map[snowflake.ID]struct{}, workBatch)
				}
				if _, seen := failedSeen[id]; seen {
					return worked, firstErr
				}
				failedSeen[id] = struct{}{}
			}
			continue
		}
		if err != nil && ctx.Err() == nil {
			if firstErr == nil {
				firstErr = err
			}
			rechargeWorkerLogger.Error(ctx, "充值到账待重试",
				logger.Event("commerce.recharge.worker.credit_retry"),
				logger.String("recharge_id", id.String()),
				logger.String("reason", errorCategory(err)),
			)
			recordCreditRetry(ctx, session, id, err)
			if failedSeen == nil {
				failedSeen = make(map[snowflake.ID]struct{}, workBatch)
			}
			if _, seen := failedSeen[id]; seen {
				return worked, firstErr
			}
			failedSeen[id] = struct{}{}
		}
	}
	return worked, firstErr
}

// claimOrCreditNextPG 在 PostgreSQL 单事务内通过 FOR UPDATE SKIP LOCKED 认领下一条到期单据：
// 普通 RECHARGE 直接同事务入账；DIRECT_PURCHASE 仅写短租约并立即释放锁，由调用方在事务外执行服务预检后进入 DAG 原子成交事务。
func claimOrCreditNextPG(ctx context.Context, session *domain.Session) (snowflake.ID, bool, bool, time.Time, error) {
	return claimOrCreditNextPGWithPub(ctx, session, nil)
}

func claimOrCreditNextPGWithPub(ctx context.Context, session *domain.Session, pub *PaymentEventPublisher) (snowflake.ID, bool, bool, time.Time, error) {
	var (
		claimedID snowflake.ID
		claimed   bool
		isDirect  bool
		lease     time.Time
		pending   []paymentUpdatedDispatch
	)
	err := session.Transaction(ctx, func(tx *domain.Session) error {
		claimedID = 0
		claimed = false
		isDirect = false
		lease = time.Time{}
		pending = nil
		now := domain.Now()
		var rows []struct {
			ID          snowflake.ID `gorm:"column:id"`
			BuyerID     snowflake.ID `gorm:"column:buyer_id"`
			AccountID   snowflake.ID `gorm:"column:account_id"`
			Points      int64        `gorm:"column:points"`
			CreditState string       `gorm:"column:credit_state"`
			OrderScene  string       `gorm:"column:order_scene"`
		}
		if err := tx.DB.Raw(`
SELECT id, buyer_id, account_id, points, credit_state, order_scene
FROM blade_commerce_recharge_order
WHERE tenant_id = ?
  AND is_deleted = 0
  AND credit_state = 'PENDING'
  AND next_credit_at <= ?
ORDER BY next_credit_at, id
FOR UPDATE SKIP LOCKED
LIMIT 1`, tx.Tenant, now).Scan(&rows).Error; err != nil {
			return err
		}
		if len(rows) == 0 {
			return nil
		}
		row := rows[0]
		claimedID = row.ID
		claimed = true
		if row.OrderScene == model.OrderSceneDirectPurchase {
			isDirect = true
			lease = now.Add(creditRetryDelay)
			return tx.Live("recharge_order").Where("id = ?", row.ID).Updates(tx.Updates(map[string]any{
				"next_credit_at": lease,
			})).Error
		}
		entry, err := asset.CreditRecharge(ctx, tx, row.ID, row.AccountID, row.BuyerID, row.Points)
		if err != nil {
			return err
		}
		if err := tx.Live("recharge_order").Where("id = ?", row.ID).Updates(tx.Updates(map[string]any{
			"credit_state": "CREDITED", "credit_entry_id": entry.ID, "next_credit_at": nil, "credit_failure_code": "",
		})).Error; err != nil {
			return err
		}
		if dispatch, ok := publishPaymentUpdatedInTx(ctx, pub, tx, events.PaymentUpdatedEvent{
			TenantID:    tx.Tenant,
			BuyerID:     events.ID(row.BuyerID),
			BizType:     PaymentEventBizTypeRecharge,
			BizID:       events.ID(row.ID),
			State:       "PAID",
			CreditState: "CREDITED",
			UpdatedAt:   now.UTC().Format(time.RFC3339Nano),
		}); ok {
			pending = append(pending, dispatch)
		}
		return nil
	})
	if err == nil && len(pending) > 0 {
		pub.flushAfterCommit(ctx, pending...)
	}
	return claimedID, claimed, isDirect, lease, err
}

func (s Service) runCreditBatchCAS(ctx context.Context, session *domain.Session) (bool, error) {
	poll := s.pollSession(ctx, session)
	now := domain.Now()
	var credits []snowflake.ID
	if err := poll.Live("recharge_order").Where("credit_state = 'PENDING' AND next_credit_at <= ?", now).
		Order("next_credit_at, id").Limit(workBatch).Pluck("id", &credits).Error; err != nil {
		if ctx.Err() == nil {
			rechargeWorkerLogger.Error(ctx, "充值到账待办读取失败",
				logger.Event("commerce.recharge.worker.credit_scan_failed"),
				logger.String("reason", errorCategory(err)),
			)
		}
		return false, err
	}
	if len(credits) == 0 {
		return false, nil
	}
	var firstErr error
	for _, id := range credits {
		if ctx.Err() != nil {
			return true, ctx.Err()
		}
		var execErr error
		if isPostgresSession(session) || s.DirectFulfiller != nil {
			var scene struct {
				OrderScene string `gorm:"column:order_scene"`
			}
			if qErr := session.Live("recharge_order").Select("order_scene").Where("id = ?", id).Take(&scene).Error; qErr != nil {
				execErr = qErr
			} else if scene.OrderScene == model.OrderSceneDirectPurchase {
				execErr = s.fulfillDirectPurchase(ctx, session, id)
			} else {
				execErr = postCreditWithPub(ctx, session, id, s.EventPublisher)
			}
		} else {
			execErr = postCreditWithPub(ctx, session, id, s.EventPublisher)
		}
		if execErr != nil && ctx.Err() == nil {
			if firstErr == nil {
				firstErr = execErr
			}
			rechargeWorkerLogger.Error(ctx, "充值到账待重试",
				logger.Event("commerce.recharge.worker.credit_retry"),
				logger.String("recharge_id", id.String()),
				logger.String("reason", errorCategory(execErr)),
			)
			recordCreditRetry(ctx, session, id, execErr)
		}
	}
	return true, firstErr
}

func (s Service) runPaymentBatch(ctx context.Context, session *domain.Session) (bool, error) {
	if isPostgresSession(session) {
		return s.runPaymentBatchPG(ctx, session)
	}
	return s.runPaymentBatchCAS(ctx, session)
}

func (s Service) runPaymentBatchPG(ctx context.Context, session *domain.Session) (bool, error) {
	poll := s.pollSession(ctx, session)
	now := domain.Now()
	lease := now.Add(checkLeaseDuration)
	payments, err := claimDuePaymentsPG(poll, now, lease)
	if err != nil {
		if ctx.Err() == nil {
			rechargeWorkerLogger.Error(ctx, "充值待查支付读取失败",
				logger.Event("commerce.recharge.worker.payment_scan_failed"),
				logger.String("reason", errorCategory(err)),
			)
		}
		return false, err
	}
	if len(payments) == 0 {
		return false, nil
	}
	var firstErr error
	for _, id := range payments {
		if ctx.Err() != nil {
			return true, ctx.Err()
		}
		if err := s.checkClaimedPayment(ctx, session, id, now, lease); err != nil && ctx.Err() == nil {
			if firstErr == nil {
				firstErr = err
			}
			rechargeWorkerLogger.Error(ctx, "充值支付查单待重试",
				logger.Event("commerce.recharge.worker.payment_check_retry"),
				logger.String("payment_id", id.String()),
				logger.String("reason", errorCategory(err)),
			)
		}
	}
	return true, firstErr
}

// claimDuePaymentsPG 在 PostgreSQL 下一次性原子认领最多 workBatch 条到期未决支付单并写入 45s 租约，
// 提交释放行锁后再由调用方逐条发起外部渠道查单。
func claimDuePaymentsPG(poll *domain.Session, now, lease time.Time) ([]snowflake.ID, error) {
	var ids []snowflake.ID
	err := poll.DB.Raw(`
WITH candidate AS (
	SELECT id
	FROM blade_commerce_payment_order
	WHERE tenant_id = ?
	  AND state IN ('CREATED','UNKNOWN','PENDING')
	  AND next_check_at <= ?
	ORDER BY next_check_at, id
	FOR UPDATE SKIP LOCKED
	LIMIT ?
)
UPDATE blade_commerce_payment_order AS p
SET next_check_at = ?
FROM candidate
WHERE p.id = candidate.id
  AND p.tenant_id = ?
  AND p.state IN ('CREATED','UNKNOWN','PENDING')
RETURNING p.id`,
		poll.Tenant, now, workBatch, lease, poll.Tenant,
	).Scan(&ids).Error
	return ids, err
}

func (s Service) runPaymentBatchCAS(ctx context.Context, session *domain.Session) (bool, error) {
	poll := s.pollSession(ctx, session)
	now := domain.Now()
	var payments []snowflake.ID
	if err := openPayments(poll).Where("next_check_at <= ?", now).
		Order("next_check_at, id").Limit(workBatch).Pluck("id", &payments).Error; err != nil {
		if ctx.Err() == nil {
			rechargeWorkerLogger.Error(ctx, "充值待查支付读取失败",
				logger.Event("commerce.recharge.worker.payment_scan_failed"),
				logger.String("reason", errorCategory(err)),
			)
		}
		return false, err
	}
	if len(payments) == 0 {
		return false, nil
	}
	var firstErr error
	for _, id := range payments {
		if ctx.Err() != nil {
			return true, ctx.Err()
		}
		if err := s.checkPayment(ctx, session, id); err != nil && ctx.Err() == nil {
			if firstErr == nil {
				firstErr = err
			}
			rechargeWorkerLogger.Error(ctx, "充值支付查单待重试",
				logger.Event("commerce.recharge.worker.payment_check_retry"),
				logger.String("payment_id", id.String()),
				logger.String("reason", errorCategory(err)),
			)
		}
	}
	return true, firstErr
}

func postCredit(ctx context.Context, session *domain.Session, id snowflake.ID) error {
	return postCreditWithPub(ctx, session, id, nil)
}

func postCreditWithPub(ctx context.Context, session *domain.Session, id snowflake.ID, pub *PaymentEventPublisher) error {
	var pending []paymentUpdatedDispatch
	err := session.Transaction(ctx, func(tx *domain.Session) error {
		pending = nil
		now := domain.Now()
		var row orderRow
		if err := domain.Lock(tx.Live("recharge_order").Where("id = ?", id)).
			Select("id", "buyer_id", "account_id", "points", "credit_state", "next_credit_at").Take(&row).Error; err != nil {
			return err
		}
		if row.CreditState != "PENDING" || row.NextCreditAt == nil || row.NextCreditAt.After(now) {
			return nil
		}
		entry, err := asset.CreditRecharge(ctx, tx, row.ID, row.AccountID, row.BuyerID, row.Points)
		if err != nil {
			return err
		}
		if err := tx.Live("recharge_order").Where("id = ?", id).Updates(tx.Updates(map[string]any{
			"credit_state": "CREDITED", "credit_entry_id": entry.ID, "next_credit_at": nil, "credit_failure_code": "",
		})).Error; err != nil {
			return err
		}
		if dispatch, ok := publishPaymentUpdatedInTx(ctx, pub, tx, events.PaymentUpdatedEvent{
			TenantID:    tx.Tenant,
			BuyerID:     events.ID(row.BuyerID),
			BizType:     PaymentEventBizTypeRecharge,
			BizID:       events.ID(row.ID),
			State:       "PAID",
			CreditState: "CREDITED",
			UpdatedAt:   now.UTC().Format(time.RFC3339Nano),
		}); ok {
			pending = append(pending, dispatch)
		}
		return nil
	})
	if err == nil && len(pending) > 0 {
		pub.flushAfterCommit(ctx, pending...)
	}
	return err
}

func creditRetryBackoff(elapsed time.Duration) time.Duration {
	switch {
	case elapsed < 5*time.Minute:
		return creditRetryDelay
	case elapsed < 30*time.Minute:
		return 2 * time.Minute
	case elapsed < 2*time.Hour:
		return 10 * time.Minute
	default:
		return 30 * time.Minute
	}
}

func creditRetryCodeAndDelay(session *domain.Session, id snowflake.ID, now time.Time, cause error) (string, time.Duration) {
	code := "RETRY"
	var ce *xerr.CodeError
	if errors.As(cause, &ce) {
		switch ce.Code {
		case xerr.CommerceAccountFrozen:
			code = "ACCOUNT_FROZEN"
		case xerr.CommerceArithmeticInvalid:
			code = "POINTS_OVERFLOW"
		}
	}
	delay := creditRetryDelay
	var anchor struct {
		PaidAt            *time.Time
		CreatedAt         time.Time
		CreditFailureCode string
	}
	if qErr := session.DB.Table("blade_commerce_recharge_order AS r").
		Joins("LEFT JOIN blade_commerce_payment_order AS p ON p.tenant_id = r.tenant_id AND p.recharge_id = r.id").
		Where("r.tenant_id = ? AND r.is_deleted = 0 AND r.id = ?", session.Tenant, id).
		Select("p.paid_at, r.create_time AS created_at, r.credit_failure_code").Take(&anchor).Error; qErr == nil {
		// 首次遇到冻结、溢出或瞬时失败时保留短期 30s 重试窗口，便于解冻后迅速入账；后续按耗时渐进退避。
		if anchor.CreditFailureCode != "" {
			since := anchor.CreatedAt
			if anchor.PaidAt != nil && !anchor.PaidAt.IsZero() {
				since = *anchor.PaidAt
			}
			if !since.IsZero() {
				delay = creditRetryBackoff(now.Sub(since))
			}
		}
	}
	return code, delay
}

func recordCreditRetry(ctx context.Context, session *domain.Session, id snowflake.ID, cause error) {
	now := domain.Now()
	code, delay := creditRetryCodeAndDelay(session, id, now, cause)
	err := session.Live("recharge_order").Where("id = ? AND credit_state = 'PENDING' AND next_credit_at <= ?", id, now).
		Updates(session.Updates(map[string]any{"next_credit_at": now.Add(delay), "credit_failure_code": code})).Error
	if err != nil {
		rechargeWorkerLogger.Error(ctx, "充值到账补偿状态写入失败",
			logger.Event("commerce.recharge.worker.credit_retry_state_failed"),
			logger.String("recharge_id", id.String()),
			logger.String("reason", errorCategory(err)),
		)
	}
}

func recordDirectCreditRetry(ctx context.Context, session *domain.Session, id snowflake.ID, lease time.Time, cause error) {
	now := domain.Now()
	code, delay := creditRetryCodeAndDelay(session, id, now, cause)
	err := session.Live("recharge_order").Where("id = ? AND credit_state = 'PENDING' AND next_credit_at = ?", id, lease).
		Updates(session.Updates(map[string]any{"next_credit_at": now.Add(delay), "credit_failure_code": code})).Error
	if err != nil {
		rechargeWorkerLogger.Error(ctx, "直付自动成交补偿状态写入失败",
			logger.Event("commerce.recharge.worker.direct_retry_state_failed"),
			logger.String("recharge_id", id.String()),
			logger.String("reason", errorCategory(err)),
		)
	}
}

func epayExpiredUpdates(now, expiresAt time.Time) map[string]any {
	if now.Sub(expiresAt) < epayCheckPeriod {
		checkAt := now.Add(epayExpiredCheckInterval)
		return map[string]any{"next_check_at": &checkAt}
	}
	return map[string]any{"next_check_at": nil, "checkout_kind": nil, "checkout_value": nil}
}

func errorCategory(err error) string {
	if err == nil {
		return "none"
	}
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "context_deadline_exceeded"
	case errors.Is(err, context.Canceled):
		return "context_canceled"
	case errors.Is(err, channel.ErrCredentials):
		return "channel_credentials"
	case errors.Is(err, channel.ErrUnsupported):
		return "channel_unsupported"
	case errors.Is(err, channel.ErrRequest):
		return "channel_request"
	case errors.Is(err, channel.ErrUnknown):
		return "channel_unknown"
	case errors.Is(err, channel.ErrSignature):
		return "channel_signature"
	case errors.Is(err, channel.ErrMismatch):
		return "channel_mismatch"
	case errors.Is(err, gorm.ErrRecordNotFound):
		return "db_not_found"
	}
	var ce *xerr.CodeError
	if errors.As(err, &ce) {
		return "biz_code_" + strconv.Itoa(ce.Code)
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
		if code := sqlState.SQLState(); isSafeSQLState(code) {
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

func isSafeSQLState(code string) bool {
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

func (s Service) checkPayment(ctx context.Context, session *domain.Session, id snowflake.ID) error {
	now := domain.Now()
	lease := now.Add(checkLeaseDuration)
	claimed := openPayments(session).Where("id = ? AND next_check_at <= ?", id, now).
		UpdateColumn("next_check_at", lease)
	if claimed.Error != nil || claimed.RowsAffected != 1 {
		return claimed.Error
	}
	return s.checkClaimedPayment(ctx, session, id, now, lease)
}

func (s Service) checkClaimedPayment(ctx context.Context, session *domain.Session, id snowflake.ID, now, lease time.Time) error {
	var row orderRow
	if err := orderQuery(session).Where("p.id = ? AND p.next_check_at = ?", id, lease).Take(&row).Error; err != nil {
		// 这期间的通知可能已提交收款并移除查单计划。
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil
		}
		return err
	}
	if channel.IsEpay(row.Channel) && !row.ExpiresAt.After(now) {
		// 易支付 V1 无关单接口，V2 部分网关可能不支持关单并降级为 PENDING。
		// 到期后若仍处于未决态（openPayments），按低频计划继续查单，超出核对窗口清理过期支付载荷并停止主动查单，仍接收有效通知。
		updates := epayExpiredUpdates(now, row.ExpiresAt)
		defer func() {
			updates["update_time"] = domain.Now()
			if err := openPayments(session).Where("id = ? AND next_check_at = ?", id, lease).
				Updates(updates).Error; err != nil && ctx.Err() == nil {
				rechargeWorkerLogger.Error(ctx, "易支付补查计划写入失败",
					logger.Event("commerce.recharge.worker.epay_poll_plan_failed"),
					logger.String("payment_id", id.String()),
					logger.String("reason", errorCategory(err)),
				)
			}
		}()
	}
	route, err := s.Configuration.ReadMerchantCredential(ctx, session, row.MerchantID, 0)
	if err != nil {
		return err
	}
	adapter, err := s.adapter(route)
	if err != nil {
		return err
	}
	fact, err := adapter.QueryPayment(ctx, row.MerchantOrderNo)
	if err != nil {
		return err
	}
	if fact.OrderNo != row.MerchantOrderNo {
		return channel.ErrMismatch
	}
	if fact.State == channel.PaymentPaid {
		return s.confirmPaidAndTrigger(ctx, session, row, route, fact)
	}
	expired := !row.ExpiresAt.After(domain.Now())
	state := fact.State
	if expired && state == channel.PaymentPending {
		state, err = adapter.ClosePayment(ctx, row.MerchantOrderNo)
		if err != nil {
			if channel.IsEpay(row.Channel) && row.PromoUsageID != nil && domain.Now().Sub(row.CreatedAt) >= epayPromoReleaseTimeout {
				_ = releasePromoOnTimeout(ctx, session, row.ID, row.PaymentID, *row.PromoUsageID, promo.ReleaseReasonEpayTimeout)
			}
			return err
		}
	}
	switch {
	case state == channel.PaymentClosed || (expired && state == channel.PaymentNotFound):
		return closePaymentAndReleasePromoWithPub(ctx, session, row.ID, id, lease, s.EventPublisher)
	case state == channel.PaymentPending:
		// 易支付 V1 无关单接口或 V2 关单降级仍为 PENDING：创建超过 30 分钟仍未实收时，在局部事务内按固定锁序释放优惠码预占，支付单仍按既定计划低频补查。
		if channel.IsEpay(row.Channel) && row.PromoUsageID != nil && domain.Now().Sub(row.CreatedAt) >= epayPromoReleaseTimeout {
			if err := releasePromoOnTimeout(ctx, session, row.ID, row.PaymentID, *row.PromoUsageID, promo.ReleaseReasonEpayTimeout); err != nil {
				return err
			}
		}
		return openPayments(session).Where("id = ? AND next_check_at = ?", id, lease).
			Updates(map[string]any{"state": "PENDING", "update_time": domain.Now()}).Error
	default:
		return nil
	}
}

func closePaymentAndReleasePromo(ctx context.Context, session *domain.Session, rechargeID, paymentID snowflake.ID, lease time.Time) error {
	return closePaymentAndReleasePromoWithPub(ctx, session, rechargeID, paymentID, lease, nil)
}

func closePaymentAndReleasePromoWithPub(ctx context.Context, session *domain.Session, rechargeID, paymentID snowflake.ID, lease time.Time, pub *PaymentEventPublisher) error {
	var pending []paymentUpdatedDispatch
	err := session.Transaction(ctx, func(tx *domain.Session) error {
		pending = nil
		// 严格遵循全局锁序：recharge_order -> direct_purchase -> payment_order。
		var order struct {
			ID           snowflake.ID
			BuyerID      snowflake.ID
			CreditState  string
			PromoUsageID *snowflake.ID
		}
		if err := domain.Lock(tx.Live("recharge_order").Where("id = ?", rechargeID)).
			Select("id, buyer_id, credit_state, promo_usage_id").Take(&order).Error; err != nil {
			return err
		}
		var dp struct {
			ID          snowflake.ID `gorm:"column:id"`
			IntentState string       `gorm:"column:intent_state"`
		}
		hasDirectPurchase := false
		if isPostgresSession(tx) || tx.DB.Migrator().HasTable(&model.DirectPurchase{}) {
			dpErr := domain.Lock(tx.Live("direct_purchase").Where("recharge_id = ?", order.ID)).
				Select("id, intent_state").Take(&dp).Error
			if dpErr == nil {
				hasDirectPurchase = true
			} else if !errors.Is(dpErr, gorm.ErrRecordNotFound) {
				return dpErr
			}
		}
		var payment struct {
			ID          snowflake.ID
			State       string
			NextCheckAt *time.Time
		}
		if err := domain.Lock(tx.Table("payment_order").Where("id = ? AND recharge_id = ?", paymentID, rechargeID)).
			Select("id, state, next_check_at").Take(&payment).Error; err != nil {
			return err
		}
		if payment.State == "PAID" || payment.State == "CLOSED" || payment.NextCheckAt == nil || !payment.NextCheckAt.UTC().Equal(lease.UTC()) {
			return nil
		}
		now := domain.Now()
		if err := tx.Table("payment_order").Where("id = ?", payment.ID).Updates(map[string]any{
			"state":          "CLOSED",
			"next_check_at":  nil,
			"checkout_kind":  nil,
			"checkout_value": nil,
			"update_time":    now,
		}).Error; err != nil {
			return err
		}
		creditCancelled := false
		if order.CreditState == "UNPAID" {
			if err := tx.Live("recharge_order").Where("id = ?", order.ID).Updates(tx.Updates(map[string]any{
				"credit_state": "CANCELLED",
			})).Error; err != nil {
				return err
			}
			creditCancelled = true
		}
		dpClosed := false
		if hasDirectPurchase && dp.IntentState == model.DirectPurchaseStateUnpaid {
			if err := tx.Live("direct_purchase").Where("id = ?", dp.ID).Updates(tx.Updates(map[string]any{
				"intent_state": model.DirectPurchaseStateClosed,
			})).Error; err != nil {
				return err
			}
			dpClosed = true
		}
		if order.PromoUsageID != nil {
			if _, err := promo.ReleaseUsage(tx, *order.PromoUsageID, promo.ReleaseReasonPaymentClosed, now); err != nil {
				return err
			}
		}
		if hasDirectPurchase && dpClosed {
			if dispatch, ok := publishPaymentUpdatedInTx(ctx, pub, tx, events.PaymentUpdatedEvent{
				TenantID:  tx.Tenant,
				BuyerID:   events.ID(order.BuyerID),
				BizType:   PaymentEventBizTypeDirectPurchase,
				BizID:     events.ID(dp.ID),
				State:     model.DirectPurchaseStateClosed,
				UpdatedAt: now.UTC().Format(time.RFC3339Nano),
			}); ok {
				pending = append(pending, dispatch)
			}
		} else if !hasDirectPurchase && creditCancelled {
			if dispatch, ok := publishPaymentUpdatedInTx(ctx, pub, tx, events.PaymentUpdatedEvent{
				TenantID:    tx.Tenant,
				BuyerID:     events.ID(order.BuyerID),
				BizType:     PaymentEventBizTypeRecharge,
				BizID:       events.ID(order.ID),
				State:       "CLOSED",
				CreditState: "CANCELLED",
				UpdatedAt:   now.UTC().Format(time.RFC3339Nano),
			}); ok {
				pending = append(pending, dispatch)
			}
		}
		return nil
	})
	if err == nil && len(pending) > 0 {
		pub.flushAfterCommit(ctx, pending...)
	}
	return err
}

func releasePromoOnTimeout(ctx context.Context, session *domain.Session, rechargeID, paymentID, usageID snowflake.ID, reason string) error {
	return session.Transaction(ctx, func(tx *domain.Session) error {
		var order struct {
			ID           snowflake.ID
			PromoUsageID *snowflake.ID
		}
		if err := domain.Lock(tx.Live("recharge_order").Where("id = ?", rechargeID)).
			Select("id, promo_usage_id").Take(&order).Error; err != nil {
			return err
		}
		var payment struct {
			ID    snowflake.ID
			State string
		}
		if err := domain.Lock(tx.Table("payment_order").Where("id = ? AND recharge_id = ?", paymentID, rechargeID)).
			Select("id, state").Take(&payment).Error; err != nil {
			return err
		}
		if payment.State == "PAID" || order.PromoUsageID == nil || *order.PromoUsageID != usageID {
			return nil
		}
		_, err := promo.ReleaseUsage(tx, usageID, reason, domain.Now())
		return err
	})
}
