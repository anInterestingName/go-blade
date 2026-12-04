// Package recharge 对有渠道签名的账单和逐笔查单结果记录资金差异。
package recharge

import (
	"context"
	"errors"
	"hash/fnv"
	"strings"
	"time"

	"github.com/go-blade/pkg/job"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/go-blade/services/commerce/internal/payment/configuration"
	"github.com/zeromicro/go-zero/core/logx"
	"gorm.io/gorm"
)

var billZone = time.FixedZone("UTC+08", 8*60*60)

const reconciliationInterval = time.Hour
const reconciliationLockTTL = 55 * time.Minute
const reconcilePageSize = 100

// RunReconciliation 周期性核对已出账交易和滞留任务。
func (s Service) RunReconciliation(ctx context.Context) {
	if s.Configuration.DB == nil || s.Configuration.Tenant == "" || s.Configuration.Keys == nil {
		return
	}
	scheduler := job.NewScheduler()
	name := "commerce.payment.reconcile." + s.Configuration.Tenant
	if err := scheduler.RegisterInterval(name, reconciliationInterval, s.reconcileOnce,
		job.WithTimeout(12*time.Minute), job.WithDistributedLock(true, reconciliationLockTTL), job.WithUnlockOnFinish(false)); err != nil {
		logx.WithContext(ctx).Errorw("充值对账调度无法注册", logx.Field("reason", errorCategory(err)))
		return
	}
	ticker := time.NewTicker(reconciliationInterval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		if err := scheduler.RunOnce(ctx, name); err != nil && ctx.Err() == nil {
			logx.WithContext(ctx).Errorw("部分充值对账未完成，将在下轮重试", logx.Field("reason", errorCategory(err)))
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func reconcileLockKey(tenantID string) int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte("commerce.payment.reconcile:"))
	_, _ = h.Write([]byte(tenantID))
	return int64(h.Sum64())
}

func acquireReconcileAdvisoryLock(ctx context.Context, db *gorm.DB, tenantID string) (func(), bool, error) {
	if db == nil || db.Dialector == nil || db.Dialector.Name() != "postgres" {
		return func() {}, true, nil
	}
	sqlDB, err := db.DB()
	if err != nil {
		return nil, false, err
	}
	conn, err := sqlDB.Conn(ctx)
	if err != nil {
		return nil, false, err
	}
	key := reconcileLockKey(tenantID)
	var locked bool
	if err := conn.QueryRowContext(ctx, "SELECT pg_try_advisory_lock($1)", key).Scan(&locked); err != nil {
		_ = conn.Close()
		return nil, false, err
	}
	if !locked {
		_ = conn.Close()
		return nil, false, nil
	}
	return func() {
		unlockCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_, _ = conn.ExecContext(unlockCtx, "SELECT pg_advisory_unlock($1)", key)
		_ = conn.Close()
	}, true, nil
}

func (s Service) reconcileOnce(ctx context.Context) error {
	release, acquired, err := acquireReconcileAdvisoryLock(ctx, s.Configuration.DB, s.Configuration.Tenant)
	if err != nil {
		return err
	}
	if !acquired {
		return nil
	}
	defer release()
	return s.reconcile(ctx)
}

func (s Service) reconcile(ctx context.Context) error {
	ctx, session := s.systemSession(ctx)
	now := domain.Now()
	since := now.AddDate(0, 0, -7)
	err := flagStalled(session, now.Add(-time.Hour))
	var merchants []snowflake.ID
	if e := session.Live("payment_merchant").Where(`status = 1 OR EXISTS (
		SELECT 1 FROM blade_commerce_payment_order AS p
		WHERE p.tenant_id = blade_commerce_payment_merchant.tenant_id
		  AND p.merchant_id = blade_commerce_payment_merchant.id
		  AND (p.create_time >= ? OR p.paid_at >= ?)
	) OR EXISTS (
		SELECT 1 FROM blade_commerce_payment_refund AS f
		WHERE f.tenant_id = blade_commerce_payment_merchant.tenant_id
		  AND f.merchant_id = blade_commerce_payment_merchant.id
		  AND f.refunded_at >= ?
	)`, since, since, since).
		Order("id").Pluck("id", &merchants).Error; e != nil {
		return errors.Join(err, e)
	}
	date := now.In(billZone)
	day := time.Date(date.Year(), date.Month(), date.Day(), 0, 0, 0, 0, billZone).AddDate(0, 0, -1)
	if date.Hour() < 10 {
		day = day.AddDate(0, 0, -1)
	}
	for _, merchant := range merchants {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		route, e := s.Configuration.ReadMerchantCredential(ctx, session, merchant, 0)
		if errors.Is(e, gorm.ErrRecordNotFound) {
			continue
		}
		if e == nil {
			var adapter channel.Adapter
			adapter, e = s.adapter(route)
			if e == nil {
				switch route.Channel {
				case channel.Allinpay, channel.Epay:
					e = reconcileTransactions(ctx, session, route, adapter, since)
				default:
					e = errors.Join(reconcileBill(ctx, session, route, adapter, day),
						reconcileBill(ctx, session, route, adapter, day.AddDate(0, 0, -1)))
				}
			}
		}
		err = errors.Join(err, e)
	}
	return err
}

func flagStalled(session *domain.Session, cutoff time.Time) error {
	var unpaid []orderRow
	if err := orderQuery(session).Where("r.credit_state = 'PENDING' AND p.paid_at <= ?", cutoff).Find(&unpaid).Error; err != nil {
		return err
	}
	for _, r := range unpaid {
		if err := recordDiscrepancy(session, r.Channel, r.MerchantID, r.PaymentID, "CREDIT_PENDING", r.MerchantOrderNo); err != nil {
			return err
		}
	}
	var refunds []struct {
		refundRow
		Channel string
	}
	if err := session.DB.Table("blade_commerce_payment_refund AS f").
		Joins("JOIN blade_commerce_payment_order AS p ON p.tenant_id = f.tenant_id AND p.id = f.payment_id AND p.merchant_id = f.merchant_id").
		Where("f.tenant_id = ? AND f.create_time <= ? AND f.state IN ('NEEDS_REVIEW','PENDING','UNKNOWN','RESTORE_PENDING')", session.Tenant, cutoff).
		Select("f.merchant_id, f.payment_id, f.merchant_refund_no, p.channel").Find(&refunds).Error; err != nil {
		return err
	}
	for _, r := range refunds {
		if err := recordDiscrepancy(session, r.Channel, r.MerchantID, r.PaymentID, "REFUND_STALLED", r.MerchantRefundNo); err != nil {
			return err
		}
	}
	return nil
}

func transactionDiscrepancyKind(row orderRow, fact channel.Payment) string {
	switch {
	case fact.State == channel.PaymentPending || fact.State == channel.PaymentClosed || fact.State == channel.PaymentNotFound:
		return "UNMATCHED_PAYMENT"
	case fact.State == channel.PaymentPaid && (fact.AmountFen != row.AmountFen || fact.Currency != row.Currency):
		return "AMOUNT_MISMATCH"
	case fact.State == channel.PaymentPaid && fact.TradeNo != row.ChannelTradeNo:
		return "DUPLICATE_TRADE"
	case fact.State == channel.PaymentPaid && fact.HasRefund && row.RefundState != "SUCCEEDED":
		return "REFUND_MISMATCH"
	default:
		return ""
	}
}

func reconcileTransactions(ctx context.Context, session *domain.Session, route configuration.Route, adapter channel.Adapter, since time.Time) error {
	var errs error
	var lastID snowflake.ID
	for {
		if ctx.Err() != nil {
			return errors.Join(errs, ctx.Err())
		}
		var rows []orderRow
		if err := orderQuery(session).
			Where("p.merchant_id = ? AND p.paid_at >= ? AND p.state = 'PAID' AND p.id > ?", route.MerchantID, since, lastID).
			Order("p.id ASC").Limit(reconcilePageSize).Find(&rows).Error; err != nil {
			return errors.Join(errs, err)
		}
		if len(rows) == 0 {
			break
		}
		for _, row := range rows {
			lastID = row.PaymentID
			if ctx.Err() != nil {
				return errors.Join(errs, ctx.Err())
			}
			fact, err := adapter.QueryPayment(ctx, row.MerchantOrderNo)
			if err != nil {
				errs = errors.Join(errs, err)
				continue
			}
			if kind := transactionDiscrepancyKind(row, fact); kind != "" {
				errs = errors.Join(errs, recordDiscrepancy(session, row.Channel, row.MerchantID, row.PaymentID, kind, row.MerchantOrderNo))
			}
		}
		if len(rows) < reconcilePageSize {
			break
		}
	}
	return errors.Join(errs, reconcileRefundFacts(ctx, session, route, adapter, since))
}

func reconcileRefundFacts(ctx context.Context, session *domain.Session, route configuration.Route, adapter channel.Adapter, since time.Time) error {
	var errs error
	var lastID snowflake.ID
	for {
		if ctx.Err() != nil {
			return errors.Join(errs, ctx.Err())
		}
		var rows []struct {
			refundRow
			MerchantOrderNo, ChannelTradeNo string
			AmountFen                       int64
		}
		if err := session.DB.Table("blade_commerce_payment_refund AS f").
			Joins("JOIN blade_commerce_payment_order AS p ON p.tenant_id = f.tenant_id AND p.id = f.payment_id AND p.merchant_id = f.merchant_id").
			Joins("JOIN blade_commerce_recharge_order AS r ON r.tenant_id = p.tenant_id AND r.id = p.recharge_id AND r.is_deleted = 0").
			Where("f.tenant_id = ? AND f.merchant_id = ? AND f.state = 'SUCCEEDED' AND f.refunded_at >= ? AND f.id > ?",
				session.Tenant, route.MerchantID, since, lastID).
			Order("f.id ASC").Limit(reconcilePageSize).
			Select("f.id, f.payment_id, f.merchant_refund_no, COALESCE(f.channel_refund_no, '') AS channel_refund_no, p.merchant_order_no, p.channel_trade_no, r.amount_fen").
			Find(&rows).Error; err != nil {
			return errors.Join(errs, err)
		}
		if len(rows) == 0 {
			break
		}
		for _, row := range rows {
			lastID = row.ID
			if ctx.Err() != nil {
				return errors.Join(errs, ctx.Err())
			}
			req := channel.RefundRequest{OrderNo: row.MerchantOrderNo, TradeNo: row.ChannelTradeNo,
				RefundNo: row.MerchantRefundNo, AmountFen: row.AmountFen}
			fact, err := adapter.QueryRefund(ctx, req)
			if err != nil {
				errs = errors.Join(errs, err)
				continue
			}
			if fact.State != channel.RefundUnknown && (fact.State != channel.RefundSucceeded ||
				!validRefundFact(req, fact) || fact.ChannelNumber != row.ChannelRefundNo) {
				errs = errors.Join(errs, recordDiscrepancy(session, route.Channel, route.MerchantID, row.PaymentID, "REFUND_MISMATCH", row.MerchantRefundNo))
			}
		}
		if len(rows) < reconcilePageSize {
			break
		}
	}
	return errs
}

type billRefundIndex struct {
	byRefundNo        map[string]bool
	byChannelRefundNo map[string]bool
	byOrderNoFallback map[string]bool
}

func newBillRefundIndex() *billRefundIndex {
	return &billRefundIndex{
		byRefundNo:        make(map[string]bool),
		byChannelRefundNo: make(map[string]bool),
		byOrderNoFallback: make(map[string]bool),
	}
}

func (idx *billRefundIndex) add(line channel.BillLine) {
	if line.RefundNo != "" {
		idx.byRefundNo[line.RefundNo] = true
	}
	if line.ChannelRefundNo != "" {
		idx.byChannelRefundNo[line.ChannelRefundNo] = true
	}
	if line.RefundNo == "" && line.ChannelRefundNo == "" && line.OrderNo != "" {
		idx.byOrderNoFallback[line.OrderNo] = true
	}
}

func (idx *billRefundIndex) matches(merchantRefundNo, channelRefundNo, merchantOrderNo string) bool {
	if idx == nil {
		return false
	}
	if merchantRefundNo != "" && idx.byRefundNo[merchantRefundNo] {
		return true
	}
	if channelRefundNo != "" && idx.byChannelRefundNo[channelRefundNo] {
		return true
	}
	return merchantOrderNo != "" && idx.byOrderNoFallback[merchantOrderNo]
}

func reconcileBill(ctx context.Context, session *domain.Session, route configuration.Route, adapter channel.Adapter, day time.Time) error {
	raw, err := adapter.TradeBill(ctx, day)
	if err != nil {
		return err
	}
	var lines []channel.BillLine
	if len(raw) > 0 {
		lines, err = channel.ParseTradeBill(route.Channel, raw)
		clear(raw)
		if err != nil {
			return err
		}
	}
	matched := make(map[string]bool, len(lines))
	refundIndex := newBillRefundIndex()
	for _, line := range lines {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if line.MerchantRef != "" && line.MerchantRef != route.MerchantRef || line.AppRef != "" && line.AppRef != route.AppRef {
			continue
		}
		if line.IsRefund {
			refundIndex.add(line)
		} else {
			matched[line.OrderNo] = true
		}
		if err := compareBillLine(session, route, line); err != nil {
			return err
		}
	}
	startUTC, endUTC := day.UTC(), day.AddDate(0, 0, 1).UTC()
	var local []orderRow
	if err := orderQuery(session).Where("p.merchant_id = ? AND p.state = 'PAID' AND p.paid_at >= ? AND p.paid_at < ?",
		route.MerchantID, startUTC, endUTC).Find(&local).Error; err != nil {
		return err
	}
	for _, row := range local {
		if !matched[row.MerchantOrderNo] {
			if err := recordDiscrepancy(session, row.Channel, row.MerchantID, row.PaymentID, "UNMATCHED_PAYMENT", row.MerchantOrderNo); err != nil {
				return err
			}
		}
	}
	var localRefunds []struct {
		PaymentID        snowflake.ID
		MerchantOrderNo  string
		MerchantRefundNo string
		ChannelRefundNo  string
	}
	if err := session.DB.Table("blade_commerce_payment_refund AS f").
		Joins("JOIN blade_commerce_payment_order AS p ON p.tenant_id = f.tenant_id AND p.id = f.payment_id AND p.merchant_id = f.merchant_id").
		Joins("JOIN blade_commerce_recharge_order AS r ON r.tenant_id = p.tenant_id AND r.id = p.recharge_id AND r.is_deleted = 0").
		Where("f.tenant_id = ? AND f.merchant_id = ? AND f.state = 'SUCCEEDED' AND f.refunded_at >= ? AND f.refunded_at < ?",
			session.Tenant, route.MerchantID, startUTC, endUTC).
		Select("f.payment_id, p.merchant_order_no, f.merchant_refund_no, COALESCE(f.channel_refund_no, '') AS channel_refund_no").
		Find(&localRefunds).Error; err != nil {
		return err
	}
	for _, ref := range localRefunds {
		if !refundIndex.matches(ref.MerchantRefundNo, ref.ChannelRefundNo, ref.MerchantOrderNo) {
			if err := recordDiscrepancy(session, route.Channel, route.MerchantID, ref.PaymentID, "REFUND_MISMATCH", ref.MerchantRefundNo); err != nil {
				return err
			}
		}
	}
	return nil
}

func compareBillLine(session *domain.Session, route configuration.Route, line channel.BillLine) error {
	row, err := paymentByNumber(session, route.MerchantID, line.OrderNo)
	if errors.Is(err, gorm.ErrRecordNotFound) || errors.Is(err, channel.ErrMismatch) {
		kind := "UNMATCHED_PAYMENT"
		if line.IsRefund {
			kind = "REFUND_MISMATCH"
		}
		return recordDiscrepancy(session, route.Channel, route.MerchantID, 0, kind, line.TradeNo)
	}
	if err != nil {
		return err
	}
	kind, reference := "", row.MerchantOrderNo
	if line.IsRefund {
		match := session.Table("payment_refund").Where("payment_id = ? AND state = 'SUCCEEDED'", row.PaymentID)
		switch {
		case line.RefundNo != "" && !strings.ContainsRune(line.RefundNo, 0):
			match = match.Where("merchant_refund_no = ?", line.RefundNo)
			reference = line.RefundNo
		case line.ChannelRefundNo != "" && !strings.ContainsRune(line.ChannelRefundNo, 0):
			match = match.Where("channel_refund_no = ?", line.ChannelRefundNo)
			reference = line.ChannelRefundNo
		}
		var count int64
		if err := match.Count(&count).Error; err != nil {
			return err
		}
		if count != 1 || line.AmountFen != row.AmountFen {
			kind = "REFUND_MISMATCH"
		}
	} else {
		switch {
		case line.AmountFen != row.AmountFen:
			kind = "AMOUNT_MISMATCH"
		case row.ChannelTradeNo != "" && row.ChannelTradeNo != line.TradeNo:
			kind = "DUPLICATE_TRADE"
		case row.PaymentState != "PAID":
			kind = "UNMATCHED_PAYMENT"
		}
	}
	if kind == "" {
		return nil
	}
	return recordDiscrepancy(session, row.Channel, row.MerchantID, row.PaymentID, kind, reference)
}
