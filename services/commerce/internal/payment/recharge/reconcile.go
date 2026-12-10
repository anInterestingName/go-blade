// Package recharge 对有渠道签名的账单和逐笔查单结果记录资金差异。
package recharge

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/go-blade/pkg/job"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/go-blade/services/commerce/internal/payment/configuration"
	"github.com/riverqueue/river"
	"gorm.io/gorm"
)

var billZone = time.FixedZone("UTC+08", 8*60*60)

const (
	// PaymentReconcileRiverKind 是商城支付对账周期任务在 River（river_commerce）中的唯一作业 Kind。
	PaymentReconcileRiverKind = "commerce_payment_reconcile"
	// PaymentReconcileTaskName 是商城支付对账任务在非 PostgreSQL 回退调度器中的任务名。
	PaymentReconcileTaskName = "commerce-payment-reconcile"
	// DefaultReconciliationInterval 是商城支付对账的默认执行周期（1 小时）。
	DefaultReconciliationInterval = time.Hour
	// PaymentReconcileTimeout 是单轮支付对账的默认执行超时预算（12 分钟）。
	PaymentReconcileTimeout = 12 * time.Minute

	reconcilePageSize        = 100
	reconcileRecheckInterval = 24 * time.Hour
	reconcileBillBatchSize   = 200
)

// PaymentReconcileArgs 定义商城支付对账周期作业的 River 参数载荷。
type PaymentReconcileArgs struct{}

// Kind 返回商城支付对账作业在 River 中的唯一 Kind 标识。
func (PaymentReconcileArgs) Kind() string {
	return PaymentReconcileRiverKind
}

// ReconcileReady 返回当前支付服务是否满足后台支付对账的运行前提。
func (s Service) ReconcileReady() bool {
	return s.Configuration.DB != nil && s.Configuration.Tenant != "" && s.Configuration.Keys != nil
}

// ReconcileOnce 执行一轮无状态、可幂等重入的已出账交易与滞留任务对账。
// 多副本互斥与周期重试交由 RiverRuntime（river_commerce）统一调度；运行前提未就绪时安全跳过。
func (s Service) ReconcileOnce(ctx context.Context) error {
	if !s.ReconcileReady() {
		return nil
	}
	return s.reconcile(ctx)
}

// RegisterPaymentReconcileWorker 将纯支付对账逻辑 ReconcileOnce 注册为 RiverRuntime 周期 Worker。
// 支持 RunOnStart=true、12 分钟超时预算与 UniqueOpts 防重；运行前提未就绪时返回 (false, nil)。
func (s Service) RegisterPaymentReconcileWorker(rt *job.RiverRuntime, interval time.Duration) (bool, error) {
	if rt == nil || !s.ReconcileReady() {
		return false, nil
	}
	if interval <= 0 {
		interval = DefaultReconciliationInterval
	}
	timeout := PaymentReconcileTimeout
	if interval < timeout && interval >= 5*time.Second {
		timeout = interval
	}
	uniquePeriod := interval
	if uniquePeriod < time.Second {
		uniquePeriod = time.Second
	}
	if err := job.AddRiverTask[PaymentReconcileArgs](rt, s.ReconcileOnce, timeout); err != nil {
		return false, err
	}
	if err := rt.AddPeriodicInterval(interval, func() (river.JobArgs, *river.InsertOpts) {
		return PaymentReconcileArgs{}, &river.InsertOpts{
			MaxAttempts: 3,
			UniqueOpts: river.UniqueOpts{
				ByPeriod: uniquePeriod,
				ByQueue:  true,
			},
		}
	}, &job.PeriodicJobOptions{
		ID:         PaymentReconcileRiverKind,
		RunOnStart: true,
	}); err != nil {
		return false, err
	}
	return true, nil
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
				case channel.Allinpay, channel.Epay, channel.EpayV2:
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
		MerchantID       snowflake.ID
		PaymentID        snowflake.ID
		MerchantRefundNo string
		Channel          string
	}
	if err := session.DB.Table("blade_commerce_payment_refund AS f").
		Joins("JOIN blade_commerce_payment_order AS p ON p.tenant_id = f.tenant_id AND p.id = f.payment_id AND p.merchant_id = f.merchant_id").
		Where("f.tenant_id = ? AND f.create_time <= ? AND f.state IN ('NEEDS_REVIEW','PENDING','UNKNOWN','MANUAL_CONFIRM','RESTORE_PENDING')", session.Tenant, cutoff).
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
	recheckBefore := domain.Now().Add(-reconcileRecheckInterval)
	passes := []struct {
		where string
		args  []any
	}{
		{
			where: "p.merchant_id = ? AND p.paid_at >= ? AND p.state = 'PAID' AND p.reconciled_at IS NULL AND p.id > ?",
			args:  []any{route.MerchantID, since},
		},
		{
			where: "p.merchant_id = ? AND p.paid_at >= ? AND p.state = 'PAID' AND p.reconciled_at IS NOT NULL AND p.reconciled_at <= ? AND p.id > ?",
			args:  []any{route.MerchantID, since, recheckBefore},
		},
	}
	for _, pass := range passes {
		var lastID snowflake.ID
		for {
			if ctx.Err() != nil {
				return errors.Join(errs, ctx.Err())
			}
			var rows []orderRow
			args := append(append([]any(nil), pass.args...), lastID)
			if err := orderQuery(session).
				Where(pass.where, args...).
				Order("p.id ASC").Limit(reconcilePageSize).Find(&rows).Error; err != nil {
				return errors.Join(errs, err)
			}
			if len(rows) == 0 {
				break
			}
			reconciledIDs := make([]snowflake.ID, 0, len(rows))
			for _, row := range rows {
				lastID = row.PaymentID
				if ctx.Err() != nil {
					break
				}
				fact, err := adapter.QueryPayment(ctx, row.MerchantOrderNo)
				if err != nil {
					errs = errors.Join(errs, err)
					continue
				}
				if fact.State != channel.PaymentUnknown {
					if kind := transactionDiscrepancyKind(row, fact); kind != "" {
						if dErr := recordDiscrepancy(session, row.Channel, row.MerchantID, row.PaymentID, kind, row.MerchantOrderNo); dErr != nil {
							errs = errors.Join(errs, dErr)
							continue
						}
					}
					reconciledIDs = append(reconciledIDs, row.PaymentID)
				}
			}
			if len(reconciledIDs) > 0 {
				now := domain.Now()
				if err := session.Table("payment_order").
					Where("id IN ?", reconciledIDs).
					Updates(map[string]any{"reconciled_at": now, "update_time": now}).Error; err != nil {
					errs = errors.Join(errs, err)
				}
			}
			if ctx.Err() != nil {
				return errors.Join(errs, ctx.Err())
			}
			if len(rows) < reconcilePageSize {
				break
			}
		}
	}
	return errors.Join(errs, reconcileRefundFacts(ctx, session, route, adapter, since))
}

func reconcileRefundFacts(ctx context.Context, session *domain.Session, route configuration.Route, adapter channel.Adapter, since time.Time) error {
	if !channel.SupportsRefundQuery(route.Channel) {
		return nil
	}
	var errs error
	recheckBefore := domain.Now().Add(-reconcileRecheckInterval)
	passes := []struct {
		where string
		args  []any
	}{
		{
			where: "f.tenant_id = ? AND f.merchant_id = ? AND f.state = 'SUCCEEDED' AND f.refunded_at >= ? AND f.reconciled_at IS NULL AND f.id > ?",
			args:  []any{session.Tenant, route.MerchantID, since},
		},
		{
			where: "f.tenant_id = ? AND f.merchant_id = ? AND f.state = 'SUCCEEDED' AND f.refunded_at >= ? AND f.reconciled_at IS NOT NULL AND f.reconciled_at <= ? AND f.id > ?",
			args:  []any{session.Tenant, route.MerchantID, since, recheckBefore},
		},
	}
	for _, pass := range passes {
		var lastID snowflake.ID
		for {
			if ctx.Err() != nil {
				return errors.Join(errs, ctx.Err())
			}
			var rows []struct {
				ID               snowflake.ID
				PaymentID        snowflake.ID
				MerchantRefundNo string
				ChannelRefundNo  string
				MerchantOrderNo  string
				ChannelTradeNo   string
				AmountFen        int64
			}
			args := append(append([]any(nil), pass.args...), lastID)
			if err := session.DB.Table("blade_commerce_payment_refund AS f").
				Joins("JOIN blade_commerce_payment_order AS p ON p.tenant_id = f.tenant_id AND p.id = f.payment_id AND p.merchant_id = f.merchant_id").
				Joins("JOIN blade_commerce_recharge_order AS r ON r.tenant_id = p.tenant_id AND r.id = p.recharge_id AND r.is_deleted = 0").
				Where(pass.where, args...).
				Order("f.id ASC").Limit(reconcilePageSize).
				Select("f.id, f.payment_id, f.merchant_refund_no, COALESCE(f.channel_refund_no, '') AS channel_refund_no, p.merchant_order_no, p.channel_trade_no, r.amount_fen").
				Find(&rows).Error; err != nil {
				return errors.Join(errs, err)
			}
			if len(rows) == 0 {
				break
			}
			reconciledIDs := make([]snowflake.ID, 0, len(rows))
			for _, row := range rows {
				lastID = row.ID
				if ctx.Err() != nil {
					break
				}
				req := channel.RefundRequest{OrderNo: row.MerchantOrderNo, TradeNo: row.ChannelTradeNo,
					RefundNo: row.MerchantRefundNo, AmountFen: row.AmountFen}
				fact, err := adapter.QueryRefund(ctx, req)
				if err != nil {
					errs = errors.Join(errs, err)
					continue
				}
				if fact.State != channel.RefundUnknown {
					if fact.State != channel.RefundSucceeded || !validRefundFact(req, fact) || fact.ChannelNumber != row.ChannelRefundNo {
						if dErr := recordDiscrepancy(session, route.Channel, route.MerchantID, row.PaymentID, "REFUND_MISMATCH", row.MerchantRefundNo); dErr != nil {
							errs = errors.Join(errs, dErr)
							continue
						}
					}
					reconciledIDs = append(reconciledIDs, row.ID)
				}
			}
			if len(reconciledIDs) > 0 {
				now := domain.Now()
				if err := session.Table("payment_refund").
					Where("id IN ?", reconciledIDs).
					Updates(map[string]any{"reconciled_at": now, "update_time": now}).Error; err != nil {
					errs = errors.Join(errs, err)
				}
			}
			if ctx.Err() != nil {
				return errors.Join(errs, ctx.Err())
			}
			if len(rows) < reconcilePageSize {
				break
			}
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

type billSucceededRefund struct {
	PaymentID        snowflake.ID `gorm:"column:payment_id"`
	MerchantRefundNo string       `gorm:"column:merchant_refund_no"`
	ChannelRefundNo  string       `gorm:"column:channel_refund_no"`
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
	filteredLines := make([]channel.BillLine, 0, len(lines))
	orderNos := make([]string, 0, len(lines))
	seenOrderNo := make(map[string]struct{}, len(lines))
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
		filteredLines = append(filteredLines, line)
		if merchantOrderPattern.MatchString(line.OrderNo) {
			if _, ok := seenOrderNo[line.OrderNo]; !ok {
				seenOrderNo[line.OrderNo] = struct{}{}
				orderNos = append(orderNos, line.OrderNo)
			}
		}
	}

	ordersByNo := make(map[string]orderRow, len(orderNos))
	for start := 0; start < len(orderNos); start += reconcileBillBatchSize {
		chunk := orderNos[start:min(start+reconcileBillBatchSize, len(orderNos))]
		var batch []orderRow
		if err := orderQuery(session).
			Where("p.merchant_id = ? AND p.merchant_order_no IN ?", route.MerchantID, chunk).
			Find(&batch).Error; err != nil {
			return err
		}
		for _, row := range batch {
			ordersByNo[row.MerchantOrderNo] = row
		}
	}

	refundPaymentIDs := make([]snowflake.ID, 0)
	seenPaymentID := make(map[snowflake.ID]struct{})
	for _, line := range filteredLines {
		if !line.IsRefund {
			continue
		}
		if row, ok := ordersByNo[line.OrderNo]; ok && row.PaymentID > 0 {
			if _, exists := seenPaymentID[row.PaymentID]; !exists {
				seenPaymentID[row.PaymentID] = struct{}{}
				refundPaymentIDs = append(refundPaymentIDs, row.PaymentID)
			}
		}
	}

	refundsByPayment := make(map[snowflake.ID][]billSucceededRefund, len(refundPaymentIDs))
	for start := 0; start < len(refundPaymentIDs); start += reconcileBillBatchSize {
		chunk := refundPaymentIDs[start:min(start+reconcileBillBatchSize, len(refundPaymentIDs))]
		var batch []billSucceededRefund
		if err := session.Table("payment_refund").
			Where("payment_id IN ? AND state = 'SUCCEEDED'", chunk).
			Select("payment_id, merchant_refund_no, COALESCE(channel_refund_no, '') AS channel_refund_no").
			Find(&batch).Error; err != nil {
			return err
		}
		for _, r := range batch {
			refundsByPayment[r.PaymentID] = append(refundsByPayment[r.PaymentID], r)
		}
	}

	for _, line := range filteredLines {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := compareBillLineFromBatch(session, route, line, ordersByNo, refundsByPayment); err != nil {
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

func compareBillLineFromBatch(
	session *domain.Session,
	route configuration.Route,
	line channel.BillLine,
	ordersByNo map[string]orderRow,
	refundsByPayment map[snowflake.ID][]billSucceededRefund,
) error {
	row, ok := ordersByNo[line.OrderNo]
	if !ok {
		kind := "UNMATCHED_PAYMENT"
		if line.IsRefund {
			kind = "REFUND_MISMATCH"
		}
		return recordDiscrepancy(session, route.Channel, route.MerchantID, 0, kind, line.TradeNo)
	}
	kind, reference := "", row.MerchantOrderNo
	if line.IsRefund {
		candidates := refundsByPayment[row.PaymentID]
		var count int64
		switch {
		case line.RefundNo != "" && !strings.ContainsRune(line.RefundNo, 0):
			reference = line.RefundNo
			for _, r := range candidates {
				if r.MerchantRefundNo == line.RefundNo {
					count++
				}
			}
		case line.ChannelRefundNo != "" && !strings.ContainsRune(line.ChannelRefundNo, 0):
			reference = line.ChannelRefundNo
			for _, r := range candidates {
				if r.ChannelRefundNo == line.ChannelRefundNo {
					count++
				}
			}
		default:
			count = int64(len(candidates))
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

func compareBillLine(session *domain.Session, route configuration.Route, line channel.BillLine) error {
	ordersByNo := make(map[string]orderRow, 1)
	refundsByPayment := make(map[snowflake.ID][]billSucceededRefund)
	if merchantOrderPattern.MatchString(line.OrderNo) {
		var row orderRow
		err := orderQuery(session).
			Where("p.merchant_id = ? AND p.merchant_order_no = ?", route.MerchantID, line.OrderNo).
			Take(&row).Error
		if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		if err == nil && row.PaymentID > 0 {
			ordersByNo[row.MerchantOrderNo] = row
			if line.IsRefund {
				var refunds []billSucceededRefund
				if err := session.Table("payment_refund").
					Where("payment_id = ? AND state = 'SUCCEEDED'", row.PaymentID).
					Select("payment_id, merchant_refund_no, COALESCE(channel_refund_no, '') AS channel_refund_no").
					Find(&refunds).Error; err != nil {
					return err
				}
				refundsByPayment[row.PaymentID] = refunds
			}
		}
	}
	return compareBillLineFromBatch(session, route, line, ordersByNo, refundsByPayment)
}
