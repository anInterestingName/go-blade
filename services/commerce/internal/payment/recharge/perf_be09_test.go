package recharge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-blade/pkg/crypto"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

type perfReconcileAdapter struct {
	channel.Adapter
	mu              sync.Mutex
	paymentQueries  []string
	refundQueries   []string
	billCSV         []byte
	expectedPaid    map[string]channel.Payment
	expectedRefunds map[string]channel.Refund
}

func (a *perfReconcileAdapter) QueryPayment(_ context.Context, orderNo string) (channel.Payment, error) {
	a.mu.Lock()
	a.paymentQueries = append(a.paymentQueries, orderNo)
	p, ok := a.expectedPaid[orderNo]
	a.mu.Unlock()
	if !ok {
		return channel.Payment{}, errors.New("unexpected payment query")
	}
	return p, nil
}

func (a *perfReconcileAdapter) QueryRefund(_ context.Context, req channel.RefundRequest) (channel.Refund, error) {
	a.mu.Lock()
	a.refundQueries = append(a.refundQueries, req.RefundNo)
	r, ok := a.expectedRefunds[req.RefundNo]
	a.mu.Unlock()
	if !ok {
		return channel.Refund{}, errors.New("unexpected refund query")
	}
	return r, nil
}

func (a *perfReconcileAdapter) TradeBill(context.Context, time.Time) ([]byte, error) {
	return append([]byte(nil), a.billCSV...), nil
}

// TestReconcile_PerfBE09_RecheckWindowAndBatchedBill 验证 reconciled_at 增量/24h低频复核跳过冗余查单，以及账单对账走批量 IN 查询。
func TestReconcile_PerfBE09_RecheckWindowAndBatchedBill(t *testing.T) {
	svc, db := unitSQLiteService(t)
	now := domain.Now()
	recentRecheck := now.Add(-2 * time.Hour)
	staleRecheck := now.Add(-25 * time.Hour)

	var sqlCount atomic.Int32
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:recharge_reconcile_sql", func(*gorm.DB) {
		sqlCount.Add(1)
	}))

	// 1. EpayV2 商户：测试 reconciled_at IS NULL + >24h 复核跳过 <=24h 已对账记录。
	epayMerchantID := snowflake.ID(9601)
	require.NoError(t, db.Table("blade_commerce_payment_merchant").Create(map[string]any{
		"id": epayMerchantID, "channel": channel.EpayV2, "merchant_ref": "pid-9601", "app_ref": "app-9601",
		"name": "易支付V2", "revision": 1, "tenant_id": "shop", "create_time": now, "update_time": now, "status": 1, "is_deleted": 0,
	}).Error)
	aad, err := json.Marshal([]any{"commerce-payment-credential/v1", "shop", epayMerchantID.String(), channel.EpayV2, int64(1), "k1"})
	require.NoError(t, err)
	cipher, err := crypto.EncryptAAD(make([]byte, 32), []byte(`{"key":"secret"}`), aad)
	require.NoError(t, err)
	require.NoError(t, db.Table("blade_commerce_payment_credential").Create(map[string]any{
		"id": 9602, "merchant_id": epayMerchantID, "channel": channel.EpayV2, "version": 1,
		"key_id": "k1", "ciphertext": cipher, "tenant_id": "shop", "create_user": 1, "create_time": now,
	}).Error)

	epayAdapter := &perfReconcileAdapter{
		expectedPaid:    make(map[string]channel.Payment),
		expectedRefunds: make(map[string]channel.Refund),
	}

	reconcileStates := []*time.Time{nil, nil, &recentRecheck, &recentRecheck, &staleRecheck}
	for i, recAt := range reconcileStates {
		rid := int64(9700 + i)
		pid := int64(9800 + i)
		rfid := int64(9900 + i)
		orderNo := fmt.Sprintf("EPAYPERF%02d", i)
		tradeNo := fmt.Sprintf("TRPERF%02d", i)
		refundNo := fmt.Sprintf("RFPERF%02d", i)
		chRefNo := fmt.Sprintf("CHRFPERF%02d", i)

		require.NoError(t, db.Table("blade_commerce_recharge_order").Create(map[string]any{
			"id": rid, "buyer_id": 701, "buyer_dept_id": 8, "account_id": 2001,
			"request_id": "req-" + orderNo, "request_hash": make([]byte, 32),
			"package_name": "百点包", "amount_fen": 1000, "currency": channel.CNY, "points": 1000,
			"credit_state": "CREDITED", "tenant_id": "shop", "create_time": now, "update_time": now,
		}).Error)
		require.NoError(t, db.Table("blade_commerce_payment_order").Create(map[string]any{
			"id": pid, "recharge_id": rid, "merchant_id": epayMerchantID, "channel": channel.EpayV2,
			"merchant_revision": 1, "credential_version": 1, "method": channel.Alipay, "terminal": channel.Desktop,
			"merchant_order_no": orderNo, "channel_trade_no": tradeNo, "state": "PAID", "paid_at": now.Add(-30 * time.Minute),
			"reconciled_at": recAt, "expires_at": now.Add(time.Hour),
			"tenant_id": "shop", "create_time": now, "update_time": now,
		}).Error)
		require.NoError(t, db.Table("blade_commerce_payment_refund").Create(map[string]any{
			"id": rfid, "payment_id": pid, "merchant_id": epayMerchantID,
			"request_id": "req-" + refundNo, "reason": "test",
			"merchant_refund_no": refundNo, "channel_refund_no": chRefNo,
			"state": "SUCCEEDED", "refunded_at": now.Add(-20 * time.Minute), "reconciled_at": recAt,
			"initiator_type": "ADMIN", "hold_mode": "NONE", "revision": 2,
			"tenant_id": "shop", "create_time": now, "update_time": now,
		}).Error)

		epayAdapter.expectedPaid[orderNo] = channel.Payment{
			OrderNo: orderNo, TradeNo: tradeNo, AmountFen: 1000, Currency: channel.CNY,
			State: channel.PaymentPaid, PaidAt: now.Add(-30 * time.Minute),
		}
		epayAdapter.expectedRefunds[refundNo] = channel.Refund{
			OrderNo: orderNo, TradeNo: tradeNo, RefundNo: refundNo, ChannelNumber: chRefNo,
			AmountFen: 1000, Currency: channel.CNY, State: channel.RefundSucceeded, RefundedAt: now.Add(-20 * time.Minute),
		}
	}

	// 2. WeChat 商户：构造 25 行账单（20 笔成交 + 5 笔退款），验证 reconcileBill 走批量 IN 查询而非 N+1。
	wxMerchantID := snowflake.ID(9611)
	require.NoError(t, db.Table("blade_commerce_payment_merchant").Create(map[string]any{
		"id": wxMerchantID, "channel": channel.WeChat, "merchant_ref": "wx-mch", "app_ref": "wx-app",
		"name": "微信直连", "revision": 1, "tenant_id": "shop", "create_time": now, "update_time": now, "status": 1, "is_deleted": 0,
	}).Error)
	aadWX, err := json.Marshal([]any{"commerce-payment-credential/v1", "shop", wxMerchantID.String(), channel.WeChat, int64(1), "k1"})
	require.NoError(t, err)
	cipherWX, err := crypto.EncryptAAD(make([]byte, 32), []byte(`{"key":"secret"}`), aadWX)
	require.NoError(t, err)
	require.NoError(t, db.Table("blade_commerce_payment_credential").Create(map[string]any{
		"id": 9612, "merchant_id": wxMerchantID, "channel": channel.WeChat, "version": 1,
		"key_id": "k1", "ciphertext": cipherWX, "tenant_id": "shop", "create_user": 1, "create_time": now,
	}).Error)

	var billLines strings.Builder
	billLines.WriteString("公众账号ID,商户号,微信订单号,商户订单号,交易状态,应结订单金额,订单金额,申请退款金额,商户退款单号,微信退款单号,退款状态\n")
	for i := 0; i < 25; i++ {
		rid := int64(10700 + i)
		pid := int64(10800 + i)
		orderNo := fmt.Sprintf("WXPERF%02d", i)
		tradeNo := fmt.Sprintf("WXT%02d", i)
		require.NoError(t, db.Table("blade_commerce_recharge_order").Create(map[string]any{
			"id": rid, "buyer_id": 702, "buyer_dept_id": 8, "account_id": 2002,
			"request_id": "req-" + orderNo, "request_hash": make([]byte, 32),
			"package_name": "百点包", "amount_fen": 1234, "currency": channel.CNY, "points": 1234,
			"credit_state": "CREDITED", "tenant_id": "shop", "create_time": now, "update_time": now,
		}).Error)
		require.NoError(t, db.Table("blade_commerce_payment_order").Create(map[string]any{
			"id": pid, "recharge_id": rid, "merchant_id": wxMerchantID, "channel": channel.WeChat,
			"merchant_revision": 1, "credential_version": 1, "method": channel.WeChat, "terminal": channel.Desktop,
			"merchant_order_no": orderNo, "channel_trade_no": tradeNo, "state": "PAID", "paid_at": now.Add(-24 * time.Hour),
			"expires_at": now.Add(time.Hour),
			"tenant_id":  "shop", "create_time": now, "update_time": now,
		}).Error)
		billLines.WriteString(fmt.Sprintf("`wx-app,`wx-mch,`%s,`%s,`SUCCESS,`12.34,`12.34,`0.00,`0,`0,\n", tradeNo, orderNo))
		if i < 5 {
			refundNo := fmt.Sprintf("WXR%02d", i)
			chRef := fmt.Sprintf("WXCH%02d", i)
			require.NoError(t, db.Table("blade_commerce_payment_refund").Create(map[string]any{
				"id": int64(10900 + i), "payment_id": pid, "merchant_id": wxMerchantID,
				"request_id": "req-" + refundNo, "reason": "bill",
				"merchant_refund_no": refundNo, "channel_refund_no": chRef,
				"state": "SUCCEEDED", "refunded_at": now.Add(-24 * time.Hour),
				"initiator_type": "ADMIN", "hold_mode": "NONE", "revision": 2,
				"tenant_id": "shop", "create_time": now, "update_time": now,
			}).Error)
			billLines.WriteString(fmt.Sprintf("`wx-app,`wx-mch,`%s,`%s,`REFUND,`0.00,`12.34,`12.34,`%s,`%s,`SUCCESS\n", tradeNo, orderNo, refundNo, chRef))
		}
	}
	billLines.WriteString("总交易单数,应结订单总金额\n25,308.50\n")

	wxAdapter := &perfReconcileAdapter{billCSV: []byte(billLines.String())}
	svc.NewAdapter = func(m channel.Merchant) (channel.Adapter, error) {
		switch m.Provider {
		case channel.EpayV2:
			return epayAdapter, nil
		case channel.WeChat:
			return wxAdapter, nil
		default:
			return &perfReconcileAdapter{}, nil
		}
	}

	// 执行首次对账：
	// - EpayV2 仅查 3 笔付款（2 笔 NULL + 1 笔 >24h）和 3 笔退款，跳过 2 笔 2h 前已对账；
	// - WeChat 30 条账单行通过批量 IN 查询执行。
	sqlCount.Store(0)
	require.NoError(t, svc.ReconcileOnce(context.Background()))

	require.ElementsMatch(t, []string{"EPAYPERF00", "EPAYPERF01", "EPAYPERF04"}, epayAdapter.paymentQueries)
	require.ElementsMatch(t, []string{"RFPERF00", "RFPERF01", "RFPERF04"}, epayAdapter.refundQueries)
	require.LessOrEqual(t, sqlCount.Load(), int32(25), "对账合并批量查询后 30+ 笔账单与多商户总查询应保持 O(1) 有界")

	// 验证 reconciled_at 已落库，立即执行第二次 EpayV2 通道查单应为 0 次调用。
	var persistedRecCount int64
	require.NoError(t, db.Table("blade_commerce_payment_order").Where("merchant_id = ? AND reconciled_at IS NOT NULL", epayMerchantID).Count(&persistedRecCount).Error)
	require.EqualValues(t, 5, persistedRecCount)

	epayAdapter.mu.Lock()
	epayAdapter.paymentQueries = nil
	epayAdapter.refundQueries = nil
	epayAdapter.mu.Unlock()
	_, sess := svc.systemSession(context.Background())
	_, e2 := svc.Configuration.ReadMerchantCredential(context.Background(), sess, epayMerchantID, 0)
	require.NoError(t, e2)
	require.NoError(t, svc.ReconcileOnce(context.Background()))
	require.Empty(t, epayAdapter.paymentQueries, "reconciled_at 更新后窗口期内不应重复触发渠道 QueryPayment")
	require.Empty(t, epayAdapter.refundQueries, "reconciled_at 更新后窗口期内不应重复触发渠道 QueryRefund")
}

// TestDirectFulfillDispatcher_PerfBE09_BoundedPoolAndDrain 验证有界协程池限制最大并发数、满队列非阻塞丢弃及 Drain 排空停机保护。
func TestDirectFulfillDispatcher_PerfBE09_BoundedPoolAndDrain(t *testing.T) {
	dispatcher := NewDirectFulfillDispatcher(2, 4)

	gate := make(chan struct{})
	var running atomic.Int32
	var maxRunning atomic.Int32
	var completed atomic.Int32

	workerFn := func(context.Context) {
		cur := running.Add(1)
		for {
			prev := maxRunning.Load()
			if cur <= prev || maxRunning.CompareAndSwap(prev, cur) {
				break
			}
		}
		<-gate
		running.Add(-1)
		completed.Add(1)
	}

	// 先投递 2 个占满 worker，再等待它们进入 gate，随后再投递 4 个占满队列，第 7 个应非阻塞返回 false。
	for i := 0; i < 2; i++ {
		require.True(t, dispatcher.Submit(context.Background(), workerFn))
	}
	require.Eventually(t, func() bool { return running.Load() == 2 }, time.Second, 5*time.Millisecond)
	for i := 0; i < 4; i++ {
		require.True(t, dispatcher.Submit(context.Background(), workerFn))
	}
	require.False(t, dispatcher.Submit(context.Background(), workerFn), "队列满时 Submit 应非阻塞拒绝多余任务")

	close(gate)
	require.NoError(t, dispatcher.Drain(context.Background()))
	require.EqualValues(t, 6, completed.Load(), "Drain 必须等待所有已入队与在途任务完成")
	require.LessOrEqual(t, maxRunning.Load(), int32(2), "最大并发度不得突破有界 worker 数")
	require.False(t, dispatcher.Submit(context.Background(), workerFn), "Drain 后不应接收新任务")
}

// TestCompensatePendingRefundNotifications_PerfBE09_PaginationSingleLookupAndDedup 验证退款通知补偿的单次收件人解析、游标分页与时间窗去重。
func TestCompensatePendingRefundNotifications_PerfBE09_PaginationSingleLookupAndDedup(t *testing.T) {
	svc, resolver, desk := unitReviewServiceWithNotifier(t, nil)

	const totalPending = 125
	baseTime := domain.Now().Add(-5 * time.Minute)
	for i := 0; i < totalPending; i++ {
		rfID := snowflake.ID(880000 + i)
		seedSQLitePaidRecharge(t, svc, snowflake.ID(700+i%10), 8, 1000, 1000, 1000, baseTime.Add(-time.Hour), &rfID, "PENDING_REVIEW", baseTime.Add(time.Duration(i)*time.Millisecond), "USER")
	}

	// 1. 首次补偿：>100 条需跨游标分批扫完，但收件人解析 RPC 仅调用 1 次，全部 125 条成功投递。
	require.NoError(t, svc.CompensatePendingRefundNotifications(context.Background()))
	require.Len(t, resolver.calls, 1, "单轮补偿应只查询一次通知收件人列表")
	require.Len(t, desk.sent, totalPending, "跨多页游标分批后应全量投递 125 条")

	// 2. 紧接着再次触发：命中 1 小时时间窗去重，0 次 Desk 推送且 0 次收件人 RPC。
	resolver.calls = nil
	desk.sent = nil
	require.NoError(t, svc.CompensatePendingRefundNotifications(context.Background()))
	require.Empty(t, resolver.calls, "全量命中去重跳过时不应再触发收件人解析 RPC")
	require.Empty(t, desk.sent, "去重窗口内不应重复发送 Desk 通知")

	// 3. 若投递失败一条新单，不写入去重缓存，下一轮恢复后可立即补发。
	newID := snowflake.ID(990001)
	seedSQLitePaidRecharge(t, svc, 799, 8, 1000, 1000, 1000, baseTime.Add(-time.Hour), &newID, "MANUAL_CONFIRM", baseTime.Add(5*time.Second), "ADMIN")
	desk.mu.Lock()
	desk.sendErr = status.Error(codes.Unavailable, "desk busy")
	desk.mu.Unlock()
	require.NoError(t, svc.CompensatePendingRefundNotifications(context.Background()))

	desk.mu.Lock()
	desk.sendErr = nil
	desk.sent = nil
	desk.mu.Unlock()
	resolver.mu.Lock()
	resolver.calls = nil
	resolver.mu.Unlock()
	require.NoError(t, svc.CompensatePendingRefundNotifications(context.Background()))
	require.Len(t, desk.sent, 1)
	require.Equal(t, newID.Int64(), desk.sent[0].GetBizId())
}
