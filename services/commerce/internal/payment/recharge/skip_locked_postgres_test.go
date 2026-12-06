//go:build integration

// Package recharge 在真实 PostgreSQL 上验证支付补查、充值入账与原路退款队列的 FOR UPDATE SKIP LOCKED 并发原子认领。
package recharge

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

type skipLockedChannelAdapter struct {
	channel.Adapter
	mu              sync.Mutex
	merchantRef     string
	appRef          string
	queryDelay      time.Duration
	refundDelay     time.Duration
	queryCounts     map[string]int
	refundCounts    map[string]int
	failRefundNos   map[string]error
	inFlight        atomic.Int32
	maxInFlight     atomic.Int32
	totalQueries    atomic.Int32
	totalRefunds    atomic.Int32
	amountFen       int64
	epayTimeoutMode bool
}

func newSkipLockedChannelAdapter(merchantRef, appRef string, amountFen int64, delay time.Duration) *skipLockedChannelAdapter {
	return &skipLockedChannelAdapter{
		merchantRef:   merchantRef,
		appRef:        appRef,
		queryDelay:    delay,
		refundDelay:   delay,
		queryCounts:   make(map[string]int),
		refundCounts:  make(map[string]int),
		failRefundNos: make(map[string]error),
		amountFen:     amountFen,
	}
}

func (a *skipLockedChannelAdapter) trackInFlight() func() {
	cur := a.inFlight.Add(1)
	for {
		prev := a.maxInFlight.Load()
		if cur <= prev || a.maxInFlight.CompareAndSwap(prev, cur) {
			break
		}
	}
	return func() { a.inFlight.Add(-1) }
}

func (a *skipLockedChannelAdapter) Checkout(_ context.Context, _ channel.CheckoutRequest) (channel.Checkout, error) {
	return channel.Checkout{State: channel.PaymentPending, Kind: "QR", Value: "weixin://wxpay/skip-locked"}, nil
}

func (a *skipLockedChannelAdapter) QueryPayment(_ context.Context, orderNo string) (channel.Payment, error) {
	done := a.trackInFlight()
	defer done()
	if a.queryDelay > 0 {
		time.Sleep(a.queryDelay)
	}
	a.mu.Lock()
	a.queryCounts[orderNo]++
	a.mu.Unlock()
	a.totalQueries.Add(1)
	if a.epayTimeoutMode {
		return channel.Payment{
			OrderNo:     orderNo,
			TradeNo:     "TR-" + orderNo,
			MerchantRef: a.merchantRef,
			AppRef:      a.appRef,
			AmountFen:   a.amountFen,
			Currency:    channel.CNY,
			State:       channel.PaymentPaid,
			HasRefund:   false,
			PaidAt:      domain.Now(),
		}, nil
	}
	return channel.Payment{
		OrderNo:     orderNo,
		TradeNo:     "TR-" + orderNo,
		MerchantRef: a.merchantRef,
		AppRef:      a.appRef,
		AmountFen:   a.amountFen,
		Currency:    channel.CNY,
		State:       channel.PaymentPaid,
		PaidAt:      domain.Now(),
	}, nil
}

func (a *skipLockedChannelAdapter) QueryRefund(_ context.Context, req channel.RefundRequest) (channel.Refund, error) {
	return channel.Refund{
		OrderNo:  req.OrderNo,
		TradeNo:  req.TradeNo,
		RefundNo: req.RefundNo,
		State:    channel.RefundNotFound,
	}, nil
}

func (a *skipLockedChannelAdapter) Refund(_ context.Context, req channel.RefundRequest) (channel.Refund, error) {
	done := a.trackInFlight()
	defer done()
	if a.refundDelay > 0 {
		time.Sleep(a.refundDelay)
	}
	a.mu.Lock()
	a.refundCounts[req.RefundNo]++
	injectedErr := a.failRefundNos[req.RefundNo]
	a.mu.Unlock()
	a.totalRefunds.Add(1)
	if injectedErr != nil {
		return channel.Refund{}, injectedErr
	}
	return channel.Refund{
		OrderNo:       req.OrderNo,
		TradeNo:       req.TradeNo,
		RefundNo:      req.RefundNo,
		ChannelNumber: "CHREF-" + req.RefundNo,
		AmountFen:     req.AmountFen,
		Currency:      channel.CNY,
		State:         channel.RefundSucceeded,
		RefundedAt:    domain.Now(),
	}, nil
}

// TestPostgreSQLRechargeSkipLockedSkipsLockedRows 直接验证支付、入账与退款三条队列在 PG 下通过 FOR UPDATE SKIP LOCKED 零阻塞跳过被锁定队头行。
func TestPostgreSQLRechargeSkipLockedSkipsLockedRows(t *testing.T) {
	first, second, _ := rechargeFixture(t)
	adminCtx := userContext(t.Context(), "shop", 701, 8)
	m := enableMerchantWithPolicy(t, adminCtx, first, "skip-ref", true, true)
	_, err := first.Configuration.SavePaymentBinding(adminCtx, &v1.SavePaymentBindingRequest{
		MerchantId: m.Id, Method: channel.WeChat, Enabled: true, Revision: "0",
	})
	require.NoError(t, err)
	pkg, err := first.Configuration.SaveRechargePackage(adminCtx, &v1.SaveRechargePackageRequest{
		Name: "skip-pkg", AmountFen: "500", Points: "100", Enabled: true, Revision: "0",
	})
	require.NoError(t, err)

	adapter := newSkipLockedChannelAdapter("skip-ref", "fixture", 500, 0)
	factory := func(channel.Merchant) (channel.Adapter, error) { return adapter, nil }
	first.NewAdapter, second.NewAdapter = factory, factory

	db1 := first.Configuration.DB
	sysCtx2, sysSession2 := second.systemSession(t.Context())
	due1 := domain.Now().Add(-2 * time.Minute)
	due2 := domain.Now().Add(-time.Minute)

	// 创建两笔充值单。
	var ordIDs [2]snowflake.ID
	var payIDs [2]snowflake.ID
	for i := range 2 {
		buyerCtx := userContext(t.Context(), "shop", int64(7100+i), 8)
		out, err := first.Checkout(buyerCtx, &v1.CheckoutRechargeRequest{
			PackageId: pkg.Id, PackageRevision: pkg.Revision,
			Method: channel.WeChat, Terminal: channel.Desktop,
			RequestId: fmt.Sprintf("req-skip-lock-pay-%02d", i),
		})
		require.NoError(t, err)
		var row orderRow
		require.NoError(t, orderQuery(sysSession2).Where("r.id = ?", out.Order.Id).Take(&row).Error)
		ordIDs[i] = row.ID
		payIDs[i] = row.PaymentID
	}
	require.NoError(t, db1.Exec("UPDATE blade_commerce_payment_order SET next_check_at = ? WHERE id = ?", due1, payIDs[0]).Error)
	require.NoError(t, db1.Exec("UPDATE blade_commerce_payment_order SET next_check_at = ? WHERE id = ?", due2, payIDs[1]).Error)

	// 1. 支付补查：锁住 payIDs[0]，验证 claimDuePaymentsPG 零阻塞跳过 payIDs[0] 并认领 payIDs[1]。
	txPay := db1.Begin()
	require.NoError(t, txPay.Error)
	defer txPay.Rollback()
	var locked int64
	require.NoError(t, txPay.Raw("SELECT id FROM blade_commerce_payment_order WHERE id = ? FOR UPDATE", payIDs[0]).Scan(&locked).Error)
	require.Equal(t, payIDs[0].Int64(), locked)

	start := time.Now()
	now := domain.Now()
	lease := now.Add(checkLeaseDuration)
	claimedPay, err := claimDuePaymentsPG(second.pollSession(sysCtx2, sysSession2), now, lease)
	require.NoError(t, err)
	require.Equal(t, []snowflake.ID{payIDs[1]}, claimedPay)
	require.Less(t, time.Since(start), 2*time.Second)
	require.NoError(t, txPay.Rollback().Error)

	// 将两笔均置为 PAID + credit_state='PENDING' 测试入账队列跳过锁定行。
	for i := range 2 {
		due := due1
		if i == 1 {
			due = due2
		}
		require.NoError(t, db1.Exec(`UPDATE blade_commerce_payment_order
			SET state = 'PAID', channel_trade_no = ?, paid_at = ?, next_check_at = NULL, checkout_kind = NULL, checkout_value = NULL
			WHERE id = ?`, fmt.Sprintf("TR-SKIP-%d", i), now, payIDs[i]).Error)
		require.NoError(t, db1.Exec(`UPDATE blade_commerce_recharge_order
			SET credit_state = 'PENDING', next_credit_at = ?
			WHERE id = ?`, due, ordIDs[i]).Error)
	}

	// 2. 充值入账：锁住 ordIDs[0]，验证 claimOrCreditNextPG 零阻塞跳过 ordIDs[0] 并完成 ordIDs[1] 入账。
	txCredit := db1.Begin()
	require.NoError(t, txCredit.Error)
	defer txCredit.Rollback()
	require.NoError(t, txCredit.Raw("SELECT id FROM blade_commerce_recharge_order WHERE id = ? FOR UPDATE", ordIDs[0]).Scan(&locked).Error)
	require.Equal(t, ordIDs[0].Int64(), locked)

	start = time.Now()
	creditedID, ok, _, _, err := claimOrCreditNextPG(sysCtx2, sysSession2)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, ordIDs[1], creditedID)
	require.Less(t, time.Since(start), 2*time.Second)
	require.NoError(t, txCredit.Rollback().Error)

	// 3. 原路退款：写入两笔待退单，锁住 ref1，验证 claimDueRefundsPG 零阻塞跳过 ref1 并认领 ref2。
	ref1, ref2 := snowflake.NextID(), snowflake.NextID()
	merchantID, err := domain.ID(m.Id)
	require.NoError(t, err)
	for i, item := range []struct {
		id    snowflake.ID
		payID snowflake.ID
		due   time.Time
	}{{ref1, payIDs[0], due1}, {ref2, payIDs[1], due2}} {
		require.NoError(t, db1.Exec(`INSERT INTO blade_commerce_payment_refund
			(id, payment_id, merchant_id, request_id, reason, merchant_refund_no, state, next_check_at, tenant_id, create_user, create_time, update_user, update_time)
			VALUES (?, ?, ?, ?, 'skip-test', ?, 'PENDING', ?, 'shop', 701, ?, 701, ?)`,
			item.id, item.payID, merchantID, fmt.Sprintf("req-skip-refund-%02d", i), fmt.Sprintf("REFSKIP%02d", i), item.due, now, now).Error)
	}

	txRef := db1.Begin()
	require.NoError(t, txRef.Error)
	defer txRef.Rollback()
	require.NoError(t, txRef.Raw("SELECT id FROM blade_commerce_payment_refund WHERE id = ? FOR UPDATE", ref1).Scan(&locked).Error)
	require.Equal(t, ref1.Int64(), locked)

	start = time.Now()
	now = domain.Now()
	lease = now.Add(checkLeaseDuration)
	claimedRef, err := claimDueRefundsPG(second.pollSession(sysCtx2, sysSession2), now, lease)
	require.NoError(t, err)
	require.Equal(t, []snowflake.ID{ref2}, claimedRef)
	require.Less(t, time.Since(start), 2*time.Second)
	require.NoError(t, txRef.Rollback().Error)
}

// TestPostgreSQLRechargePaymentQueueConcurrentSkipLocked 验证多并发 Worker 在 PG 下均匀无重复查单、无锁内外部调用且严格隔离租户。
func TestPostgreSQLRechargePaymentQueueConcurrentSkipLocked(t *testing.T) {
	first, second, _ := rechargeFixture(t)
	adminCtx := userContext(t.Context(), "shop", 701, 8)
	m := enableMerchantWithPolicy(t, adminCtx, first, "pay-conc", true, true)
	_, err := first.Configuration.SavePaymentBinding(adminCtx, &v1.SavePaymentBindingRequest{
		MerchantId: m.Id, Method: channel.WeChat, Enabled: true, Revision: "0",
	})
	require.NoError(t, err)
	pkg, err := first.Configuration.SaveRechargePackage(adminCtx, &v1.SaveRechargePackageRequest{
		Name: "pay-pkg", AmountFen: "500", Points: "100", Enabled: true, Revision: "0",
	})
	require.NoError(t, err)

	adapter := newSkipLockedChannelAdapter("pay-conc", "fixture", 500, 15*time.Millisecond)
	factory := func(channel.Merchant) (channel.Adapter, error) { return adapter, nil }
	first.NewAdapter, second.NewAdapter = factory, factory

	const (
		totalOrders = 16
		workerCount = 4
	)
	db := first.Configuration.DB
	due := domain.Now().Add(-time.Minute)
	_, sysSession := first.systemSession(t.Context())
	paymentIDs := make([]snowflake.ID, 0, totalOrders)
	orderNos := make([]string, 0, totalOrders)
	for i := range totalOrders {
		buyerCtx := userContext(t.Context(), "shop", int64(8100+i), 8)
		out, err := first.Checkout(buyerCtx, &v1.CheckoutRechargeRequest{
			PackageId: pkg.Id, PackageRevision: pkg.Revision,
			Method: channel.WeChat, Terminal: channel.Desktop,
			RequestId: fmt.Sprintf("req-conc-pay-order-%02d", i),
		})
		require.NoError(t, err)
		var row orderRow
		require.NoError(t, orderQuery(sysSession).Where("r.id = ?", out.Order.Id).Take(&row).Error)
		paymentIDs = append(paymentIDs, row.PaymentID)
		orderNos = append(orderNos, row.MerchantOrderNo)
		require.NoError(t, db.Exec("UPDATE blade_commerce_payment_order SET next_check_at = ? WHERE id = ?",
			due.Add(time.Duration(i)*time.Millisecond), row.PaymentID).Error)
	}
	// 写入异租户支付单，验证 tenant_id 严格隔离。
	otherPayID := snowflake.NextID()
	now := domain.Now()
	require.NoError(t, db.Exec(`INSERT INTO blade_commerce_payment_order
		(id, recharge_id, merchant_id, channel, merchant_revision, credential_version, method, terminal, merchant_order_no, state, expires_at, next_check_at, tenant_id, create_time, update_time)
		VALUES (?, 999901, 999902, 'WECHAT', 1, 1, 'WECHAT', 'DESKTOP', 'OTHERPAY0001', 'PENDING', ?, ?, 'other', ?, ?)`,
		otherPayID, now.Add(time.Hour), due, now, now).Error)

	workerHits := make([]atomic.Int32, workerCount)
	errCh := make(chan error, workerCount)
	startGate := make(chan struct{})
	services := []Service{first, second}

	var wg sync.WaitGroup
	for w := range workerCount {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			svc := services[idx%len(services)]
			<-startGate
			deadline := time.Now().Add(15 * time.Second)
			for time.Now().Before(deadline) {
				callCtx, sess := svc.systemSession(t.Context())
				worked, err := svc.runPaymentBatch(callCtx, sess)
				if err != nil {
					errCh <- err
					return
				}
				if worked {
					workerHits[idx].Add(1)
					continue
				}
				var remaining int64
				if qErr := db.Table("blade_commerce_payment_order").
					Where("id IN ? AND state <> 'PAID'", paymentIDs).Count(&remaining).Error; qErr != nil {
					errCh <- qErr
					return
				}
				if remaining == 0 {
					return
				}
				time.Sleep(5 * time.Millisecond)
			}
		}(w)
	}
	close(startGate)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		require.NoError(t, err)
	}

	var paidCount int64
	require.NoError(t, db.Table("blade_commerce_payment_order").
		Where("id IN ? AND state = 'PAID' AND next_check_at IS NULL", paymentIDs).Count(&paidCount).Error)
	require.Equal(t, int64(totalOrders), paidCount)

	require.Equal(t, int32(totalOrders), adapter.totalQueries.Load(), "每笔支付单应仅发起一次渠道查单，严禁双发")
	adapter.mu.Lock()
	for _, no := range orderNos {
		require.Equal(t, 1, adapter.queryCounts[no], "支付单 %s 发生重复查单", no)
	}
	require.Equal(t, 0, adapter.queryCounts["OTHERPAY0001"], "异租户支付单绝不应被认领")
	adapter.mu.Unlock()

	require.GreaterOrEqual(t, adapter.maxInFlight.Load(), int32(2), "PG 批量认领提交租约后多 Worker 应并行查单")
	activeWorkers := 0
	for i := range workerHits {
		if workerHits[i].Load() > 0 {
			activeWorkers++
		}
	}
	require.GreaterOrEqual(t, activeWorkers, 2, "支付单应由多个并发 Worker 共同处理")

	var otherState string
	require.NoError(t, db.Raw("SELECT state FROM blade_commerce_payment_order WHERE id = ?", otherPayID).Scan(&otherState).Error)
	require.Equal(t, "PENDING", otherState)
}

// TestPostgreSQLRechargeCreditQueueConcurrentSkipLocked 验证多并发 Worker 在 PG 下均匀无重复入账，且冻结账户失败不阻塞同批其他订单。
func TestPostgreSQLRechargeCreditQueueConcurrentSkipLocked(t *testing.T) {
	first, second, _ := rechargeFixture(t)
	adminCtx := userContext(t.Context(), "shop", 701, 8)
	m := enableMerchantWithPolicy(t, adminCtx, first, "cred-conc", true, true)
	_, err := first.Configuration.SavePaymentBinding(adminCtx, &v1.SavePaymentBindingRequest{
		MerchantId: m.Id, Method: channel.WeChat, Enabled: true, Revision: "0",
	})
	require.NoError(t, err)
	pkg, err := first.Configuration.SaveRechargePackage(adminCtx, &v1.SaveRechargePackageRequest{
		Name: "cred-pkg", AmountFen: "500", Points: "100", Enabled: true, Revision: "0",
	})
	require.NoError(t, err)

	adapter := newSkipLockedChannelAdapter("cred-conc", "fixture", 500, 0)
	factory := func(channel.Merchant) (channel.Adapter, error) { return adapter, nil }
	first.NewAdapter, second.NewAdapter = factory, factory

	const (
		totalNormal = 16
		workerCount = 4
	)
	db := first.Configuration.DB
	now := domain.Now()
	due := now.Add(-time.Minute)
	_, sysSession := first.systemSession(t.Context())

	orderIDs := make([]snowflake.ID, 0, totalNormal)
	accountCounts := make(map[snowflake.ID]int64)
	for i := range totalNormal {
		// 4 个买家每人 4 笔，并发覆盖同账户争抢与跨账户并行。
		buyerID := int64(8200 + (i % 4))
		buyerCtx := userContext(t.Context(), "shop", buyerID, 8)
		out, err := first.Checkout(buyerCtx, &v1.CheckoutRechargeRequest{
			PackageId: pkg.Id, PackageRevision: pkg.Revision,
			Method: channel.WeChat, Terminal: channel.Desktop,
			RequestId: fmt.Sprintf("req-conc-credit-%02d", i),
		})
		require.NoError(t, err)
		var row orderRow
		require.NoError(t, orderQuery(sysSession).Where("r.id = ?", out.Order.Id).Take(&row).Error)
		orderIDs = append(orderIDs, row.ID)
		accountCounts[row.AccountID]++
		require.NoError(t, db.Exec(`UPDATE blade_commerce_payment_order
			SET state = 'PAID', channel_trade_no = ?, paid_at = ?, next_check_at = NULL, checkout_kind = NULL, checkout_value = NULL
			WHERE id = ?`, fmt.Sprintf("TR-CRED-%02d", i), now, row.PaymentID).Error)
		require.NoError(t, db.Exec(`UPDATE blade_commerce_recharge_order
			SET credit_state = 'PENDING', next_credit_at = ?
			WHERE id = ?`, due.Add(time.Duration(i)*time.Millisecond), row.ID).Error)
	}

	// 额外准备 1 笔冻结账户订单，验证失败单准确落 ACCOUNT_FROZEN 且不阻塞其余订单。
	frozenBuyerCtx := userContext(t.Context(), "shop", 8299, 8)
	frozenOut, err := first.Checkout(frozenBuyerCtx, &v1.CheckoutRechargeRequest{
		PackageId: pkg.Id, PackageRevision: pkg.Revision,
		Method: channel.WeChat, Terminal: channel.Desktop,
		RequestId: "req-conc-credit-frozen",
	})
	require.NoError(t, err)
	var frozenRow orderRow
	require.NoError(t, orderQuery(sysSession).Where("r.id = ?", frozenOut.Order.Id).Take(&frozenRow).Error)
	require.NoError(t, db.Exec("UPDATE blade_commerce_asset_account SET status = 2 WHERE id = ?", frozenRow.AccountID).Error)
	require.NoError(t, db.Exec(`UPDATE blade_commerce_payment_order
		SET state = 'PAID', channel_trade_no = 'TR-CRED-FROZEN', paid_at = ?, next_check_at = NULL, checkout_kind = NULL, checkout_value = NULL
		WHERE id = ?`, now, frozenRow.PaymentID).Error)
	require.NoError(t, db.Exec(`UPDATE blade_commerce_recharge_order
		SET credit_state = 'PENDING', next_credit_at = ?
		WHERE id = ?`, due.Add(-time.Second), frozenRow.ID).Error)

	workerHits := make([]atomic.Int32, workerCount)
	startGate := make(chan struct{})
	services := []Service{first, second}
	var wg sync.WaitGroup
	for w := range workerCount {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			svc := services[idx%len(services)]
			<-startGate
			deadline := time.Now().Add(15 * time.Second)
			for time.Now().Before(deadline) {
				callCtx, sess := svc.systemSession(t.Context())
				worked, _ := svc.runCreditBatch(callCtx, sess)
				if worked {
					workerHits[idx].Add(1)
					continue
				}
				var remaining int64
				_ = db.Table("blade_commerce_recharge_order").
					Where("id IN ? AND credit_state <> 'CREDITED'", orderIDs).Count(&remaining).Error
				if remaining == 0 {
					return
				}
				time.Sleep(5 * time.Millisecond)
			}
		}(w)
	}
	close(startGate)
	wg.Wait()

	var creditedCount int64
	require.NoError(t, db.Table("blade_commerce_recharge_order").
		Where("id IN ? AND credit_state = 'CREDITED' AND next_credit_at IS NULL AND credit_entry_id IS NOT NULL", orderIDs).
		Count(&creditedCount).Error)
	require.Equal(t, int64(totalNormal), creditedCount)

	var entryCount int64
	require.NoError(t, db.Table("blade_commerce_asset_entry").
		Where("tenant_id = 'shop' AND source_type = 'RECHARGE' AND source_id IN ?", orderIDs).
		Count(&entryCount).Error)
	require.Equal(t, int64(totalNormal), entryCount, "每笔充值单应精准写入一条账本流水，绝无双发入账")

	for accID, n := range accountCounts {
		var available int64
		require.NoError(t, db.Raw("SELECT available FROM blade_commerce_asset_account WHERE id = ?", accID).Scan(&available).Error)
		require.Equal(t, n*100, available, "账户 %s 积分余额不匹配", accID.String())
	}

	// 验证冻结账户单已推迟重试并标记 ACCOUNT_FROZEN。
	var frozenCheck struct {
		CreditState       string
		CreditFailureCode string
		NextCreditAt      *time.Time
	}
	require.NoError(t, db.Table("blade_commerce_recharge_order").
		Select("credit_state, credit_failure_code, next_credit_at").
		Where("id = ?", frozenRow.ID).Take(&frozenCheck).Error)
	require.Equal(t, "PENDING", frozenCheck.CreditState)
	require.Equal(t, "ACCOUNT_FROZEN", frozenCheck.CreditFailureCode)
	require.NotNil(t, frozenCheck.NextCreditAt)
	require.True(t, frozenCheck.NextCreditAt.After(now))
}

// TestPostgreSQLRechargeRefundQueueConcurrentSkipLocked 验证多并发 Worker 在 PG 下均匀无重复退款，并严格保持易支付 V1 At-Most-Once 防重发屏障。
func TestPostgreSQLRechargeRefundQueueConcurrentSkipLocked(t *testing.T) {
	first, second, _ := rechargeFixture(t)
	adminCtx := userContext(t.Context(), "shop", 701, 8)

	wxMerchant := enableMerchantWithPolicy(t, adminCtx, first, "ref-conc-wx", true, true)
	_, err := first.Configuration.SavePaymentBinding(adminCtx, &v1.SavePaymentBindingRequest{
		MerchantId: wxMerchant.Id, Method: channel.WeChat, Enabled: true, Revision: "0",
	})
	require.NoError(t, err)

	// 创建易支付 V1 商户，验证不支持独立退款查询渠道的 UNKNOWN(CHANNEL_SUBMITTED) 防重发屏障。
	epayReq := &v1.SavePaymentMerchantRequest{
		Channel: channel.Epay, Name: "epay-v1-conc", MerchantRef: "epay-pid-1", AppRef: "epay-app",
		GatewayUrl: "https://epay.example.test", AllowRefund: true, AllowUserRefund: true, Revision: "0",
	}
	epayMerchant, err := first.Configuration.SavePaymentMerchant(adminCtx, epayReq)
	require.NoError(t, err)
	epayMerchant, err = first.Configuration.ReplacePaymentCredential(adminCtx, &v1.ReplacePaymentCredentialRequest{
		Id: epayMerchant.Id, Revision: epayMerchant.Revision, CredentialFields: map[string]string{"md5_key": "epay-secret"},
	})
	require.NoError(t, err)
	epayReq.Id, epayReq.Revision, epayReq.Enabled = epayMerchant.Id, epayMerchant.Revision, true
	epayMerchant, err = first.Configuration.SavePaymentMerchant(adminCtx, epayReq)
	require.NoError(t, err)

	pkg, err := first.Configuration.SaveRechargePackage(adminCtx, &v1.SaveRechargePackageRequest{
		Name: "ref-pkg", AmountFen: "500", Points: "100", Enabled: true, Revision: "0",
	})
	require.NoError(t, err)

	wxAdapter := newSkipLockedChannelAdapter("ref-conc-wx", "fixture", 500, 15*time.Millisecond)
	epayAdapter := newSkipLockedChannelAdapter("epay-pid-1", "epay-app", 500, 10*time.Millisecond)
	epayAdapter.epayTimeoutMode = true
	epayTimeoutRefundNo := "REFEPAYTIMEOUT01"
	epayAdapter.failRefundNos[epayTimeoutRefundNo] = channel.ErrUnknown

	factory := func(m channel.Merchant) (channel.Adapter, error) {
		if m.Provider == channel.Epay {
			return epayAdapter, nil
		}
		return wxAdapter, nil
	}
	first.NewAdapter, second.NewAdapter = factory, factory

	const (
		totalWX     = 12
		workerCount = 4
	)
	db := first.Configuration.DB
	now := domain.Now()
	due := now.Add(-time.Minute)
	_, sysSession := first.systemSession(t.Context())
	wxMerchantID, err := domain.ID(wxMerchant.Id)
	require.NoError(t, err)
	epayMerchantID, err := domain.ID(epayMerchant.Id)
	require.NoError(t, err)

	wxRefundIDs := make([]snowflake.ID, 0, totalWX)
	wxRefundNos := make([]string, 0, totalWX)
	for i := range totalWX {
		buyerCtx := userContext(t.Context(), "shop", int64(8300+i), 8)
		out, err := first.Checkout(buyerCtx, &v1.CheckoutRechargeRequest{
			PackageId: pkg.Id, PackageRevision: pkg.Revision,
			Method: channel.WeChat, Terminal: channel.Desktop,
			RequestId: fmt.Sprintf("req-conc-ref-wx-%02d", i),
		})
		require.NoError(t, err)
		var row orderRow
		require.NoError(t, orderQuery(sysSession).Where("r.id = ?", out.Order.Id).Take(&row).Error)
		require.NoError(t, db.Exec(`UPDATE blade_commerce_payment_order
			SET state = 'PAID', channel_trade_no = ?, paid_at = ?, next_check_at = NULL, checkout_kind = NULL, checkout_value = NULL
			WHERE id = ?`, fmt.Sprintf("TR-REF-WX-%02d", i), now, row.PaymentID).Error)
		require.NoError(t, db.Exec(`UPDATE blade_commerce_recharge_order
			SET credit_state = 'REFUND_HELD', next_credit_at = NULL
			WHERE id = ?`, row.ID).Error)

		refID := snowflake.NextID()
		refNo := fmt.Sprintf("REFCONCWX%02d", i)
		wxRefundIDs = append(wxRefundIDs, refID)
		wxRefundNos = append(wxRefundNos, refNo)
		require.NoError(t, db.Exec(`INSERT INTO blade_commerce_payment_refund
			(id, payment_id, merchant_id, request_id, reason, merchant_refund_no, state, next_check_at, tenant_id, create_user, create_time, update_user, update_time)
			VALUES (?, ?, ?, ?, 'conc-refund', ?, 'PENDING', ?, 'shop', 701, ?, 701, ?)`,
			refID, row.PaymentID, wxMerchantID, fmt.Sprintf("req-ref-wx-item-%02d", i), refNo, due.Add(time.Duration(i)*time.Millisecond), now, now).Error)
	}

	// 插入 1 笔易支付 V1 待退单，验证并发认领下严格仅发 1 次 Refund 并经 UNKNOWN(CHANNEL_SUBMITTED) 屏障转 MANUAL_CONFIRM。
	epayOrderID, epayPayID, epayRefID := snowflake.NextID(), snowflake.NextID(), snowflake.NextID()
	epayBuyerCtx := userContext(t.Context(), "shop", 8399, 8)
	epayOut, err := first.Checkout(epayBuyerCtx, &v1.CheckoutRechargeRequest{
		PackageId: pkg.Id, PackageRevision: pkg.Revision,
		Method: channel.WeChat, Terminal: channel.Desktop,
		RequestId: "req-conc-ref-epay-seed",
	})
	require.NoError(t, err)
	var epaySeed orderRow
	require.NoError(t, orderQuery(sysSession).Where("r.id = ?", epayOut.Order.Id).Take(&epaySeed).Error)
	epayOrderID = epaySeed.ID
	epayPayID = epaySeed.PaymentID
	require.NoError(t, db.Exec(`UPDATE blade_commerce_payment_order
		SET merchant_id = ?, channel = 'EPAY', state = 'PAID', channel_trade_no = 'TR-REF-EPAY-01', paid_at = ?, next_check_at = NULL, checkout_kind = NULL, checkout_value = NULL
		WHERE id = ?`, epayMerchantID, now, epayPayID).Error)
	require.NoError(t, db.Exec(`UPDATE blade_commerce_recharge_order
		SET credit_state = 'REFUND_HELD', next_credit_at = NULL
		WHERE id = ?`, epayOrderID).Error)
	require.NoError(t, db.Exec(`INSERT INTO blade_commerce_payment_refund
		(id, payment_id, merchant_id, request_id, reason, merchant_refund_no, state, next_check_at, tenant_id, create_user, create_time, update_user, update_time)
		VALUES (?, ?, ?, 'req-ref-epay-v1-01', 'epay-timeout', ?, 'PENDING', ?, 'shop', 701, ?, 701, ?)`,
		epayRefID, epayPayID, epayMerchantID, epayTimeoutRefundNo, due, now, now).Error)

	workerHits := make([]atomic.Int32, workerCount)
	errCh := make(chan error, workerCount)
	startGate := make(chan struct{})
	services := []Service{first, second}
	allCheckIDs := append(append([]snowflake.ID(nil), wxRefundIDs...), epayRefID)

	var wg sync.WaitGroup
	for w := range workerCount {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			svc := services[idx%len(services)]
			<-startGate
			deadline := time.Now().Add(15 * time.Second)
			for time.Now().Before(deadline) {
				callCtx, sess := svc.systemSession(t.Context())
				worked, err := svc.runRefundBatch(callCtx, sess)
				if err != nil {
					errCh <- err
					return
				}
				if worked {
					workerHits[idx].Add(1)
					continue
				}
				var remaining int64
				if qErr := db.Table("blade_commerce_payment_refund").
					Where("id IN ? AND state IN ('PENDING','UNKNOWN','RESTORE_PENDING')", allCheckIDs).
					Count(&remaining).Error; qErr != nil {
					errCh <- qErr
					return
				}
				if remaining == 0 {
					return
				}
				time.Sleep(5 * time.Millisecond)
			}
		}(w)
	}
	close(startGate)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		require.NoError(t, err)
	}

	var succeededWX int64
	require.NoError(t, db.Table("blade_commerce_payment_refund").
		Where("id IN ? AND state = 'SUCCEEDED' AND next_check_at IS NULL", wxRefundIDs).
		Count(&succeededWX).Error)
	require.Equal(t, int64(totalWX), succeededWX)

	require.Equal(t, int32(totalWX), wxAdapter.totalRefunds.Load(), "每笔微信退款应严格仅调用一次 Refund，严禁双发")
	wxAdapter.mu.Lock()
	for _, no := range wxRefundNos {
		require.Equal(t, 1, wxAdapter.refundCounts[no], "退款单 %s 发生重复发起", no)
	}
	wxAdapter.mu.Unlock()
	require.GreaterOrEqual(t, wxAdapter.maxInFlight.Load(), int32(2), "退款并发认领后应在锁外并行调用渠道")

	// 强断言易支付 V1 防重发屏障：仅发起 1 次 Refund 并稳定转入 MANUAL_CONFIRM。
	var epayFinal struct {
		State       string
		FailureCode string
		NextCheckAt *time.Time
	}
	require.NoError(t, db.Table("blade_commerce_payment_refund").
		Select("state, failure_code, next_check_at").
		Where("id = ?", epayRefID).Take(&epayFinal).Error)
	require.Equal(t, "MANUAL_CONFIRM", epayFinal.State)
	require.Equal(t, "EPAY_MANUAL_CONFIRM_REQUIRED", epayFinal.FailureCode)
	require.Nil(t, epayFinal.NextCheckAt)
	require.Equal(t, int32(1), epayAdapter.totalRefunds.Load(), "易支付 V1 必须严格遵守 At-Most-Once，绝不重发 Refund")

	// 再次执行一轮 runRefundBatch，确认无任何新退款调用。
	callCtx, sess := first.systemSession(t.Context())
	worked, err := first.runRefundBatch(callCtx, sess)
	require.NoError(t, err)
	require.False(t, worked)
	require.Equal(t, int32(1), epayAdapter.totalRefunds.Load())

	// 确保无未使用变量编译告警。
	var _ *gorm.DB = db
}
