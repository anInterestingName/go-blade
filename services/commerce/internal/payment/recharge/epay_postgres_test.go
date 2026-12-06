//go:build integration

// Package recharge 验证易支付 V1/V2 商户、历史路由、到账、V1 防重发屏障、人工核实结案与对账全链路。
package recharge

import (
	"context"
	"crypto"
	"crypto/md5"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"fmt"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/asset"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/go-blade/services/commerce/internal/payment/promo"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

type epayCheckoutFixture struct {
	channel.Adapter
	request *channel.CheckoutRequest
}

// Checkout 模拟上游接受建单，其余协议行为由正式适配器提供。
func (f epayCheckoutFixture) Checkout(_ context.Context, req channel.CheckoutRequest) (channel.Checkout, error) {
	*f.request = req
	return channel.Checkout{State: channel.PaymentPending, Kind: "REDIRECT", Value: "https://pay.example.test/checkout"}, nil
}

// TestPostgreSQLEpayRecharge 验证新单、停用商户后的回调、到账和默认关停退款时的商户型拦截。
func TestPostgreSQLEpayRecharge(t *testing.T) {
	first, second, settings := rechargeFixture(t)
	first.Configuration.ValidateCredentials = channel.ValidateCredentials
	second.Configuration.ValidateCredentials = channel.ValidateCredentials
	ctx := userContext(t.Context(), "shop", 501, 8)
	const key = "epay-postgresql-key"
	in := &v1.SavePaymentMerchantRequest{Channel: channel.Epay, MerchantRef: "1001", GatewayUrl: "https://pay.example.test",
		Name: "易支付", Revision: "0", Enabled: true, CredentialFields: map[string]string{"merchant_key": key}}
	merchant, err := first.Configuration.SavePaymentMerchant(ctx, in)
	require.NoError(t, err)
	require.False(t, merchant.AllowRefund)
	require.False(t, merchant.AllowUserRefund)
	_, err = first.Configuration.SavePaymentBinding(ctx, &v1.SavePaymentBindingRequest{
		MerchantId: merchant.Id, Method: channel.Alipay, Enabled: true, Revision: "0",
	})
	require.NoError(t, err)
	pack, err := first.Configuration.SaveRechargePackage(ctx, &v1.SaveRechargePackageRequest{
		Name: "测试充值", AmountFen: "128", Points: "300", Enabled: true, Revision: "0",
	})
	require.NoError(t, err)
	var request channel.CheckoutRequest
	first.NewAdapter = func(m channel.Merchant) (channel.Adapter, error) {
		actual, err := channel.New(m)
		return epayCheckoutFixture{Adapter: actual, request: &request}, err
	}
	result, err := first.Checkout(ctx, &v1.CheckoutRechargeRequest{PackageId: pack.Id, PackageRevision: pack.Revision,
		Method: channel.Alipay, Terminal: channel.Mobile, RequestId: "epay-recharge-fixture"})
	require.NoError(t, err)
	require.Contains(t, request.NotifyURL, "/notify/EPAY/"+merchant.Id)
	require.Contains(t, request.ReturnURL, "recharge_id="+result.Order.Id)
	require.Equal(t, "PENDING", result.Order.PaymentState)
	in.Id, in.Revision, in.Enabled, in.CredentialFields = merchant.Id, merchant.Revision, false, nil
	_, err = first.Configuration.SavePaymentMerchant(ctx, in)
	require.NoError(t, err)
	settings.enabled.Store(false)

	notify := func(method string) *v1.PaymentNotificationRequest {
		values := url.Values{"pid": {"1001"}, "out_trade_no": {request.OrderNo}, "trade_no": {"upstream-fixture"},
			"type": {method}, "money": {"1.28"}, "trade_status": {"TRADE_SUCCESS"}, "sign_type": {"MD5"}}
		canonical := fmt.Sprintf("money=1.28&out_trade_no=%s&pid=1001&trade_no=upstream-fixture&trade_status=TRADE_SUCCESS&type=%s%s",
			request.OrderNo, method, key)
		values.Set("sign", fmt.Sprintf("%x", md5.Sum([]byte(canonical))))
		return &v1.PaymentNotificationRequest{Channel: channel.Epay, MerchantId: merchant.Id,
			ContentType: "application/x-www-form-urlencoded", Body: []byte(values.Encode())}
	}
	reply, err := second.Notify(t.Context(), notify("wxpay"))
	require.NoError(t, err)
	require.Equal(t, "failure", string(reply.Body))
	for range 2 {
		reply, err = second.Notify(t.Context(), notify("alipay"))
		require.NoError(t, err)
		require.Equal(t, "success", string(reply.Body))
	}
	second.runBatch(t.Context())
	current, err := first.GetMine(ctx, result.Order.Id)
	require.NoError(t, err)
	require.Equal(t, "PAID", current.Order.PaymentState)
	require.Equal(t, "CREDITED", current.Order.CreditState)
	ops := database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})
	adminOrder, err := first.GetAdmin(ops, result.Order.Id)
	require.NoError(t, err)
	require.Equal(t, "MERCHANT_DISABLED", adminOrder.RefundBlockReason)
	_, err = first.Refund(ops, &v1.RefundRechargeRequest{RechargeId: result.Order.Id, RequestId: "epay-refund-fixture", Reason: "测试默认关停"})
	assertCode(t, err, xerr.CommerceRefundDisabled)
}

type epayTestAdapter struct {
	channel.Adapter
	mu               sync.Mutex
	refundCalls      int
	queryRefundCalls int
	queryPayCalls    int
	closeCalls       int
	refundFn         func(context.Context, channel.RefundRequest) (channel.Refund, error)
	queryRefundFn    func(context.Context, channel.RefundRequest) (channel.Refund, error)
	queryPayFn       func(context.Context, string) (channel.Payment, error)
	closeFn          func(context.Context, string) (channel.PaymentState, error)
}

func (a *epayTestAdapter) Checkout(_ context.Context, _ channel.CheckoutRequest) (channel.Checkout, error) {
	return channel.Checkout{State: channel.PaymentPending, Kind: "REDIRECT", Value: "https://pay.example.test/checkout"}, nil
}

func (a *epayTestAdapter) Refund(ctx context.Context, req channel.RefundRequest) (channel.Refund, error) {
	a.mu.Lock()
	a.refundCalls++
	fn := a.refundFn
	a.mu.Unlock()
	if fn != nil {
		return fn(ctx, req)
	}
	return channel.Refund{}, channel.ErrUnknown
}

func (a *epayTestAdapter) QueryRefund(ctx context.Context, req channel.RefundRequest) (channel.Refund, error) {
	a.mu.Lock()
	a.queryRefundCalls++
	fn := a.queryRefundFn
	a.mu.Unlock()
	if fn != nil {
		return fn(ctx, req)
	}
	return channel.Refund{}, channel.ErrUnsupported
}

func (a *epayTestAdapter) QueryPayment(ctx context.Context, orderNo string) (channel.Payment, error) {
	a.mu.Lock()
	a.queryPayCalls++
	fn := a.queryPayFn
	a.mu.Unlock()
	if fn != nil {
		return fn(ctx, orderNo)
	}
	return channel.Payment{}, channel.ErrUnknown
}

func (a *epayTestAdapter) ClosePayment(ctx context.Context, orderNo string) (channel.PaymentState, error) {
	a.mu.Lock()
	a.closeCalls++
	fn := a.closeFn
	a.mu.Unlock()
	if fn != nil {
		return fn(ctx, orderNo)
	}
	return a.Adapter.ClosePayment(ctx, orderNo)
}

func (a *epayTestAdapter) counts() (refunds, queryRefunds, queryPays, closes int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.refundCalls, a.queryRefundCalls, a.queryPayCalls, a.closeCalls
}

func generateTestRSA2048(t *testing.T) (*rsa.PrivateKey, string, string) {
	t.Helper()
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	privPEM := string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(priv)}))
	pubDER, err := x509.MarshalPKIXPublicKey(&priv.PublicKey)
	require.NoError(t, err)
	pubPEM := string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: pubDER}))
	return priv, privPEM, pubPEM
}

func signEpayV2Params(t *testing.T, priv *rsa.PrivateKey, params map[string]string) string {
	t.Helper()
	keys := make([]string, 0, len(params))
	for k, v := range params {
		if k == "sign" || k == "sign_type" || v == "" {
			continue
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, k+"="+params[k])
	}
	sum := sha256.Sum256([]byte(strings.Join(parts, "&")))
	sig, err := rsa.SignPKCS1v15(rand.Reader, priv, crypto.SHA256, sum[:])
	require.NoError(t, err)
	return base64.StdEncoding.EncodeToString(sig)
}

// TestPostgreSQLEpayV1RefundBarrierAndManualResolve 验证 V1 退款成功/拒付、At-Most-Once 防重发屏障、
// 崩溃重启保护、MANUAL_CONFIRM 人工结案并发乐观锁、POINTS/CREDIT_PAUSE 双分支、买家脱敏与对账不误报。
func TestPostgreSQLEpayV1RefundBarrierAndManualResolve(t *testing.T) {
	first, second, _ := rechargeFixture(t)
	first.Configuration.ValidateCredentials = channel.ValidateCredentials
	second.Configuration.ValidateCredentials = channel.ValidateCredentials
	notifier := &spyRefundNotifier{}
	first.RefundNotifier = notifier
	second.RefundNotifier = notifier

	buyer := userContext(t.Context(), "shop", 601, 8)
	opsAll := database.WithDataScope(userContext(t.Context(), "shop", 901, 8), database.DataScope{Type: database.DataScopeAll})
	opsDept9 := database.WithDataScope(userContext(t.Context(), "shop", 902, 9), database.DataScope{Type: database.DataScopeDept, DeptID: 9})
	const key = "epay-v1-barrier-secret-key"

	merchant, err := first.Configuration.SavePaymentMerchant(opsAll, &v1.SavePaymentMerchantRequest{
		Channel: channel.Epay, MerchantRef: "1001", GatewayUrl: "https://pay.example.test",
		Name: "易支付V1可退商户", Revision: "0", Enabled: true, AllowRefund: true, AllowUserRefund: true,
		CredentialFields: map[string]string{"merchant_key": key},
	})
	require.NoError(t, err)
	_, err = first.Configuration.SavePaymentBinding(opsAll, &v1.SavePaymentBindingRequest{
		MerchantId: merchant.Id, Method: channel.Alipay, Enabled: true, Revision: "0",
	})
	require.NoError(t, err)
	pack, err := first.Configuration.SaveRechargePackage(opsAll, &v1.SaveRechargePackageRequest{
		Name: "V1退款验证档", AmountFen: "500", Points: "500", Enabled: true, Revision: "0",
	})
	require.NoError(t, err)

	adapter := &epayTestAdapter{}
	installAdapter := func(m channel.Merchant) (channel.Adapter, error) {
		actual, err := channel.New(m)
		if err != nil {
			return nil, err
		}
		adapter.Adapter = actual
		return adapter, nil
	}
	first.NewAdapter = installAdapter
	second.NewAdapter = installAdapter

	assets := asset.Service{DB: first.Configuration.DB, Tenant: "shop"}
	sysCtx, sysSession := first.systemSession(t.Context())

	seedPaidOrder := func(reqID string, credit bool) orderRow {
		t.Helper()
		res, err := first.Checkout(buyer, &v1.CheckoutRechargeRequest{
			PackageId: pack.Id, PackageRevision: pack.Revision,
			Method: channel.Alipay, Terminal: channel.Desktop, RequestId: reqID,
		})
		require.NoError(t, err)
		var row orderRow
		require.NoError(t, orderQuery(sysSession).Where("r.id = ?", res.Order.Id).Take(&row).Error)
		tradeNo := "V1T-" + row.MerchantOrderNo
		values := url.Values{"pid": {"1001"}, "out_trade_no": {row.MerchantOrderNo}, "trade_no": {tradeNo},
			"type": {"alipay"}, "money": {"5.00"}, "trade_status": {"TRADE_SUCCESS"}, "sign_type": {"MD5"}}
		canonical := fmt.Sprintf("money=5.00&out_trade_no=%s&pid=1001&trade_no=%s&trade_status=TRADE_SUCCESS&type=alipay%s",
			row.MerchantOrderNo, tradeNo, key)
		values.Set("sign", fmt.Sprintf("%x", md5.Sum([]byte(canonical))))
		reply, err := first.Notify(t.Context(), &v1.PaymentNotificationRequest{
			Channel: channel.Epay, MerchantId: merchant.Id,
			ContentType: "application/x-www-form-urlencoded", Body: []byte(values.Encode()),
		})
		require.NoError(t, err)
		require.Equal(t, "success", string(reply.Body))
		if credit {
			require.NoError(t, postCredit(sysCtx, sysSession, row.ID))
		}
		require.NoError(t, orderQuery(sysSession).Where("r.id = ?", row.ID).Take(&row).Error)
		return row
	}
	getBalance := func() string {
		t.Helper()
		acc, err := assets.MyAsset(buyer)
		require.NoError(t, err)
		return acc.Available
	}

	// 1. 渠道返回 RefundSucceeded -> SUCCEEDED；对账跳过 QueryRefund 且零差异。
	ordSucc := seedPaidOrder("v1-refund-succ-0001", true)
	require.Equal(t, "500", getBalance())
	adapter.refundFn = func(_ context.Context, req channel.RefundRequest) (channel.Refund, error) {
		return channel.Refund{
			OrderNo: req.OrderNo, TradeNo: req.TradeNo, RefundNo: req.RefundNo,
			AmountFen: req.AmountFen, Currency: channel.CNY, State: channel.RefundSucceeded, RefundedAt: domain.Now(),
		}, nil
	}
	refSucc, err := first.Refund(opsAll, &v1.RefundRechargeRequest{
		RechargeId: ordSucc.ID.String(), RequestId: "v1-ref-req-succ-01", Reason: "V1退款成功验证",
	})
	require.NoError(t, err)
	require.Equal(t, "PENDING", refSucc.State)
	require.Equal(t, "0", getBalance())
	first.runRefundBatch(sysCtx, sysSession)

	admSucc, err := first.GetAdmin(opsAll, ordSucc.ID.String())
	require.NoError(t, err)
	require.Equal(t, "SUCCEEDED", admSucc.Order.RefundState)
	rCalls, qrCalls, _, _ := adapter.counts()
	require.Equal(t, 1, rCalls)
	require.Zero(t, qrCalls)

	// 验证对账在 EPAY 已有 SUCCEEDED 退款时不调用 QueryRefund 且无任何差异。
	adapter.queryPayFn = func(_ context.Context, orderNo string) (channel.Payment, error) {
		return channel.Payment{
			OrderNo: orderNo, TradeNo: "V1T-" + orderNo, MerchantRef: merchant.MerchantRef, AppRef: merchant.AppRef,
			Method: channel.Alipay, AmountFen: 500, Currency: channel.CNY, State: channel.PaymentPaid,
			HasRefund: true, PaidAt: domain.Now(),
		}, nil
	}
	require.NoError(t, first.reconcile(t.Context()))
	_, qrCalls, _, _ = adapter.counts()
	require.Zero(t, qrCalls, "EPAY V1 对账不得调用 QueryRefund")
	var discCnt int64
	require.NoError(t, first.Configuration.DB.Table("blade_commerce_payment_discrepancy").Count(&discCnt).Error)
	require.Zero(t, discCnt)

	// 2. 渠道明确未执行拒付（RefundFailed）-> FAILED + 积分原子恢复。
	ordFail := seedPaidOrder("v1-refund-fail-0001", true)
	require.Equal(t, "500", getBalance())
	adapter.refundFn = func(_ context.Context, req channel.RefundRequest) (channel.Refund, error) {
		return channel.Refund{OrderNo: req.OrderNo, TradeNo: req.TradeNo, RefundNo: req.RefundNo, State: channel.RefundFailed}, nil
	}
	_, err = first.Refund(opsAll, &v1.RefundRechargeRequest{
		RechargeId: ordFail.ID.String(), RequestId: "v1-ref-req-fail-01", Reason: "V1明确拒付验证",
	})
	require.NoError(t, err)
	require.Equal(t, "0", getBalance())
	first.runRefundBatch(sysCtx, sysSession)
	admFail, err := first.GetAdmin(opsAll, ordFail.ID.String())
	require.NoError(t, err)
	require.Equal(t, "FAILED", admFail.Refunds[0].State)
	require.Equal(t, "CHANNEL_DECLINED", admFail.Refunds[0].FailureCode)
	require.NotEmpty(t, admFail.Refunds[0].ReleaseEntryId)
	require.Equal(t, "500", getBalance(), "V1 确定性拒付后必须释放占用积分")

	// 3. V1 At-Most-Once 防重发屏障：Refund 返回 ErrUnknown，只读 QueryPayment 返回 HasRefund=true -> 自动结案 SUCCEEDED，且仅调用 1 次 Refund。
	ordAuto := seedPaidOrder("v1-refund-auto-0001", true)
	require.Equal(t, "1000", getBalance())
	beforeRefundCalls, _, _, _ := adapter.counts()
	adapter.refundFn = func(_ context.Context, _ channel.RefundRequest) (channel.Refund, error) {
		return channel.Refund{}, channel.ErrUnknown
	}
	adapter.queryPayFn = func(_ context.Context, orderNo string) (channel.Payment, error) {
		return channel.Payment{
			OrderNo: orderNo, TradeNo: "V1T-" + orderNo, MerchantRef: merchant.MerchantRef, AppRef: merchant.AppRef,
			Method: channel.Alipay, AmountFen: 500, Currency: channel.CNY, State: channel.PaymentPaid,
			HasRefund: true, PaidAt: domain.Now(),
		}, nil
	}
	_, err = first.Refund(opsAll, &v1.RefundRechargeRequest{
		RechargeId: ordAuto.ID.String(), RequestId: "v1-ref-req-auto-01", Reason: "超时后查单确认已退",
	})
	require.NoError(t, err)
	first.runRefundBatch(sysCtx, sysSession)
	rCalls, _, _, _ = adapter.counts()
	require.Equal(t, beforeRefundCalls+1, rCalls, "V1 超时场景仅允许发送 1 次 Refund")
	admAuto, err := first.GetAdmin(opsAll, ordAuto.ID.String())
	require.NoError(t, err)
	require.Equal(t, "SUCCEEDED", admAuto.Refunds[0].State)
	require.Equal(t, "500", getBalance())

	// 4. V1 买家申请 -> 审核通过 -> 超时且查单 HasRefund=false -> MANUAL_CONFIRM -> 买家脱敏 -> 并发人工结案 CONFIRMED_SUCCEEDED。
	ordManualSucc := seedPaidOrder("v1-manual-succ-0001", true)
	require.Equal(t, "1000", getBalance())
	ticket, err := first.ApplyMyRefund(buyer, &v1.ApplyMyRefundRequest{
		RechargeId: ordManualSucc.ID.String(), RequestId: "v1-user-apply-0001", Reason: "V1买家自助退款",
	})
	require.NoError(t, err)
	require.Equal(t, "PENDING_REVIEW", ticket.State)
	approved, err := first.ApproveRefundReview(opsAll, &v1.ApproveRefundReviewRequest{
		Id: ticket.Id, Revision: ticket.Revision, Note: "允许退款",
	})
	require.NoError(t, err)
	require.Equal(t, "PENDING", approved.State)
	require.Equal(t, "500", getBalance(), "买家申请时已通过 POINTS 占分")

	beforeRefundCalls, _, _, _ = adapter.counts()
	adapter.refundFn = func(_ context.Context, _ channel.RefundRequest) (channel.Refund, error) {
		return channel.Refund{}, channel.ErrUnknown
	}
	adapter.queryPayFn = func(_ context.Context, orderNo string) (channel.Payment, error) {
		return channel.Payment{
			OrderNo: orderNo, TradeNo: "V1T-" + orderNo, MerchantRef: merchant.MerchantRef, AppRef: merchant.AppRef,
			Method: channel.Alipay, AmountFen: 500, Currency: channel.CNY, State: channel.PaymentPaid,
			HasRefund: false, PaidAt: domain.Now(),
		}, nil
	}
	first.runRefundBatch(sysCtx, sysSession)
	// 再次轮询绝不可重复发起 Refund！
	first.runRefundBatch(sysCtx, sysSession)
	second.runRefundBatch(sysCtx, sysSession)
	rCalls, _, _, _ = adapter.counts()
	require.Equal(t, beforeRefundCalls+1, rCalls, "进入 MANUAL_CONFIRM 后反复轮询不得再发 Refund")

	admManual, err := first.GetAdmin(opsAll, ordManualSucc.ID.String())
	require.NoError(t, err)
	require.Equal(t, "MANUAL_CONFIRM", admManual.Refunds[0].State)
	require.Equal(t, "EPAY_MANUAL_CONFIRM_REQUIRED", admManual.Refunds[0].FailureCode)
	require.Equal(t, "500", getBalance(), "MANUAL_CONFIRM 期间必须维持积分占用")
	require.Len(t, notifier.manualPending, 1)

	// 验证买家侧 GetMine & ListMine 对 MANUAL_CONFIRM 脱敏为 PENDING。
	buyerView, err := first.GetMine(buyer, ordManualSucc.ID.String())
	require.NoError(t, err)
	require.Equal(t, "PENDING", buyerView.Order.RefundState)
	require.NotNil(t, buyerView.Order.UserRefundTicket)
	require.Equal(t, "PENDING", buyerView.Order.UserRefundTicket.State)

	// 验证审核队列 state=MANUAL_CONFIRM 筛选与 manual_confirm_count 统计。
	manualList, err := first.ListRefundReviews(opsAll, &v1.RefundReviewListRequest{Current: 1, Size: 20, State: "MANUAL_CONFIRM"})
	require.NoError(t, err)
	require.Equal(t, int64(1), manualList.ManualConfirmCount)
	require.Equal(t, int64(0), manualList.PendingCount)
	require.Len(t, manualList.Records, 1)
	require.Equal(t, ticket.Id, manualList.Records[0].Refund.Id)
	manualRev := manualList.Records[0].Refund.Revision

	// 校验 DataScope 隔离与参数校验。
	_, err = first.ResolveManualRefund(opsDept9, &v1.ResolveManualRefundRequest{
		Id: ticket.Id, Revision: manualRev, Outcome: "CONFIRMED_SUCCEEDED", Note: "越权部门尝试",
	})
	require.ErrorIs(t, err, gorm.ErrRecordNotFound)
	_, err = first.ResolveManualRefund(opsAll, &v1.ResolveManualRefundRequest{
		Id: ticket.Id, Revision: manualRev, Outcome: "CONFIRMED_FAILED", Note: "未退不能填流水号", ChannelRefundNo: "FORBIDDEN-NO",
	})
	assertCode(t, err, xerr.RequestParamError)
	_, err = first.ResolveManualRefund(opsAll, &v1.ResolveManualRefundRequest{
		Id: ticket.Id, Revision: manualRev, Outcome: "CONFIRMED_SUCCEEDED", Note: "   ",
	})
	assertCode(t, err, xerr.RequestParamError)

	// 6 协程并发以相同 revision 抢先人工结案 -> 仅 1 次成功，其余 5 次返回 CommerceRefundAlreadyHandled (48232)。
	var wg sync.WaitGroup
	var winCount atomic.Int32
	var conflictCount atomic.Int32
	errs := make([]error, 6)
	for i := range 6 {
		wg.Go(func() {
			svc := first
			if i%2 == 1 {
				svc = second
			}
			_, callErr := svc.ResolveManualRefund(opsAll, &v1.ResolveManualRefundRequest{
				Id: ticket.Id, Revision: manualRev, Outcome: "CONFIRMED_SUCCEEDED",
				Note: "已核实易支付商户后台确认退款成功", ChannelRefundNo: "EPAY-MAN-001",
			})
			if callErr == nil {
				winCount.Add(1)
				return
			}
			var ce *xerr.CodeError
			if errors.As(callErr, &ce) && ce.Code == xerr.CommerceRefundAlreadyHandled {
				conflictCount.Add(1)
				return
			}
			errs[i] = callErr
		})
	}
	wg.Wait()
	for i, e := range errs {
		require.NoErrorf(t, e, "goroutine %d returned unexpected error", i)
	}
	require.Equal(t, int32(1), winCount.Load(), "并发人工结案仅允许一个请求成功")
	require.Equal(t, int32(5), conflictCount.Load(), "其余并发请求必须返回 CommerceRefundAlreadyHandled")

	resolvedView, err := first.GetAdmin(opsAll, ordManualSucc.ID.String())
	require.NoError(t, err)
	require.Equal(t, "SUCCEEDED", resolvedView.Refunds[0].State)
	require.Equal(t, "EPAY-MAN-001", resolvedView.Refunds[0].ChannelRefundNo)
	require.Equal(t, "901", resolvedView.Refunds[0].ManualResolvedBy)
	require.NotEmpty(t, resolvedView.Refunds[0].ManualResolvedAt)
	require.Equal(t, "已核实易支付商户后台确认退款成功", resolvedView.Refunds[0].ManualResolutionNote)
	require.Equal(t, "500", getBalance())
	require.Contains(t, notifier.manualResolved, ticket.Id+":CONFIRMED_SUCCEEDED")

	// 5. 崩溃重启场景（直接认领 UNKNOWN/CHANNEL_SUBMITTED 行）绝不再发 Refund -> 转 MANUAL_CONFIRM -> CONFIRMED_FAILED 释放 POINTS。
	ordManualFail := seedPaidOrder("v1-manual-fail-0001", true)
	require.Equal(t, "1000", getBalance())
	refCrash, err := first.Refund(opsAll, &v1.RefundRechargeRequest{
		RechargeId: ordManualFail.ID.String(), RequestId: "v1-ref-crash-0001", Reason: "模拟崩溃后认领",
	})
	require.NoError(t, err)
	require.Equal(t, "500", getBalance())
	// 模拟进程在 CAS UNKNOWN(CHANNEL_SUBMITTED) 之后、结果落库之前崩溃，租约到期后重启认领。
	require.NoError(t, first.Configuration.DB.Table("blade_commerce_payment_refund").
		Where("id = ?", refCrash.Id).
		Updates(map[string]any{"state": "UNKNOWN", "failure_code": "CHANNEL_SUBMITTED", "next_check_at": domain.Now().Add(-time.Second)}).Error)

	beforeRefundCalls, _, _, _ = adapter.counts()
	second.runRefundBatch(sysCtx, sysSession)
	rCalls, _, _, _ = adapter.counts()
	require.Equal(t, beforeRefundCalls, rCalls, "崩溃重启认领到 UNKNOWN 时绝不允许再次调用 adapter.Refund")

	admCrash, err := first.GetAdmin(opsAll, ordManualFail.ID.String())
	require.NoError(t, err)
	require.Equal(t, "MANUAL_CONFIRM", admCrash.Refunds[0].State)
	resFail, err := first.ResolveManualRefund(opsAll, &v1.ResolveManualRefundRequest{
		Id: refCrash.Id, Revision: admCrash.Refunds[0].Revision,
		Outcome: "CONFIRMED_FAILED", Note: "易支付后台无该笔退款记录",
	})
	require.NoError(t, err)
	require.Equal(t, "FAILED", resFail.State)
	require.Equal(t, "MANUAL_CONFIRMED_FAILED", resFail.FailureCode)
	require.NotEmpty(t, resFail.ReleaseEntryId)
	require.Equal(t, "901", resFail.ManualResolvedBy)
	require.Equal(t, "1000", getBalance(), "CONFIRMED_FAILED 必须经 REFUND_RELEASE 恢复占用积分")
	require.Contains(t, notifier.manualResolved, refCrash.Id+":CONFIRMED_FAILED")

	// 6. CREDIT_PAUSE 双分支：CONFIRMED_SUCCEEDED -> credit_state=CANCELLED；CONFIRMED_FAILED -> credit_state=PENDING 并成功入账。
	ordPauseSucc := seedPaidOrder("v1-pause-succ-0001", false)
	refPauseSucc, err := first.Refund(opsAll, &v1.RefundRechargeRequest{
		RechargeId: ordPauseSucc.ID.String(), RequestId: "v1-pause-ref-0001", Reason: "未入账退款确认成功",
	})
	require.NoError(t, err)
	require.Equal(t, "CREDIT_PAUSE", refPauseSucc.HoldMode)
	first.runRefundBatch(sysCtx, sysSession)
	admPauseSucc, err := first.GetAdmin(opsAll, ordPauseSucc.ID.String())
	require.NoError(t, err)
	require.Equal(t, "MANUAL_CONFIRM", admPauseSucc.Refunds[0].State)
	_, err = first.ResolveManualRefund(opsAll, &v1.ResolveManualRefundRequest{
		Id: refPauseSucc.Id, Revision: admPauseSucc.Refunds[0].Revision,
		Outcome: "CONFIRMED_SUCCEEDED", Note: "未入账单已确认退款",
	})
	require.NoError(t, err)
	admPauseSucc, err = first.GetAdmin(opsAll, ordPauseSucc.ID.String())
	require.NoError(t, err)
	require.Equal(t, "CANCELLED", admPauseSucc.Order.CreditState)
	require.Equal(t, "1000", getBalance())

	ordPauseFail := seedPaidOrder("v1-pause-fail-0001", false)
	refPauseFail, err := first.Refund(opsAll, &v1.RefundRechargeRequest{
		RechargeId: ordPauseFail.ID.String(), RequestId: "v1-pause-ref-0002", Reason: "未入账退款确认失败",
	})
	require.NoError(t, err)
	require.Equal(t, "CREDIT_PAUSE", refPauseFail.HoldMode)
	first.runRefundBatch(sysCtx, sysSession)
	admPauseFail, err := first.GetAdmin(opsAll, ordPauseFail.ID.String())
	require.NoError(t, err)
	require.Equal(t, "MANUAL_CONFIRM", admPauseFail.Refunds[0].State)
	_, err = first.ResolveManualRefund(opsAll, &v1.ResolveManualRefundRequest{
		Id: refPauseFail.Id, Revision: admPauseFail.Refunds[0].Revision,
		Outcome: "CONFIRMED_FAILED", Note: "未入账单确认未退，恢复入账",
	})
	require.NoError(t, err)
	admPauseFail, err = first.GetAdmin(opsAll, ordPauseFail.ID.String())
	require.NoError(t, err)
	require.Equal(t, "PENDING", admPauseFail.Order.CreditState)
	require.NoError(t, postCredit(sysCtx, sysSession, ordPauseFail.ID))
	require.Equal(t, "1500", getBalance(), "CREDIT_PAUSE 确认未退恢复 PENDING 后应正常完成积分入账")
}

// TestPostgreSQLEpayV2EndToEndAndCloseDegradation 验证 EPAY_V2 真实 RSA2 通知验签、超时查退恢复、
// 正常对账、关单 404 降级后 30m 优惠码释放与关单成功立即关闭全链路。
func TestPostgreSQLEpayV2EndToEndAndCloseDegradation(t *testing.T) {
	first, second, promoSvc, _ := promoRechargeFixture(t)
	first.Configuration.ValidateCredentials = channel.ValidateCredentials
	second.Configuration.ValidateCredentials = channel.ValidateCredentials

	buyer := userContext(t.Context(), "shop", 701, 8)
	ops := database.WithDataScope(userContext(t.Context(), "shop", 901, 8), database.DataScope{Type: database.DataScopeAll})
	sysCtx, sysSession := first.systemSession(t.Context())

	_, merchantPrivPEM, _ := generateTestRSA2048(t)
	platformPriv, _, platformPubPEM := generateTestRSA2048(t)

	merchant, err := first.Configuration.SavePaymentMerchant(ops, &v1.SavePaymentMerchantRequest{
		Channel: channel.EpayV2, MerchantRef: "2001", GatewayUrl: "https://v2.example.test/api/",
		Name: "易支付V2标准商户", Revision: "0", Enabled: true, AllowRefund: true, AllowUserRefund: true,
		CredentialFields: map[string]string{"private_key": merchantPrivPEM, "public_key": platformPubPEM},
	})
	require.NoError(t, err)
	_, err = first.Configuration.SavePaymentBinding(ops, &v1.SavePaymentBindingRequest{
		MerchantId: merchant.Id, Method: channel.Alipay, Enabled: true, Revision: "0",
	})
	require.NoError(t, err)
	pack, err := first.Configuration.SaveRechargePackage(ops, &v1.SaveRechargePackageRequest{
		Name: "V2标准档", AmountFen: "1000", Points: "1000", Enabled: true, Revision: "0",
	})
	require.NoError(t, err)

	var lastCheckoutReq channel.CheckoutRequest
	adapter := &epayTestAdapter{}
	installAdapter := func(m channel.Merchant) (channel.Adapter, error) {
		actual, err := channel.New(m)
		if err != nil {
			return nil, err
		}
		adapter.Adapter = actual
		return epayV2CheckoutWrapper{epayTestAdapter: adapter, lastReq: &lastCheckoutReq}, nil
	}
	first.NewAdapter = installAdapter
	second.NewAdapter = installAdapter

	// 1. 下单 + 真实 channel.New EPAY_V2 RSA2 回调验签 + 积分到账。
	res, err := first.Checkout(buyer, &v1.CheckoutRechargeRequest{
		PackageId: pack.Id, PackageRevision: pack.Revision,
		Method: channel.Alipay, Terminal: channel.Desktop, RequestId: "v2-e2e-checkout-0001",
	})
	require.NoError(t, err)
	require.Contains(t, lastCheckoutReq.NotifyURL, "/notify/EPAY_V2/"+merchant.Id)

	ts := strconv.FormatInt(time.Now().UTC().Unix(), 10)
	noticeMap := map[string]string{
		"pid": "2001", "out_trade_no": lastCheckoutReq.OrderNo, "trade_no": "V2TR-" + lastCheckoutReq.OrderNo,
		"type": "alipay", "money": "10.00", "trade_status": "TRADE_SUCCESS", "timestamp": ts,
	}
	noticeMap["sign"] = signEpayV2Params(t, platformPriv, noticeMap)
	noticeMap["sign_type"] = "RSA"
	form := url.Values{}
	for k, v := range noticeMap {
		form.Set(k, v)
	}
	reply, err := second.Notify(t.Context(), &v1.PaymentNotificationRequest{
		Channel: channel.EpayV2, MerchantId: merchant.Id,
		ContentType: "application/x-www-form-urlencoded", Body: []byte(form.Encode()),
	})
	require.NoError(t, err)
	require.Equal(t, "success", string(reply.Body))
	second.runBatch(t.Context())
	mine, err := first.GetMine(buyer, res.Order.Id)
	require.NoError(t, err)
	require.Equal(t, "PAID", mine.Order.PaymentState)
	require.Equal(t, "CREDITED", mine.Order.CreditState)

	// 2. EPAY_V2 退款：首次 Refund 返回 ErrUnknown，次轮 QueryRefund 按 out_refund_no 查到已退 -> SUCCEEDED（不转 MANUAL_CONFIRM）。
	ref, err := first.Refund(ops, &v1.RefundRechargeRequest{
		RechargeId: res.Order.Id, RequestId: "v2-refund-req-0001", Reason: "V2自动查退验证",
	})
	require.NoError(t, err)
	var queryRound atomic.Int32
	adapter.queryRefundFn = func(_ context.Context, req channel.RefundRequest) (channel.Refund, error) {
		if queryRound.Add(1) == 1 {
			return channel.Refund{OrderNo: req.OrderNo, RefundNo: req.RefundNo, State: channel.RefundNotFound}, nil
		}
		return channel.Refund{
			OrderNo: req.OrderNo, TradeNo: req.TradeNo, RefundNo: req.RefundNo, ChannelNumber: "V2RF-8888",
			AmountFen: req.AmountFen, Currency: channel.CNY, State: channel.RefundSucceeded, RefundedAt: domain.Now(),
		}, nil
	}
	adapter.refundFn = func(_ context.Context, _ channel.RefundRequest) (channel.Refund, error) {
		return channel.Refund{}, channel.ErrUnknown
	}
	// 第一轮：QueryRefund=NotFound -> Refund=ErrUnknown -> UNKNOWN(CHANNEL_UNCONFIRMED)。
	first.runRefundBatch(sysCtx, sysSession)
	admMid, err := first.GetAdmin(ops, res.Order.Id)
	require.NoError(t, err)
	require.Equal(t, "UNKNOWN", admMid.Refunds[0].State)
	// 推进 next_check_at 到期，第二轮：QueryRefund 命中 RefundSucceeded -> SUCCEEDED。
	require.NoError(t, first.Configuration.DB.Table("blade_commerce_payment_refund").
		Where("id = ?", ref.Id).Update("next_check_at", domain.Now().Add(-time.Second)).Error)
	second.runRefundBatch(sysCtx, sysSession)
	admDone, err := first.GetAdmin(ops, res.Order.Id)
	require.NoError(t, err)
	require.Equal(t, "SUCCEEDED", admDone.Refunds[0].State)
	require.Equal(t, "V2RF-8888", admDone.Refunds[0].ChannelRefundNo)

	// 3. EPAY_V2 对账同时执行 QueryPayment 与 QueryRefund 且零差异。
	adapter.queryPayFn = func(_ context.Context, orderNo string) (channel.Payment, error) {
		return channel.Payment{
			OrderNo: orderNo, TradeNo: "V2TR-" + orderNo, MerchantRef: merchant.MerchantRef, AppRef: merchant.AppRef,
			Method: channel.Alipay, AmountFen: 1000, Currency: channel.CNY, State: channel.PaymentPaid,
			HasRefund: true, PaidAt: domain.Now(),
		}, nil
	}
	_, qrBefore, qpBefore, _ := adapter.counts()
	require.NoError(t, first.reconcile(t.Context()))
	_, qrAfter, qpAfter, _ := adapter.counts()
	require.Greater(t, qpAfter, qpBefore)
	require.Greater(t, qrAfter, qrBefore)
	var discCnt int64
	require.NoError(t, first.Configuration.DB.Table("blade_commerce_payment_discrepancy").Count(&discCnt).Error)
	require.Zero(t, discCnt)

	// 4. EPAY_V2 关单降级（404 -> PaymentPending）：CancelMine 返回 48205 冲突，超时 31m 后 worker 释放优惠码为 EPAY_TIMEOUT 且支付单保持 PENDING。
	camp, err := promoSvc.SavePromoCampaign(ops, &v1.SavePromoCampaignRequest{
		Name: "V2可用券", BenefitType: promo.BenefitCashOff, ApplyPricingMode: promo.PricingScopeAll,
		DiscountFen: "200", MinOrderAmountFen: "0", MinPayableFen: "100",
		AllowStackTierBonus: true, AllowEpay: true, TotalQuota: 10, PerUserLimit: 5,
		ValidFrom: "2026-01-01T00:00:00Z", ValidTo: "2028-12-31T23:59:59Z",
	})
	require.NoError(t, err)
	camp, err = promoSvc.SetPromoCampaignState(ops, &v1.SetPromoCampaignStateRequest{
		Id: camp.Id, TargetState: promo.CampaignActive, LockVersion: camp.LockVersion,
	})
	require.NoError(t, err)
	_, err = promoSvc.CreatePromoCodes(ops, &v1.CreatePromoCodesRequest{
		CampaignId: camp.Id, SourceName: "V2批次", CreateMode: promo.CreateModeCustom,
		CustomCode: "V2-SAVE", MaxUses: 10, RequestId: "v2_promo_batch_0001",
	})
	require.NoError(t, err)

	degradedOrder, err := first.Checkout(buyer, &v1.CheckoutRechargeRequest{
		PackageId: pack.Id, PackageRevision: pack.Revision, Method: channel.Alipay, Terminal: channel.Desktop,
		RequestId: "v2-close-degrade-0001", PromoCode: "V2-SAVE", ExpectedAmountFen: "800", ExpectedPoints: "1000",
	})
	require.NoError(t, err)
	var degRow orderRow
	require.NoError(t, orderQuery(sysSession).Where("r.id = ?", degradedOrder.Order.Id).Take(&degRow).Error)
	require.NotNil(t, degRow.PromoUsageID)

	adapter.queryPayFn = func(_ context.Context, orderNo string) (channel.Payment, error) {
		return channel.Payment{OrderNo: orderNo, State: channel.PaymentPending}, nil
	}
	adapter.closeFn = func(_ context.Context, _ string) (channel.PaymentState, error) {
		return channel.PaymentPending, nil // 模拟上游 HTTP 404 降级
	}
	_, err = first.CancelMine(buyer, degradedOrder.Order.Id)
	assertCode(t, err, xerr.CommerceConflict)

	past31m := domain.Now().Add(-31 * time.Minute)
	require.NoError(t, first.Configuration.DB.Table("blade_commerce_recharge_order").
		Where("id = ?", degRow.ID).Update("create_time", past31m).Error)
	require.NoError(t, first.Configuration.DB.Table("blade_commerce_payment_order").
		Where("id = ?", degRow.PaymentID).Updates(map[string]any{
		"expires_at": past31m.Add(15 * time.Minute), "next_check_at": domain.Now().Add(-time.Second),
	}).Error)
	first.runPaymentBatch(sysCtx, sysSession)

	var degPayState string
	var degNextCheck *time.Time
	require.NoError(t, first.Configuration.DB.Table("blade_commerce_payment_order").
		Where("id = ?", degRow.PaymentID).Select("state, next_check_at").Row().Scan(&degPayState, &degNextCheck))
	require.Equal(t, "PENDING", degPayState, "V2 关单降级后支付单保持 PENDING 低频补查")
	require.NotNil(t, degNextCheck)
	var usageState, releaseReason string
	require.NoError(t, first.Configuration.DB.Table("blade_commerce_promo_usage").
		Where("id = ?", *degRow.PromoUsageID).Select("state, release_reason").Row().Scan(&usageState, &releaseReason))
	require.Equal(t, promo.UsageReleased, usageState)
	require.Equal(t, promo.ReleaseReasonEpayTimeout, releaseReason)

	// 5. EPAY_V2 关单成功（PaymentClosed）：超时立即关闭支付单并以 PAYMENT_CLOSED 释放优惠码。
	closableOrder, err := first.Checkout(buyer, &v1.CheckoutRechargeRequest{
		PackageId: pack.Id, PackageRevision: pack.Revision, Method: channel.Alipay, Terminal: channel.Desktop,
		RequestId: "v2-close-ok-0001", PromoCode: "V2-SAVE", ExpectedAmountFen: "800", ExpectedPoints: "1000",
	})
	require.NoError(t, err)
	var clsRow orderRow
	require.NoError(t, orderQuery(sysSession).Where("r.id = ?", closableOrder.Order.Id).Take(&clsRow).Error)
	require.NotNil(t, clsRow.PromoUsageID)
	adapter.closeFn = func(_ context.Context, _ string) (channel.PaymentState, error) {
		return channel.PaymentClosed, nil
	}
	require.NoError(t, first.Configuration.DB.Table("blade_commerce_payment_order").
		Where("id = ?", clsRow.PaymentID).Updates(map[string]any{
		"expires_at": domain.Now().Add(-time.Minute), "next_check_at": domain.Now().Add(-time.Second),
	}).Error)
	first.runPaymentBatch(sysCtx, sysSession)

	var clsPayState string
	var clsNextCheck *time.Time
	require.NoError(t, first.Configuration.DB.Table("blade_commerce_payment_order").
		Where("id = ?", clsRow.PaymentID).Select("state, next_check_at").Row().Scan(&clsPayState, &clsNextCheck))
	require.Equal(t, "CLOSED", clsPayState)
	require.Nil(t, clsNextCheck)
	require.NoError(t, first.Configuration.DB.Table("blade_commerce_promo_usage").
		Where("id = ?", *clsRow.PromoUsageID).Select("state, release_reason").Row().Scan(&usageState, &releaseReason))
	require.Equal(t, promo.UsageReleased, usageState)
	require.Equal(t, promo.ReleaseReasonPaymentClosed, releaseReason)
}

type epayV2CheckoutWrapper struct {
	*epayTestAdapter
	lastReq *channel.CheckoutRequest
}

func (w epayV2CheckoutWrapper) Checkout(_ context.Context, req channel.CheckoutRequest) (channel.Checkout, error) {
	*w.lastReq = req
	return channel.Checkout{State: channel.PaymentPending, Kind: "REDIRECT", Value: "https://v2.example.test/checkout"}, nil
}
