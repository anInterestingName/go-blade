//go:build integration

// Package recharge 验证易支付商户、历史路由和到账事务。
package recharge

import (
	"context"
	"crypto/md5"
	"fmt"
	"net/url"
	"testing"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/stretchr/testify/require"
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

// TestPostgreSQLEpayRecharge 验证新单、停用商户后的回调、到账和退款能力限制。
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
	_, err = first.Refund(ops, &v1.RefundRechargeRequest{RechargeId: result.Order.Id, RequestId: "epay-refund-fixture", Reason: "测试通道能力"})
	assertCode(t, err, xerr.CommerceUnavailable)
}
