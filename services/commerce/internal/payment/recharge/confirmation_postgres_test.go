//go:build integration

// Package recharge 验证支付确认及积分账本恢复的 PostgreSQL 事务。
package recharge

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/services/commerce/internal/asset"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/stretchr/testify/require"
)

// TestPostgreSQLRechargeConfirmation 验证通知、主动查单和重试共用到账事务。
func TestPostgreSQLRechargeConfirmation(t *testing.T) {
	first, second, settings := rechargeFixture(t)
	buyer := userContext(t.Context(), "shop", 707, 8)
	m := enableMerchant(t, buyer, first, "confirmed")
	_, err := first.Configuration.SavePaymentBinding(buyer, &v1.SavePaymentBindingRequest{
		MerchantId: m.Id, Method: channel.WeChat, Enabled: true, Revision: "0",
	})
	require.NoError(t, err)
	pkg, err := first.Configuration.SaveRechargePackage(buyer, &v1.SaveRechargePackageRequest{
		Name: "fixture", AmountFen: "500", Points: "800", Enabled: true, Revision: "0",
	})
	require.NoError(t, err)
	db := first.Configuration.DB
	ctx, system := first.systemSession(t.Context())
	fact := channel.Payment{State: channel.PaymentPaid, TradeNo: "trade-checked-1", MerchantRef: "confirmed",
		AppRef: "fixture", AmountFen: 500, Currency: channel.CNY, PaidAt: domain.Now()}
	adapter := &confirmationFixture{fact: &fact}
	newAdapter := func(m channel.Merchant) (channel.Adapter, error) {
		copy := *adapter
		copy.allowOldSignature = m.Fields["private_key"] == "simulated"
		return &copy, nil
	}
	first.NewAdapter, second.NewAdapter = newAdapter, newAdapter
	input := &v1.CheckoutRechargeRequest{PackageId: pkg.Id, PackageRevision: pkg.Revision,
		Method: channel.WeChat, Terminal: channel.Desktop, RequestId: "checkout-confirmation-1"}
	result, err := first.Checkout(buyer, input)
	require.NoError(t, err)
	orderID := result.Order.Id
	var row orderRow
	require.NoError(t, orderQuery(system).Where("r.id = ?", orderID).Take(&row).Error)
	fact.OrderNo = row.MerchantOrderNo
	notify := &v1.PaymentNotificationRequest{Channel: channel.WeChat, MerchantId: m.Id, Body: []byte("invalid")}
	reply, err := first.Notify(ctx, notify)
	require.NoError(t, err)
	require.EqualValues(t, http.StatusInternalServerError, reply.Status)
	notify.Body = []byte("old-valid")
	fact.AmountFen++
	reply, err = first.Notify(ctx, notify)
	require.NoError(t, err)
	require.EqualValues(t, http.StatusInternalServerError, reply.Status)
	fact.AmountFen--
	fact.MerchantRef = "wrong-merchant"
	reply, err = first.Notify(ctx, notify)
	require.NoError(t, err)
	require.EqualValues(t, http.StatusInternalServerError, reply.Status)
	fact.MerchantRef = "confirmed"
	current, err := first.GetMine(buyer, orderID)
	require.NoError(t, err)
	require.Equal(t, "UNPAID", current.Order.CreditState)

	_, err = first.Configuration.ReplacePaymentCredential(buyer, &v1.ReplacePaymentCredentialRequest{
		Id: m.Id, Revision: m.Revision, CredentialFields: map[string]string{"private_key": "rotated"},
	})
	require.NoError(t, err)
	settings.enabled.Store(false)
	require.NoError(t, db.Exec("UPDATE blade_commerce_asset_account SET status = 2 WHERE tenant_id = 'shop' AND id = ?", row.AccountID).Error)
	require.NoError(t, db.Exec("UPDATE blade_commerce_payment_order SET next_check_at = ? WHERE tenant_id = 'shop' AND id = ?", time.Now().UTC().Add(-time.Minute), row.PaymentID).Error)

	var wg sync.WaitGroup
	var statuses [8]int32
	var errors [8]error
	for i := range statuses {
		wg.Go(func() {
			value, err := second.Notify(ctx, notify)
			errors[i] = err
			statuses[i] = value.GetStatus()
		})
	}
	// 在另一个连接池上同时按最新凭据查单。
	require.NoError(t, first.checkPayment(ctx, system, row.PaymentID))
	wg.Wait()
	for i := range statuses {
		require.NoError(t, errors[i])
		require.EqualValues(t, http.StatusNoContent, statuses[i])
	}
	first.runBatch(ctx)
	current, err = first.GetMine(buyer, orderID)
	require.NoError(t, err)
	require.Equal(t, "PAID", current.Order.PaymentState)
	require.Equal(t, "PENDING", current.Order.CreditState)
	require.Nil(t, current.Instruction)
	var failure string
	require.NoError(t, system.Live("recharge_order").Where("id = ?", row.ID).Pluck("credit_failure_code", &failure).Error)
	require.Equal(t, "ACCOUNT_FROZEN", failure)
	assets := asset.Service{DB: db, Tenant: "shop"}
	balance, err := assets.MyAsset(buyer)
	require.NoError(t, err)
	require.Equal(t, "0", balance.Available)

	require.NoError(t, db.Exec("UPDATE blade_commerce_asset_account SET status = 1 WHERE tenant_id = 'shop' AND id = ?", row.AccountID).Error)
	due := func() {
		require.NoError(t, db.Exec("UPDATE blade_commerce_recharge_order SET next_credit_at = ? WHERE tenant_id = 'shop' AND id = ?", time.Now().UTC().Add(-time.Minute), row.ID).Error)
	}
	due()
	require.NoError(t, db.Exec("ALTER TABLE blade_commerce_asset_entry ADD CONSTRAINT fixture_interrupt CHECK (source_type <> 'RECHARGE')").Error)
	first.runBatch(ctx)
	balance, err = assets.MyAsset(buyer)
	require.NoError(t, err)
	require.Equal(t, "0", balance.Available, "流水写入失败时账户更新必须回滚")
	require.NoError(t, db.Exec("ALTER TABLE blade_commerce_asset_entry DROP CONSTRAINT fixture_interrupt").Error)
	due()
	for range 6 {
		wg.Go(func() { first.runBatch(ctx) })
		wg.Go(func() { second.runBatch(ctx) })
	}
	wg.Wait()
	current, err = second.GetMine(buyer, orderID)
	require.NoError(t, err)
	require.Equal(t, "CREDITED", current.Order.CreditState)
	balance, err = assets.MyAsset(buyer)
	require.NoError(t, err)
	require.Equal(t, "800", balance.Available)
	ledger, err := assets.ListEntries(buyer, &v1.EntryListRequest{SourceType: "RECHARGE"}, true)
	require.NoError(t, err)
	require.Len(t, ledger.Records, 1)
	require.Equal(t, current.Order.CreditEntryId, ledger.Records[0].Id)
	require.Equal(t, orderID, ledger.Records[0].SourceId)
	require.Equal(t, "0", ledger.Records[0].CreateUser)

	settings.enabled.Store(true)
	input.RequestId = "checkout-confirmation-2"
	later, err := first.Checkout(buyer, input)
	require.NoError(t, err)
	row = orderRow{}
	require.NoError(t, orderQuery(system).Where("r.id = ?", later.Order.Id).Take(&row).Error)
	fact.OrderNo = row.MerchantOrderNo
	notify.Body = []byte("new-valid")
	reply, err = first.Notify(ctx, notify)
	require.NoError(t, err)
	require.EqualValues(t, http.StatusInternalServerError, reply.Status, "渠道交易号不可复用")
	require.NoError(t, db.Exec("UPDATE blade_commerce_payment_order SET expires_at = ?, next_check_at = ? WHERE tenant_id = 'shop' AND id = ?",
		time.Now().UTC().Add(-time.Minute), time.Now().UTC().Add(-time.Minute), row.PaymentID).Error)
	fact.State = channel.PaymentPending
	require.NoError(t, second.checkPayment(ctx, system, row.PaymentID))
	later, err = second.GetMine(buyer, later.Order.Id)
	require.NoError(t, err)
	require.Equal(t, "CLOSED", later.Order.PaymentState)
	fact.State, fact.TradeNo = channel.PaymentPaid, "late-payment"
	reply, err = first.Notify(ctx, notify)
	require.NoError(t, err)
	require.EqualValues(t, http.StatusNoContent, reply.Status)
	later, err = second.GetMine(buyer, later.Order.Id)
	require.NoError(t, err)
	require.Equal(t, "PAID", later.Order.PaymentState)
	require.Equal(t, "PENDING", later.Order.CreditState)
}

type confirmationFixture struct {
	channel.Adapter
	fact              *channel.Payment
	allowOldSignature bool
}

// Checkout 模拟渠道预下单的受理。
func (*confirmationFixture) Checkout(context.Context, channel.CheckoutRequest) (channel.Checkout, error) {
	return channel.Checkout{State: channel.PaymentPending, Kind: "QR", Value: "weixin://wxpay/bizpayurl?pr=confirmation"}, nil
}

// QueryPayment 返回可控的原单查询结果。
func (f *confirmationFixture) QueryPayment(context.Context, string) (channel.Payment, error) {
	return *f.fact, nil
}

// ClosePayment 模拟渠道明确关单。
func (*confirmationFixture) ClosePayment(context.Context, string) (channel.PaymentState, error) {
	return channel.PaymentClosed, nil
}

// VerifyPaymentNotice 模拟凭据轮换前后的通知验签结果。
func (f *confirmationFixture) VerifyPaymentNotice(_ context.Context, n channel.Notice) (channel.Payment, error) {
	if f.allowOldSignature && string(n.Body) == "old-valid" || !f.allowOldSignature && string(n.Body) == "new-valid" {
		return *f.fact, nil
	}
	return channel.Payment{}, channel.ErrSignature
}

// AcknowledgePayment 复用实际适配器的响应契约。
func (*confirmationFixture) AcknowledgePayment(persisted bool) channel.Acknowledgement {
	return channel.PaymentAcknowledgement(channel.WeChat, persisted)
}
