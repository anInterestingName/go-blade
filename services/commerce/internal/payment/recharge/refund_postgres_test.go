//go:build integration

// Package recharge 用 PostgreSQL 验证退款并发、冻结恢复和对账隔离。
package recharge

import (
	"context"
	"sync"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/asset"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// TestPostgreSQLRechargeRefund 覆盖复用原退款号、余额不足、未知结果和恢复占用。
func TestPostgreSQLRechargeRefund(t *testing.T) {
	first, second, settings := rechargeFixture(t)
	buyer := userContext(t.Context(), "shop", 711, 8)
	ops := database.WithDataScope(userContext(t.Context(), "shop", 712, 9), database.DataScope{Type: database.DataScopeAll})
	limited := database.WithDataScope(ops, database.DataScope{Type: database.DataScopeDept, DeptID: 9})
	m := enableMerchantWithPolicy(t, ops, first, "original-refund", true, false)
	bind := &v1.SavePaymentBindingRequest{MerchantId: m.Id, Method: channel.WeChat, Enabled: true, Revision: "0"}
	binding, err := first.Configuration.SavePaymentBinding(ops, bind)
	require.NoError(t, err)
	pkg, err := first.Configuration.SaveRechargePackage(ops, &v1.SaveRechargePackageRequest{
		Name: "fixture", AmountFen: "900", Points: "1000", Enabled: true, Revision: "0",
	})
	require.NoError(t, err)
	ctx, session := first.systemSession(t.Context())
	payment := channel.Payment{State: channel.PaymentPaid, TradeNo: "refundable-trade-original", MerchantRef: "original-refund",
		AppRef: "fixture", AmountFen: 900, Currency: channel.CNY, PaidAt: domain.Now()}
	adapter := &refundFixture{confirmationFixture: confirmationFixture{fact: &payment, allowOldSignature: true}, outcome: channel.RefundNotFound}
	factory := func(m channel.Merchant) (channel.Adapter, error) {
		require.Equal(t, "original-refund", m.MerchantRef, "退款必须使用原商户")
		return adapter, nil
	}
	first.NewAdapter, second.NewAdapter = factory, factory
	order, err := first.Checkout(buyer, &v1.CheckoutRechargeRequest{PackageId: pkg.Id, PackageRevision: pkg.Revision,
		Method: channel.WeChat, Terminal: channel.Desktop, RequestId: "checkout-refund-0001"})
	require.NoError(t, err)
	var row orderRow
	require.NoError(t, orderQuery(session).Where("r.id = ?", order.Order.Id).Take(&row).Error)
	payment.OrderNo = row.MerchantOrderNo
	notice := &v1.PaymentNotificationRequest{Channel: channel.WeChat, MerchantId: m.Id, Body: []byte("old-valid")}
	reply, err := first.Notify(ctx, notice)
	require.NoError(t, err)
	require.EqualValues(t, 204, reply.Status)
	require.NoError(t, postCredit(ctx, session, row.ID))
	assets := asset.Service{DB: first.Configuration.DB, Tenant: "shop"}
	adjust := func(delta, key string) {
		_, err := assets.Adjust(ops, &v1.AdjustPointsRequest{OwnerId: "711", AssetType: "POINTS",
			Delta: delta, Reason: "fixture", RequestId: key}, 8)
		require.NoError(t, err)
	}
	available := func(points string) {
		result, err := assets.MyAsset(buyer)
		require.NoError(t, err)
		require.Equal(t, points, result.Available)
	}
	available("1000")
	adjust("-50", "refund-fixture-debit")
	req := &v1.RefundRechargeRequest{RechargeId: order.Order.Id, RequestId: "refund-request-0001", Reason: "买家申请"}
	_, err = first.Refund(limited, req)
	require.ErrorIs(t, err, gorm.ErrRecordNotFound)
	review, err := first.Refund(ops, req)
	require.NoError(t, err)
	require.Equal(t, "NEEDS_REVIEW", review.State)
	require.Equal(t, req.RequestId, review.RequestId)
	require.Equal(t, req.Reason, review.Reason)
	require.Equal(t, "POINTS_INSUFFICIENT", review.FailureCode)
	require.Empty(t, review.HoldEntryId)
	_, err = first.Refund(ops, &v1.RefundRechargeRequest{RechargeId: req.RechargeId, RequestId: req.RequestId, Reason: "不同原因"})
	assertCode(t, err, xerr.CommerceRequestConflict)
	adjust("50", "refund-fixture-restore")
	alt := enableMerchant(t, ops, first, "unused-replacement")
	bind.MerchantId, bind.Revision = alt.Id, binding.Revision
	_, err = first.Configuration.SavePaymentBinding(ops, bind)
	require.NoError(t, err)
	_, err = first.Configuration.SavePaymentMerchant(ops, &v1.SavePaymentMerchantRequest{Id: m.Id, Name: m.Name,
		Channel: m.Channel, MerchantRef: m.MerchantRef, AppRef: m.AppRef, Revision: m.Revision, Enabled: false,
		AllowRefund: m.AllowRefund, AllowUserRefund: m.AllowUserRefund})
	require.NoError(t, err)
	settings.enabled.Store(false)

	var wg sync.WaitGroup
	var results [8]*v1.RechargeRefund
	var errs [8]error
	for i := range results {
		wg.Go(func() {
			svc := first
			if i%2 != 0 {
				svc = second
			}
			results[i], errs[i] = svc.Refund(ops, req)
		})
	}
	wg.Wait()
	for i := range results {
		require.NoError(t, errs[i])
		require.Equal(t, review.Id, results[i].Id)
		require.Equal(t, "1000", results[i].HeldPoints)
	}
	available("0")
	refundID, err := domain.ID(review.Id)
	require.NoError(t, err)
	require.NoError(t, first.processRefund(ctx, session, refundID))
	require.Equal(t, 1, adapter.submissions)
	require.Equal(t, review.MerchantRefundNo, adapter.last.RefundNo)
	require.Equal(t, payment.TradeNo, adapter.last.TradeNo)
	detail, err := first.GetAdmin(ops, order.Order.Id)
	require.NoError(t, err)
	require.Equal(t, "UNKNOWN", detail.Order.RefundState)
	available("0")

	due := func(id snowflake.ID) {
		require.NoError(t, session.Table("payment_refund").Where("id = ?", id).
			UpdateColumn("next_check_at", domain.Now().Add(-time.Second)).Error)
	}
	setFrozen := func(status int) {
		require.NoError(t, session.Live("asset_account").Where("id = ?", row.AccountID).UpdateColumn("status", status).Error)
	}
	due(refundID)
	setFrozen(2)
	adapter.outcome = channel.RefundFailed
	require.Error(t, second.processRefund(ctx, session, refundID))
	detail, err = first.GetAdmin(ops, order.Order.Id)
	require.NoError(t, err)
	require.Equal(t, "RESTORE_PENDING", detail.Order.RefundState)
	available("0")
	setFrozen(1)
	due(refundID)
	require.NoError(t, first.processRefund(ctx, session, refundID))
	require.NoError(t, second.processRefund(ctx, session, refundID))
	detail, err = first.GetAdmin(ops, order.Order.Id)
	require.NoError(t, err)
	require.Equal(t, "FAILED", detail.Order.RefundState)
	require.Len(t, detail.Refunds, 1)
	require.NotEmpty(t, detail.Refunds[0].ReleaseEntryId)
	require.Equal(t, 1, adapter.submissions, "已确认失败只恢复积分")
	available("1000")

	route, err := first.Configuration.ReadMerchantCredential(ctx, session, row.MerchantID, 0)
	require.NoError(t, err)
	clear(route.Fields)
	require.NoError(t, compareBillLine(session, route, channel.BillLine{
		OrderNo: row.MerchantOrderNo, TradeNo: payment.TradeNo, AmountFen: 901,
	}))
	require.NoError(t, compareBillLine(session, route, channel.BillLine{
		OrderNo: "external-only", TradeNo: "external-trade", AmountFen: 123,
	}))
	discrepancies, err := first.ListDiscrepancies(ops, &v1.RechargeDiscrepancyListRequest{State: "OPEN"})
	require.NoError(t, err)
	require.Len(t, discrepancies.Records, 2)
	scoped, err := first.ListDiscrepancies(limited, &v1.RechargeDiscrepancyListRequest{State: "OPEN"})
	require.NoError(t, err)
	require.Len(t, scoped.Records, 1, "部门范围只允许同租户未匹配的商户差异")
	for _, item := range discrepancies.Records {
		if item.RechargeId == "" {
			continue
		}
		request := &v1.ResolveRechargeDiscrepancyRequest{Id: item.Id, Resolution: "已核对订单快照"}
		_, err = second.ResolveDiscrepancy(limited, request)
		require.ErrorIs(t, err, gorm.ErrRecordNotFound)
		resolved, err := second.ResolveDiscrepancy(ops, request)
		require.NoError(t, err)
		require.Equal(t, "RESOLVED", resolved.State)
	}

	req.RequestId = "refund-request-0002"
	retry, err := first.Refund(ops, req)
	require.NoError(t, err)
	nextID, err := domain.ID(retry.Id)
	require.NoError(t, err)
	adapter.outcome = channel.RefundSucceeded
	require.NoError(t, first.processRefund(ctx, session, nextID))
	detail, err = first.GetAdmin(ops, order.Order.Id)
	require.NoError(t, err)
	require.Equal(t, "SUCCEEDED", detail.Order.RefundState)
	require.Equal(t, "CREDITED", detail.Order.CreditState)
	available("0")
}

type refundFixture struct {
	confirmationFixture
	outcome     channel.RefundState
	submissions int
	last        channel.RefundRequest
}

// TestPostgreSQLRechargeRefundBeforeCredit 验证退款锁定待到账订单及失败后恢复到账。
func TestPostgreSQLRechargeRefundBeforeCredit(t *testing.T) {
	s, _, _ := rechargeFixture(t)
	buyer := userContext(t.Context(), "shop", 721, 8)
	ops := database.WithDataScope(userContext(t.Context(), "shop", 722, 9), database.DataScope{Type: database.DataScopeAll})
	m := enableMerchantWithPolicy(t, ops, s, "before-credit", true, false)
	_, err := s.Configuration.SavePaymentBinding(ops, &v1.SavePaymentBindingRequest{
		MerchantId: m.Id, Method: channel.WeChat, Enabled: true, Revision: "0",
	})
	require.NoError(t, err)
	pkg, err := s.Configuration.SaveRechargePackage(ops, &v1.SaveRechargePackageRequest{
		Name: "fixture", AmountFen: "900", Points: "1000", Enabled: true, Revision: "0",
	})
	require.NoError(t, err)
	fact := &channel.Payment{State: channel.PaymentPaid, TradeNo: "before-credit-trade", MerchantRef: "before-credit",
		AppRef: "fixture", AmountFen: 900, Currency: channel.CNY, PaidAt: domain.Now()}
	adapter := &refundFixture{confirmationFixture: confirmationFixture{fact: fact, allowOldSignature: true}, outcome: channel.RefundFailed}
	s.NewAdapter = func(channel.Merchant) (channel.Adapter, error) { return adapter, nil }
	order, err := s.Checkout(buyer, &v1.CheckoutRechargeRequest{
		PackageId: pkg.Id, PackageRevision: pkg.Revision, Method: channel.WeChat, Terminal: channel.Desktop, RequestId: "before-credit-0001",
	})
	require.NoError(t, err)
	ctx, session := s.systemSession(t.Context())
	var row orderRow
	require.NoError(t, orderQuery(session).Where("r.id = ?", order.Order.Id).Take(&row).Error)
	fact.OrderNo = row.MerchantOrderNo
	reply, err := s.Notify(ctx, &v1.PaymentNotificationRequest{Channel: channel.WeChat, MerchantId: m.Id, Body: []byte("old-valid")})
	require.NoError(t, err)
	require.EqualValues(t, 204, reply.Status)
	refund, err := s.Refund(ops, &v1.RefundRechargeRequest{RechargeId: row.ID.String(), RequestId: "before-credit-refund", Reason: "测试待到账"})
	require.NoError(t, err)
	require.Equal(t, "PENDING", refund.State)
	require.Empty(t, refund.HoldEntryId)
	require.NoError(t, postCredit(ctx, session, row.ID))
	view, err := s.GetMine(buyer, row.ID.String())
	require.NoError(t, err)
	require.Equal(t, "REFUND_HELD", view.Order.CreditState)
	id, err := domain.ID(refund.Id)
	require.NoError(t, err)
	require.NoError(t, s.processRefund(ctx, session, id))
	view, err = s.GetMine(buyer, row.ID.String())
	require.NoError(t, err)
	require.Equal(t, "PENDING", view.Order.CreditState)
	require.Equal(t, "FAILED", view.Order.RefundState)
	require.NoError(t, postCredit(ctx, session, row.ID))
	view, err = s.GetMine(buyer, row.ID.String())
	require.NoError(t, err)
	require.Equal(t, "CREDITED", view.Order.CreditState)
}

// QueryRefund 按测试控制的结果核对原退款单。
func (f *refundFixture) QueryRefund(_ context.Context, req channel.RefundRequest) (channel.Refund, error) {
	return channel.Refund{State: f.outcome, OrderNo: req.OrderNo, TradeNo: req.TradeNo, RefundNo: req.RefundNo,
		AmountFen: req.AmountFen, Currency: channel.CNY, RefundedAt: domain.Now()}, nil
}

// Refund 模拟提交原路退款时响应丢失。
func (f *refundFixture) Refund(_ context.Context, req channel.RefundRequest) (channel.Refund, error) {
	f.submissions++
	f.last = req
	return channel.Refund{}, channel.ErrUnknown
}
