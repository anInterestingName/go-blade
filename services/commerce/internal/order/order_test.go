package order

import (
	"context"
	"testing"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/stretchr/testify/require"
)

type stubBalancePayChecker struct {
	allowed bool
	err     error
}

func (s stubBalancePayChecker) BalancePayAllowed(context.Context) (bool, error) {
	if s.err != nil {
		return false, s.err
	}
	return s.allowed, nil
}

// TestRedeem_BalancePayPolicyGuard 验证站内余额开关拦截（48237）、缺省依赖兼容及对直付成交与幂等重放的无影响性。
func TestRedeem_BalancePayPolicyGuard(t *testing.T) {
	svc, db, keys := setupDirectFulfillOrderService(t)
	recID, dpID, _, _, skuID := seedDirectFulfillScenario(t, db, keys, model.DeliveryCard, 500, 1, false, 0, 2000, 3)

	buyerCtx := jwt.WithClaims(
		tenant.WithTenant(context.Background(), "shop"),
		&jwt.BladeClaims{TenantID: "shop", UserID: 701, DeptID: 10},
	)

	// 1. BalancePay 未注入时向后兼容默认放行。
	okOrder, err := svc.Redeem(buyerCtx, &v1.RedeemRequest{
		SkuId:            skuID.String(),
		Quantity:         1,
		SaleRevision:     "2",
		SettlementMethod: model.AssetPoints,
		RequestId:        "redeem-policy-compat-1",
	})
	require.NoError(t, err)
	require.Equal(t, "500", okOrder.Order.TotalPoints)
	require.NotEmpty(t, okOrder.Order.ProductId)
	require.Equal(t, skuID.String(), okOrder.Order.SkuId)

	// 2. BalancePayAllowed=false 时在写事务开启前返回 48237，不产生订单与幂等请求记录。
	svc.BalancePay = stubBalancePayChecker{allowed: false}
	_, err = svc.Redeem(buyerCtx, &v1.RedeemRequest{
		SkuId:            skuID.String(),
		Quantity:         1,
		SaleRevision:     "2",
		SettlementMethod: model.AssetPoints,
		RequestId:        "redeem-policy-block-1",
	})
	var ce *xerr.CodeError
	require.ErrorAs(t, err, &ce)
	require.Equal(t, xerr.CommerceBalancePayDisabled, ce.Code)

	var reqCount int64
	require.NoError(t, db.Table("blade_commerce_request").
		Where("tenant_id = 'shop' AND request_id = ?", "redeem-policy-block-1").
		Count(&reqCount).Error)
	require.Zero(t, reqCount)

	// 3. 关闭余额支付后，已成功订单的幂等重放与直付自动成交（FulfillFromDirectPurchase）均不受影响。
	replayed, err := svc.Redeem(buyerCtx, &v1.RedeemRequest{
		SkuId:            skuID.String(),
		Quantity:         1,
		SaleRevision:     "2",
		SettlementMethod: model.AssetPoints,
		RequestId:        "redeem-policy-compat-1",
	})
	require.NoError(t, err)
	require.Equal(t, okOrder.Order.Id, replayed.Order.Id)

	outcome, err := svc.FulfillDirectPurchase(tenant.WithTenant(context.Background(), "shop"), nil, recID)
	require.NoError(t, err)
	require.True(t, outcome.Completed)
	require.Equal(t, dpID, outcome.DirectID)
	require.NotZero(t, outcome.OrderID)
	require.Equal(t, "直付测试商品", outcome.ProductName)
}
