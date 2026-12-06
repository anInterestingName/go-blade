//go:build integration

// Package recharge 用独立 PostgreSQL 覆盖充值优惠码下单预占、并发抢占、防漂移、主动取消、超时释放、迟到实收与退款全链路。
package recharge

import (
	"context"
	"crypto/md5"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/asset"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/go-blade/services/commerce/internal/payment/configuration"
	"github.com/go-blade/services/commerce/internal/payment/promo"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

type promoSettingsFixture struct {
	configuration.SettingsClient
	rechargeEnabled atomic.Bool
	promoEnabled    atomic.Bool
}

func (f *promoSettingsFixture) GetBool(_ context.Context, def settings.Definition, _ settings.ReadMode) (settings.BoolResult, error) {
	switch def.Key {
	case v1.PromoRechargeEnabled.Key:
		return settings.BoolResult{Value: f.promoEnabled.Load()}, nil
	default:
		return settings.BoolResult{Value: f.rechargeEnabled.Load()}, nil
	}
}

func promoRechargeFixture(t *testing.T) (Service, Service, promo.Service, *promoSettingsFixture) {
	t.Helper()
	first, second, _ := rechargeFixture(t)
	sf := &promoSettingsFixture{}
	sf.rechargeEnabled.Store(true)
	sf.promoEnabled.Store(true)
	first.Configuration.Settings = sf
	second.Configuration.Settings = sf
	promoSvc := promo.Service{
		DB:       first.Configuration.DB,
		Tenant:   first.Configuration.Tenant,
		Settings: sf,
		Config:   first.Configuration,
	}
	return first, second, promoSvc, sf
}

type promoChannelAdapter struct {
	mu           sync.Mutex
	factByOrder  map[string]channel.Payment
	closeState   channel.PaymentState
	closeCalls   int
	queryCalls   int
	lastCheckout channel.CheckoutRequest
	lastRefund   channel.RefundRequest
	refundState  channel.RefundState
	refundCalls  int
}

func newPromoChannelAdapter() *promoChannelAdapter {
	return &promoChannelAdapter{
		factByOrder: make(map[string]channel.Payment),
		closeState:  channel.PaymentClosed,
		refundState: channel.RefundSucceeded,
	}
}

func (a *promoChannelAdapter) Checkout(_ context.Context, req channel.CheckoutRequest) (channel.Checkout, error) {
	a.mu.Lock()
	a.lastCheckout = req
	a.mu.Unlock()
	return channel.Checkout{
		State: channel.PaymentPending,
		Kind:  "QR",
		Value: "weixin://wxpay/bizpayurl?pr=" + req.OrderNo,
	}, nil
}

func (a *promoChannelAdapter) QueryPayment(_ context.Context, orderNo string) (channel.Payment, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.queryCalls++
	if fact, ok := a.factByOrder[orderNo]; ok {
		return fact, nil
	}
	return channel.Payment{State: channel.PaymentPending, OrderNo: orderNo}, nil
}

func (a *promoChannelAdapter) ClosePayment(_ context.Context, _ string) (channel.PaymentState, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.closeCalls++
	return a.closeState, nil
}

func (a *promoChannelAdapter) VerifyPaymentNotice(_ context.Context, notice channel.Notice) (channel.Payment, error) {
	orderNo := string(notice.Body)
	a.mu.Lock()
	defer a.mu.Unlock()
	if fact, ok := a.factByOrder[orderNo]; ok {
		return fact, nil
	}
	return channel.Payment{}, channel.ErrSignature
}

func (a *promoChannelAdapter) AcknowledgePayment(persisted bool) channel.Acknowledgement {
	return channel.PaymentAcknowledgement(channel.WeChat, persisted)
}

func (a *promoChannelAdapter) Refund(_ context.Context, req channel.RefundRequest) (channel.Refund, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.refundCalls++
	a.lastRefund = req
	return channel.Refund{
		State:         a.refundState,
		OrderNo:       req.OrderNo,
		TradeNo:       req.TradeNo,
		RefundNo:      req.RefundNo,
		ChannelNumber: "ch-refund-" + req.RefundNo,
		AmountFen:     req.AmountFen,
		Currency:      channel.CNY,
		RefundedAt:    domain.Now(),
	}, nil
}

func (a *promoChannelAdapter) QueryRefund(_ context.Context, req channel.RefundRequest) (channel.Refund, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.lastRefund.RefundNo != req.RefundNo {
		return channel.Refund{
			State:    channel.RefundNotFound,
			OrderNo:  req.OrderNo,
			TradeNo:  req.TradeNo,
			RefundNo: req.RefundNo,
		}, nil
	}
	return channel.Refund{
		State:      a.refundState,
		OrderNo:    req.OrderNo,
		TradeNo:    req.TradeNo,
		RefundNo:   req.RefundNo,
		AmountFen:  req.AmountFen,
		Currency:   channel.CNY,
		RefundedAt: domain.Now(),
	}, nil
}

func (a *promoChannelAdapter) TradeBill(_ context.Context, _ time.Time) ([]byte, error) {
	return nil, nil
}

var promoBatchSeq atomic.Int64

func createActivePromoCode(t *testing.T, ctx context.Context, svc promo.Service, req *v1.SavePromoCampaignRequest, customCode string, maxUses int32) (*v1.PromoCampaign, *v1.PromoCode) {
	t.Helper()
	camp, err := svc.SavePromoCampaign(ctx, req)
	require.NoError(t, err)
	camp, err = svc.SetPromoCampaignState(ctx, &v1.SetPromoCampaignStateRequest{
		Id: camp.Id, LockVersion: camp.LockVersion, TargetState: promo.CampaignActive,
	})
	require.NoError(t, err)
	batch, err := svc.CreatePromoCodes(ctx, &v1.CreatePromoCodesRequest{
		CampaignId: camp.Id,
		SourceName: "集成测试批次",
		CreateMode: promo.CreateModeCustom,
		CustomCode: customCode,
		CodeCount:  1,
		MaxUses:    maxUses,
		RequestId:  fmt.Sprintf("promo-batch-seed-%08d", promoBatchSeq.Add(1)),
	})
	require.NoError(t, err)
	codes, err := svc.ListPromoCodes(ctx, &v1.ListPromoCodesRequest{
		CampaignId: camp.Id, BatchId: batch.Id, Current: 1, Size: 10,
	})
	require.NoError(t, err)
	require.Len(t, codes.Records, 1)
	return camp, codes.Records[0]
}

// TestPostgreSQLPromoCheckoutAllBenefitsAndRefund 验证 4 种优惠玩法端到端下单/实收/入账、开关关闭拦截、全端查询字段补全及退款不退码次数。
func TestPostgreSQLPromoCheckoutAllBenefitsAndRefund(t *testing.T) {
	first, second, promoSvc, sf := promoRechargeFixture(t)
	ops := database.WithDataScope(userContext(t.Context(), "shop", 800, 1), database.DataScope{Type: database.DataScopeAll})

	m := enableMerchantWithPolicy(t, ops, first, "promo-wechat-01", true, false)
	_, err := first.Configuration.SavePaymentBinding(ops, &v1.SavePaymentBindingRequest{
		MerchantId: m.Id, Method: channel.WeChat, Enabled: true, Revision: "0", Sort: 1,
	})
	require.NoError(t, err)

	pkg100, err := first.Configuration.SaveRechargePackage(ops, &v1.SaveRechargePackageRequest{
		Name: "100元档", AmountFen: "10000", Points: "10000", Enabled: true, Revision: "0",
	})
	require.NoError(t, err)
	pkg10, err := first.Configuration.SaveRechargePackage(ops, &v1.SaveRechargePackageRequest{
		Name: "10元档", AmountFen: "1000", Points: "1000", Enabled: true, Revision: "0",
	})
	require.NoError(t, err)
	// 阶梯档位：¥50 (+10%) 用于自定义金额测试叠享与不叠享。
	_, err = first.Configuration.SaveRechargePackage(ops, &v1.SaveRechargePackageRequest{
		Name: "50元阶梯档", AmountFen: "5000", Points: "5500", Enabled: true, Revision: "0",
	})
	require.NoError(t, err)
	policy, err := first.Configuration.SaveCustomRechargePolicy(ops, &v1.SaveCustomRechargePolicyRequest{
		Enabled: true, PointsPerYuan: "100", MinAmountFen: "500", MaxAmountFen: "500000",
		IntegerYuanOnly: true, ApplyTierBonus: true, QuickAmountsFen: []string{"5000"}, Revision: "0",
	})
	require.NoError(t, err)

	adapter := newPromoChannelAdapter()
	factory := func(channel.Merchant) (channel.Adapter, error) { return adapter, nil }
	first.NewAdapter, second.NewAdapter = factory, factory
	now := domain.Now()
	validFrom := now.Add(-time.Hour).Format(time.RFC3339)
	validTo := now.Add(24 * time.Hour).Format(time.RFC3339)

	// 1) CASH_OFF + min_payable_fen 保底封顶（10元档减20元，最低实付100分 -> 实付100分，优惠900分）。
	campCashOff, codeCashOff := createActivePromoCode(t, ops, promoSvc, &v1.SavePromoCampaignRequest{
		Name: "立减封顶活动", BenefitType: promo.BenefitCashOff, ApplyPricingMode: promo.PricingScopeAll,
		DiscountFen: "2000", MinOrderAmountFen: "500", MinPayableFen: "100",
		ValidFrom: validFrom, ValidTo: validTo, TotalQuota: 10, PerUserLimit: 5,
		AllowStackTierBonus: true, AllowEpay: false,
	}, "SAVE-2000", 5)

	// 2) CASH_DISCOUNT（85折 = 8500 bps，封顶 1000 分 -> 10000 分原价应减 1500 分，封顶后减 1000 分，实付 9000 分）。
	_, codeDiscount := createActivePromoCode(t, ops, promoSvc, &v1.SavePromoCampaignRequest{
		Name: "85折封顶活动", BenefitType: promo.BenefitCashDiscount, ApplyPricingMode: promo.PricingScopePackage,
		DiscountBps: 8500, MaxDiscountFen: "1000", MinOrderAmountFen: "1000", MinPayableFen: "100",
		ValidFrom: validFrom, ValidTo: validTo, TotalQuota: 10, PerUserLimit: 5,
		AllowStackTierBonus: true, AllowEpay: false,
	}, "DISC-8500", 5)

	// 3) BONUS_POINTS_FIXED（自定义金额 ¥60 = 6000 分；基础 6000 + 阶梯加赠 600 + 优惠码加赠 888 = 7488）。
	_, codeBonusFixed := createActivePromoCode(t, ops, promoSvc, &v1.SavePromoCampaignRequest{
		Name: "固定赠积分活动", BenefitType: promo.BenefitBonusPointsFixed, ApplyPricingMode: promo.PricingScopeCustom,
		BonusPoints: "888", MinOrderAmountFen: "5000", MinPayableFen: "1",
		ValidFrom: validFrom, ValidTo: validTo, TotalQuota: 10, PerUserLimit: 5,
		AllowStackTierBonus: true, AllowEpay: false,
	}, "PLUS-8888", 5)

	// 4) BONUS_POINTS_PCT 且 AllowStackTierBonus = false（自定义金额 ¥60 = 6000 分；不叠享阶梯加赠 -> 基础 6000 + 阶梯 0 + 优惠码 20% = 1200 -> 共 7200）。
	_, codeBonusPct := createActivePromoCode(t, ops, promoSvc, &v1.SavePromoCampaignRequest{
		Name: "比例赠积分不叠享", BenefitType: promo.BenefitBonusPointsPct, ApplyPricingMode: promo.PricingScopeCustom,
		BonusBps: 2000, MaxBonusPoints: "5000", MinOrderAmountFen: "5000", MinPayableFen: "1",
		ValidFrom: validFrom, ValidTo: validTo, TotalQuota: 10, PerUserLimit: 5,
		AllowStackTierBonus: false, AllowEpay: false,
	}, "BPCT-2000", 5)

	sysCtx, sysSession := first.systemSession(t.Context())
	assets := asset.Service{DB: first.Configuration.DB, Tenant: "shop"}

	payAndCredit := func(buyerCtx context.Context, order *v1.RechargeOrder, expectedPaidFen int64, tradeNo string) {
		var row orderRow
		require.NoError(t, orderQuery(sysSession).Where("r.id = ?", order.Id).Take(&row).Error)
		adapter.mu.Lock()
		adapter.factByOrder[row.MerchantOrderNo] = channel.Payment{
			State: channel.PaymentPaid, OrderNo: row.MerchantOrderNo, TradeNo: tradeNo,
			MerchantRef: "promo-wechat-01", AppRef: "fixture", AmountFen: expectedPaidFen, Currency: channel.CNY, PaidAt: domain.Now(),
		}
		adapter.mu.Unlock()
		reply, nErr := first.Notify(sysCtx, &v1.PaymentNotificationRequest{
			Channel: channel.WeChat, MerchantId: m.Id, Body: []byte(row.MerchantOrderNo),
		})
		require.NoError(t, nErr)
		require.EqualValues(t, 204, reply.Status)
		require.NoError(t, postCredit(sysCtx, sysSession, row.ID))
		got, gErr := first.GetMine(buyerCtx, order.Id)
		require.NoError(t, gErr)
		require.Equal(t, "PAID", got.Order.PaymentState)
		require.Equal(t, "CREDITED", got.Order.CreditState)
	}

	// Case 1: CASH_OFF 封顶下单、查询字段核对、开关关闭仍允许幂等重放、新单被 48222 拦截。
	buyer1 := userContext(t.Context(), "shop", 801, 10)
	prev1, err := promoSvc.PreviewRechargePromo(buyer1, &v1.PreviewRechargePromoRequest{
		PromoCode: codeCashOff.DisplayCode, PricingMode: PricingModePackage, PackageId: pkg10.Id, Method: channel.WeChat, ClientIp: "198.51.100.1",
	})
	require.NoError(t, err)
	require.Equal(t, "1000", prev1.OriginalAmountFen)
	require.Equal(t, "900", prev1.DiscountAmountFen)
	require.Equal(t, "100", prev1.PayableAmountFen)
	require.Equal(t, "1000", prev1.FinalPoints)
	require.True(t, prev1.CappedByMinPayable)

	req1 := &v1.CheckoutRechargeRequest{
		PricingMode: PricingModePackage, PackageId: pkg10.Id, PackageRevision: pkg10.Revision,
		Method: channel.WeChat, Terminal: channel.Desktop, RequestId: "promo-case1-cashoff-01",
		PromoCode: "save-2000", ExpectedAmountFen: prev1.PayableAmountFen, ExpectedPoints: prev1.FinalPoints,
	}
	out1, err := first.Checkout(buyer1, req1)
	require.NoError(t, err)
	require.EqualValues(t, 100, adapter.lastCheckout.AmountFen, "渠道建单金额必须为优惠后实付金额")
	require.Equal(t, "100", out1.Order.AmountFen)
	require.Equal(t, "1000", out1.Order.OriginalAmountFen)
	require.Equal(t, "900", out1.Order.DiscountAmountFen)
	require.Equal(t, "1000", out1.Order.Points)
	require.Equal(t, "0", out1.Order.BonusPoints)
	require.Equal(t, "0", out1.Order.PromoBonusPoints)
	require.Equal(t, "SAVE-2000", out1.Order.PromoCode)

	// 关闭优惠码开关：同 request_id 幂等重放仍成功；新下单必须拦截为 48222。
	sf.promoEnabled.Store(false)
	replayed1, err := second.Checkout(buyer1, req1)
	require.NoError(t, err)
	require.Equal(t, out1.Order.Id, replayed1.Order.Id)
	_, err = first.Checkout(buyer1, &v1.CheckoutRechargeRequest{
		PricingMode: PricingModePackage, PackageId: pkg10.Id, PackageRevision: pkg10.Revision,
		Method: channel.WeChat, Terminal: channel.Desktop, RequestId: "promo-case1-disabled-02",
		PromoCode: "SAVE-2000", ExpectedAmountFen: "100", ExpectedPoints: "1000",
	})
	assertCode(t, err, xerr.CommercePromoUnavailable)
	sf.promoEnabled.Store(true)

	payAndCredit(buyer1, out1.Order, 100, "trade-promo-cashoff-1")
	bal1, err := assets.MyAsset(buyer1)
	require.NoError(t, err)
	require.Equal(t, "1000", bal1.Available)

	// 验证管理端 GetAdmin / ListAdmin 与买家端 ListMine 均携带优惠码快照字段。
	admin1, err := first.GetAdmin(ops, out1.Order.Id)
	require.NoError(t, err)
	require.Equal(t, "1000", admin1.Order.OriginalAmountFen)
	require.Equal(t, "900", admin1.Order.DiscountAmountFen)
	require.Equal(t, "SAVE-2000", admin1.Order.PromoCode)
	mineList, err := first.ListMine(buyer1, &v1.RechargeListRequest{})
	require.NoError(t, err)
	require.Len(t, mineList.Records, 1)
	require.Equal(t, "SAVE-2000", mineList.Records[0].PromoCode)

	// Case 2: CASH_DISCOUNT（10000 -> 9000 分，10000 积分）。
	buyer2 := userContext(t.Context(), "shop", 802, 10)
	out2, err := first.Checkout(buyer2, &v1.CheckoutRechargeRequest{
		PricingMode: PricingModePackage, PackageId: pkg100.Id, PackageRevision: pkg100.Revision,
		Method: channel.WeChat, Terminal: channel.Desktop, RequestId: "promo-case2-discount-01",
		PromoCode: codeDiscount.DisplayCode, ExpectedAmountFen: "9000", ExpectedPoints: "10000",
	})
	require.NoError(t, err)
	require.EqualValues(t, 9000, adapter.lastCheckout.AmountFen)
	require.Equal(t, "9000", out2.Order.AmountFen)
	require.Equal(t, "10000", out2.Order.OriginalAmountFen)
	require.Equal(t, "1000", out2.Order.DiscountAmountFen)
	payAndCredit(buyer2, out2.Order, 9000, "trade-promo-discount-2")
	bal2, err := assets.MyAsset(buyer2)
	require.NoError(t, err)
	require.Equal(t, "10000", bal2.Available)

	// Case 3: BONUS_POINTS_FIXED + 叠享阶梯加赠（实付 6000 分，总积分 7488 = 6000 + 600 + 888）。
	buyer3 := userContext(t.Context(), "shop", 803, 10)
	out3, err := first.Checkout(buyer3, &v1.CheckoutRechargeRequest{
		PricingMode: PricingModeCustom, AmountFen: "6000", PolicyRevision: policy.Revision,
		Method: channel.WeChat, Terminal: channel.Desktop, RequestId: "promo-case3-bonusfix-01",
		PromoCode: codeBonusFixed.DisplayCode, ExpectedAmountFen: "6000", ExpectedPoints: "7488",
	})
	require.NoError(t, err)
	require.Equal(t, "6000", out3.Order.AmountFen)
	require.Equal(t, "7488", out3.Order.Points)
	require.Equal(t, "600", out3.Order.BonusPoints)
	require.Equal(t, "888", out3.Order.PromoBonusPoints)
	payAndCredit(buyer3, out3.Order, 6000, "trade-promo-bonusfix-3")
	bal3, err := assets.MyAsset(buyer3)
	require.NoError(t, err)
	require.Equal(t, "7488", bal3.Available)

	// Case 4: BONUS_POINTS_PCT + 不叠享阶梯加赠（实付 6000 分，总积分 7200 = 6000 + 0 + 1200）。
	buyer4 := userContext(t.Context(), "shop", 804, 10)
	out4, err := first.Checkout(buyer4, &v1.CheckoutRechargeRequest{
		PricingMode: PricingModeCustom, AmountFen: "6000", PolicyRevision: policy.Revision,
		Method: channel.WeChat, Terminal: channel.Desktop, RequestId: "promo-case4-bonuspct-01",
		PromoCode: codeBonusPct.DisplayCode, ExpectedAmountFen: "6000", ExpectedPoints: "7200",
	})
	require.NoError(t, err)
	require.Equal(t, "7200", out4.Order.Points)
	require.Equal(t, "0", out4.Order.BonusPoints)
	require.Equal(t, "1200", out4.Order.PromoBonusPoints)
	payAndCredit(buyer4, out4.Order, 6000, "trade-promo-bonuspct-4")
	bal4, err := assets.MyAsset(buyer4)
	require.NoError(t, err)
	require.Equal(t, "7200", bal4.Available)

	// 整笔原路退款验证：
	// (a) Case 1 (CASH_OFF) 退实付 100 分，回收全额 1000 积分，不退回优惠码使用次数！
	ref1, err := first.Refund(ops, &v1.RefundRechargeRequest{
		RechargeId: out1.Order.Id, RequestId: "promo-refund-case1-001", Reason: "立减订单整笔退款",
	})
	require.NoError(t, err)
	require.Equal(t, "100", ref1.AmountFen)
	require.Equal(t, "1000", ref1.HeldPoints)
	ref1ID, err := domain.ID(ref1.Id)
	require.NoError(t, err)
	require.NoError(t, first.processRefund(sysCtx, sysSession, ref1ID))
	require.EqualValues(t, 100, adapter.lastRefund.AmountFen)
	bal1, err = assets.MyAsset(buyer1)
	require.NoError(t, err)
	require.Equal(t, "0", bal1.Available)

	// 核对活动、码计数与 usage 状态均未被退回（仍为 COMMITTED / used_count = 1 / reserved_count = 0）。
	campAfter, err := promoSvc.GetPromoCampaign(ops, &v1.IDRequest{Id: campCashOff.Id})
	require.NoError(t, err)
	require.EqualValues(t, 1, campAfter.UsedCount)
	require.EqualValues(t, 0, campAfter.ReservedCount)
	usages, err := promoSvc.ListPromoUsages(ops, &v1.ListPromoUsagesRequest{CampaignId: campCashOff.Id, Current: 1, Size: 10})
	require.NoError(t, err)
	require.Len(t, usages.Records, 1)
	require.Equal(t, promo.UsageCommitted, usages.Records[0].State)

	// (b) Case 3 (BONUS_POINTS_FIXED) 退实付 6000 分，回收包含阶梯与优惠码加赠在内的全额 7488 积分。
	ref3, err := first.Refund(ops, &v1.RefundRechargeRequest{
		RechargeId: out3.Order.Id, RequestId: "promo-refund-case3-001", Reason: "加赠订单整笔退款",
	})
	require.NoError(t, err)
	require.Equal(t, "6000", ref3.AmountFen)
	require.Equal(t, "7488", ref3.HeldPoints)
	ref3ID, err := domain.ID(ref3.Id)
	require.NoError(t, err)
	require.NoError(t, first.processRefund(sysCtx, sysSession, ref3ID))
	bal3, err = assets.MyAsset(buyer3)
	require.NoError(t, err)
	require.Equal(t, "0", bal3.Available)
}

// TestPostgreSQLPromoConcurrencyAndDriftAndReserveLimit 验证并发抢最后 1 额不超发、单买家双活跃预占拦截、价格漂移 48206 与改参冲突 48211。
func TestPostgreSQLPromoConcurrencyAndDriftAndReserveLimit(t *testing.T) {
	first, second, promoSvc, _ := promoRechargeFixture(t)
	ops := database.WithDataScope(userContext(t.Context(), "shop", 810, 1), database.DataScope{Type: database.DataScopeAll})
	m := enableMerchant(t, ops, first, "promo-race-01")
	_, err := first.Configuration.SavePaymentBinding(ops, &v1.SavePaymentBindingRequest{
		MerchantId: m.Id, Method: channel.WeChat, Enabled: true, Revision: "0",
	})
	require.NoError(t, err)
	pkg, err := first.Configuration.SaveRechargePackage(ops, &v1.SaveRechargePackageRequest{
		Name: "抢购档", AmountFen: "5000", Points: "5000", Enabled: true, Revision: "0",
	})
	require.NoError(t, err)

	adapter := newPromoChannelAdapter()
	factory := func(channel.Merchant) (channel.Adapter, error) { return adapter, nil }
	first.NewAdapter, second.NewAdapter = factory, factory
	now := domain.Now()
	validFrom := now.Add(-time.Hour).Format(time.RFC3339)
	validTo := now.Add(24 * time.Hour).Format(time.RFC3339)

	// 1) 16 个不同买家同时争抢 total_quota = 1, max_uses = 1 的唯一优惠码。
	raceCamp, raceCode := createActivePromoCode(t, ops, promoSvc, &v1.SavePromoCampaignRequest{
		Name: "限量1份活动", BenefitType: promo.BenefitCashOff, ApplyPricingMode: promo.PricingScopePackage,
		DiscountFen: "500", MinOrderAmountFen: "1000", MinPayableFen: "100",
		ValidFrom: validFrom, ValidTo: validTo, TotalQuota: 1, PerUserLimit: 1,
		AllowStackTierBonus: true, AllowEpay: false,
	}, "ONLY-ONE2", 1)

	const racers = 16
	var (
		wg        sync.WaitGroup
		succeeded atomic.Int32
		exhausted atomic.Int32
		winnerID  atomic.Int64
		winnerReq string
		mu        sync.Mutex
	)
	for i := range racers {
		uid := int64(900 + i)
		wg.Go(func() {
			svc := first
			if i%2 == 1 {
				svc = second
			}
			bCtx := userContext(t.Context(), "shop", uid, 10)
			reqID := "race-promo-buyer-" + strconv.Itoa(i) + "-001"
			_, cErr := svc.Checkout(bCtx, &v1.CheckoutRechargeRequest{
				PricingMode: PricingModePackage, PackageId: pkg.Id, PackageRevision: pkg.Revision,
				Method: channel.WeChat, Terminal: channel.Desktop, RequestId: reqID,
				PromoCode: raceCode.DisplayCode, ExpectedAmountFen: "4500", ExpectedPoints: "5000",
			})
			if cErr == nil {
				succeeded.Add(1)
				winnerID.Store(uid)
				mu.Lock()
				winnerReq = reqID
				mu.Unlock()
				return
			}
			var ce *xerr.CodeError
			if errors.As(cErr, &ce) && ce.Code == xerr.CommercePromoExhausted {
				exhausted.Add(1)
			}
		})
	}
	wg.Wait()
	require.EqualValues(t, 1, succeeded.Load(), "并发抢最后 1 额必须恰好 1 人成功")
	require.EqualValues(t, racers-1, exhausted.Load(), "其余并发请求必须全部返回 48225")

	gotRaceCamp, err := promoSvc.GetPromoCampaign(ops, &v1.IDRequest{Id: raceCamp.Id})
	require.NoError(t, err)
	require.EqualValues(t, 1, gotRaceCamp.ReservedCount)
	require.EqualValues(t, 0, gotRaceCamp.UsedCount)

	// 2) 改参冲突 48211：同 request_id 修改优惠码或预期金额必须拦截。
	winnerCtx := userContext(t.Context(), "shop", winnerID.Load(), 10)
	_, err = first.Checkout(winnerCtx, &v1.CheckoutRechargeRequest{
		PricingMode: PricingModePackage, PackageId: pkg.Id, PackageRevision: pkg.Revision,
		Method: channel.WeChat, Terminal: channel.Desktop, RequestId: winnerReq,
		PromoCode: "OTHER-999", ExpectedAmountFen: "4500", ExpectedPoints: "5000",
	})
	assertCode(t, err, xerr.CommerceRequestConflict)
	_, err = first.Checkout(winnerCtx, &v1.CheckoutRechargeRequest{
		PricingMode: PricingModePackage, PackageId: pkg.Id, PackageRevision: pkg.Revision,
		Method: channel.WeChat, Terminal: channel.Desktop, RequestId: winnerReq,
		PromoCode: raceCode.DisplayCode, ExpectedAmountFen: "4400", ExpectedPoints: "5000",
	})
	assertCode(t, err, xerr.CommerceRequestConflict)

	// 3) 单买家双活跃预占拦截 48226：胜出买家持有 1 笔 RESERVED 订单时，使用另一活动优惠码仍被拦截。
	driftCamp, driftCode := createActivePromoCode(t, ops, promoSvc, &v1.SavePromoCampaignRequest{
		Name: "宽松限额活动", BenefitType: promo.BenefitCashOff, ApplyPricingMode: promo.PricingScopePackage,
		DiscountFen: "500", MinOrderAmountFen: "1000", MinPayableFen: "100",
		ValidFrom: validFrom, ValidTo: validTo, TotalQuota: 100, PerUserLimit: 10,
		AllowStackTierBonus: true, AllowEpay: false,
	}, "SECOND-99", 100)

	_, err = first.Checkout(winnerCtx, &v1.CheckoutRechargeRequest{
		PricingMode: PricingModePackage, PackageId: pkg.Id, PackageRevision: pkg.Revision,
		Method: channel.WeChat, Terminal: channel.Desktop, RequestId: "double-reserve-block-01",
		PromoCode: driftCode.DisplayCode, ExpectedAmountFen: "4500", ExpectedPoints: "5000",
	})
	assertCode(t, err, xerr.CommercePromoReserveLimit)

	// 4) 价格/规则漂移防线 48206：预览后活动减免规则发生变更，买家提交旧预期值绝不静默按原价建单。
	freshBuyer := userContext(t.Context(), "shop", 950, 10)
	paused, err := promoSvc.SetPromoCampaignState(ops, &v1.SetPromoCampaignStateRequest{
		Id: driftCamp.Id, LockVersion: driftCamp.LockVersion, TargetState: promo.CampaignPaused,
	})
	require.NoError(t, err)
	edited, err := promoSvc.SavePromoCampaign(ops, &v1.SavePromoCampaignRequest{
		Id: paused.Id, LockVersion: paused.LockVersion,
		Name: "宽松限额活动", BenefitType: promo.BenefitCashOff, ApplyPricingMode: promo.PricingScopePackage,
		DiscountFen: "200", MinOrderAmountFen: "1000", MinPayableFen: "100",
		ValidFrom: validFrom, ValidTo: validTo, TotalQuota: 100, PerUserLimit: 10,
		AllowStackTierBonus: true, AllowEpay: false,
	})
	require.NoError(t, err)
	_, err = promoSvc.SetPromoCampaignState(ops, &v1.SetPromoCampaignStateRequest{
		Id: edited.Id, LockVersion: edited.LockVersion, TargetState: promo.CampaignActive,
	})
	require.NoError(t, err)

	_, err = first.Checkout(freshBuyer, &v1.CheckoutRechargeRequest{
		PricingMode: PricingModePackage, PackageId: pkg.Id, PackageRevision: pkg.Revision,
		Method: channel.WeChat, Terminal: channel.Desktop, RequestId: "drift-guard-check-0001",
		PromoCode: driftCode.DisplayCode, ExpectedAmountFen: "4500", ExpectedPoints: "5000",
	})
	assertCode(t, err, xerr.CommerceSaleChanged)

	// 确认漂移拦截未创建订单、未增加预占。
	freshList, err := first.ListMine(freshBuyer, &v1.RechargeListRequest{})
	require.NoError(t, err)
	require.Equal(t, "0", freshList.Total)
	afterDriftCamp, err := promoSvc.GetPromoCampaign(ops, &v1.IDRequest{Id: driftCamp.Id})
	require.NoError(t, err)
	require.EqualValues(t, 0, afterDriftCamp.ReservedCount)
}

// TestPostgreSQLPromoCancelAndWorkerCloseAndReuse 验证买家主动取消释放后再用、取消遇已实收自动转入账、以及常规渠道超时关单释放预占。
func TestPostgreSQLPromoCancelAndWorkerCloseAndReuse(t *testing.T) {
	first, second, promoSvc, _ := promoRechargeFixture(t)
	ops := database.WithDataScope(userContext(t.Context(), "shop", 820, 1), database.DataScope{Type: database.DataScopeAll})
	m := enableMerchant(t, ops, first, "promo-cancel-01")
	_, err := first.Configuration.SavePaymentBinding(ops, &v1.SavePaymentBindingRequest{
		MerchantId: m.Id, Method: channel.WeChat, Enabled: true, Revision: "0",
	})
	require.NoError(t, err)
	pkg, err := first.Configuration.SaveRechargePackage(ops, &v1.SaveRechargePackageRequest{
		Name: "标准档", AmountFen: "5000", Points: "5000", Enabled: true, Revision: "0",
	})
	require.NoError(t, err)

	adapter := newPromoChannelAdapter()
	factory := func(channel.Merchant) (channel.Adapter, error) { return adapter, nil }
	first.NewAdapter, second.NewAdapter = factory, factory
	now := domain.Now()
	validFrom := now.Add(-time.Hour).Format(time.RFC3339)
	validTo := now.Add(24 * time.Hour).Format(time.RFC3339)

	camp, code := createActivePromoCode(t, ops, promoSvc, &v1.SavePromoCampaignRequest{
		Name: "单次可重用测试", BenefitType: promo.BenefitCashOff, ApplyPricingMode: promo.PricingScopePackage,
		DiscountFen: "500", MinOrderAmountFen: "1000", MinPayableFen: "100",
		ValidFrom: validFrom, ValidTo: validTo, TotalQuota: 1, PerUserLimit: 1,
		AllowStackTierBonus: true, AllowEpay: false,
	}, "REUSE-222", 1)

	buyer := userContext(t.Context(), "shop", 821, 10)
	otherBuyer := userContext(t.Context(), "shop", 822, 10)

	// 1) 下单 -> 跨买家取消被拒 -> 本人取消释放预占 -> 幂等重放取消 -> 立即复用同一码再下单。
	order1, err := first.Checkout(buyer, &v1.CheckoutRechargeRequest{
		PricingMode: PricingModePackage, PackageId: pkg.Id, PackageRevision: pkg.Revision,
		Method: channel.WeChat, Terminal: channel.Desktop, RequestId: "cancel-reuse-order-0001",
		PromoCode: code.DisplayCode, ExpectedAmountFen: "4500", ExpectedPoints: "5000",
	})
	require.NoError(t, err)

	_, err = first.CancelMine(otherBuyer, order1.Order.Id)
	require.ErrorIs(t, err, gorm.ErrRecordNotFound)

	cancelled, err := first.CancelMine(buyer, order1.Order.Id)
	require.NoError(t, err)
	require.Equal(t, "CLOSED", cancelled.PaymentState)
	require.Equal(t, "CANCELLED", cancelled.CreditState)
	require.Equal(t, 1, adapter.closeCalls)

	// 幂等重复取消不重复扣减。
	cancelledAgain, err := second.CancelMine(buyer, order1.Order.Id)
	require.NoError(t, err)
	require.Equal(t, "CLOSED", cancelledAgain.PaymentState)

	campState, err := promoSvc.GetPromoCampaign(ops, &v1.IDRequest{Id: camp.Id})
	require.NoError(t, err)
	require.EqualValues(t, 0, campState.ReservedCount)
	require.EqualValues(t, 0, campState.UsedCount)

	usages, err := promoSvc.ListPromoUsages(ops, &v1.ListPromoUsagesRequest{CampaignId: camp.Id, Current: 1, Size: 10})
	require.NoError(t, err)
	require.Len(t, usages.Records, 1)
	require.Equal(t, promo.UsageReleased, usages.Records[0].State)
	require.Equal(t, promo.ReleaseReasonBuyerCancelled, usages.Records[0].ReleaseReason)
	require.NotEmpty(t, usages.Records[0].ReleasedAt)

	// 释放后同一买家立刻复用同一个 max_uses=1 的码下单成功。
	order2, err := first.Checkout(buyer, &v1.CheckoutRechargeRequest{
		PricingMode: PricingModePackage, PackageId: pkg.Id, PackageRevision: pkg.Revision,
		Method: channel.WeChat, Terminal: channel.Desktop, RequestId: "cancel-reuse-order-0002",
		PromoCode: code.DisplayCode, ExpectedAmountFen: "4500", ExpectedPoints: "5000",
	})
	require.NoError(t, err)

	// 2) 常规渠道 worker 超时关单释放预占（PAYMENT_CLOSED）。
	sysCtx, sysSession := first.systemSession(t.Context())
	var row2 orderRow
	require.NoError(t, orderQuery(sysSession).Where("r.id = ?", order2.Order.Id).Take(&row2).Error)
	past := time.Now().UTC().Add(-time.Minute)
	require.NoError(t, first.Configuration.DB.Exec(
		"UPDATE blade_commerce_payment_order SET expires_at = ?, next_check_at = ? WHERE tenant_id = 'shop' AND id = ?",
		past, past, row2.PaymentID,
	).Error)
	require.NoError(t, first.checkPayment(sysCtx, sysSession, row2.PaymentID))

	got2, err := first.GetMine(buyer, order2.Order.Id)
	require.NoError(t, err)
	require.Equal(t, "CLOSED", got2.Order.PaymentState)
	require.Equal(t, "CANCELLED", got2.Order.CreditState)

	campState, err = promoSvc.GetPromoCampaign(ops, &v1.IDRequest{Id: camp.Id})
	require.NoError(t, err)
	require.EqualValues(t, 0, campState.ReservedCount)

	// 3) 买家再次复用下单，但发起取消瞬间渠道已实收 -> CancelMine 立即走 confirmPaid 核销入账并返回 48205。
	order3, err := first.Checkout(buyer, &v1.CheckoutRechargeRequest{
		PricingMode: PricingModePackage, PackageId: pkg.Id, PackageRevision: pkg.Revision,
		Method: channel.WeChat, Terminal: channel.Desktop, RequestId: "cancel-paid-race-order03",
		PromoCode: code.DisplayCode, ExpectedAmountFen: "4500", ExpectedPoints: "5000",
	})
	require.NoError(t, err)
	var row3 orderRow
	require.NoError(t, orderQuery(sysSession).Where("r.id = ?", order3.Order.Id).Take(&row3).Error)
	adapter.mu.Lock()
	adapter.factByOrder[row3.MerchantOrderNo] = channel.Payment{
		State: channel.PaymentPaid, OrderNo: row3.MerchantOrderNo, TradeNo: "trade-cancel-race-paid",
		MerchantRef: "promo-cancel-01", AppRef: "fixture", AmountFen: 4500, Currency: channel.CNY, PaidAt: domain.Now(),
	}
	adapter.mu.Unlock()

	_, err = first.CancelMine(buyer, order3.Order.Id)
	assertCode(t, err, xerr.CommerceConflict)
	require.NoError(t, postCredit(sysCtx, sysSession, row3.ID))

	got3, err := first.GetMine(buyer, order3.Order.Id)
	require.NoError(t, err)
	require.Equal(t, "PAID", got3.Order.PaymentState)
	require.Equal(t, "CREDITED", got3.Order.CreditState)
	campState, err = promoSvc.GetPromoCampaign(ops, &v1.IDRequest{Id: camp.Id})
	require.NoError(t, err)
	require.EqualValues(t, 0, campState.ReservedCount)
	require.EqualValues(t, 1, campState.UsedCount)
}

type epayPromoAdapter struct {
	channel.Adapter
	queryState atomic.Value // channel.PaymentState
	lastReq    *channel.CheckoutRequest
}

func (a *epayPromoAdapter) Checkout(_ context.Context, req channel.CheckoutRequest) (channel.Checkout, error) {
	if a.lastReq != nil {
		*a.lastReq = req
	}
	return channel.Checkout{State: channel.PaymentPending, Kind: "REDIRECT", Value: "https://pay.example.test/epay/" + req.OrderNo}, nil
}

func (a *epayPromoAdapter) QueryPayment(_ context.Context, orderNo string) (channel.Payment, error) {
	state, _ := a.queryState.Load().(channel.PaymentState)
	if state == "" {
		state = channel.PaymentPending
	}
	return channel.Payment{State: state, OrderNo: orderNo}, nil
}

// TestPostgreSQLPromoEpayTimeoutAndLateCommitted 验证易支付 allow_epay 策略、30 分钟超时释放、释放后名额被他人占用时的迟到实收 LATE_COMMITTED 无条件入账，以及买家取消易支付单后迟到实收同样入账。
func TestPostgreSQLPromoEpayTimeoutAndLateCommitted(t *testing.T) {
	first, second, promoSvc, _ := promoRechargeFixture(t)
	first.Configuration.ValidateCredentials = channel.ValidateCredentials
	second.Configuration.ValidateCredentials = channel.ValidateCredentials

	ops := database.WithDataScope(userContext(t.Context(), "shop", 830, 1), database.DataScope{Type: database.DataScopeAll})
	const epayKey = "epay-promo-test-key"
	merchant, err := first.Configuration.SavePaymentMerchant(ops, &v1.SavePaymentMerchantRequest{
		Channel: channel.Epay, MerchantRef: "2001", GatewayUrl: "https://pay.example.test",
		Name: "易支付通道", Revision: "0", Enabled: true, CredentialFields: map[string]string{"merchant_key": epayKey},
	})
	require.NoError(t, err)
	_, err = first.Configuration.SavePaymentBinding(ops, &v1.SavePaymentBindingRequest{
		MerchantId: merchant.Id, Method: channel.Alipay, Enabled: true, Revision: "0",
	})
	require.NoError(t, err)
	pkg, err := first.Configuration.SaveRechargePackage(ops, &v1.SaveRechargePackageRequest{
		Name: "20元档", AmountFen: "2000", Points: "2000", Enabled: true, Revision: "0",
	})
	require.NoError(t, err)

	var lastReq channel.CheckoutRequest
	epayFactory := func(m channel.Merchant) (channel.Adapter, error) {
		actual, cErr := channel.New(m)
		if cErr != nil {
			return nil, cErr
		}
		a := &epayPromoAdapter{Adapter: actual, lastReq: &lastReq}
		a.queryState.Store(channel.PaymentPending)
		return a, nil
	}
	first.NewAdapter, second.NewAdapter = epayFactory, epayFactory

	now := domain.Now()
	validFrom := now.Add(-time.Hour).Format(time.RFC3339)
	validTo := now.Add(24 * time.Hour).Format(time.RFC3339)

	// 1) allow_epay = false 的活动在路由到易支付时必须在下单阶段拦截为 48224。
	_, noEpayCode := createActivePromoCode(t, ops, promoSvc, &v1.SavePromoCampaignRequest{
		Name: "禁止易支付活动", BenefitType: promo.BenefitCashOff, ApplyPricingMode: promo.PricingScopePackage,
		DiscountFen: "500", MinOrderAmountFen: "1000", MinPayableFen: "100",
		ValidFrom: validFrom, ValidTo: validTo, TotalQuota: 10, PerUserLimit: 5,
		AllowStackTierBonus: true, AllowEpay: false,
	}, "NOEP-AY22", 10)

	buyerA := userContext(t.Context(), "shop", 831, 10)
	buyerB := userContext(t.Context(), "shop", 832, 10)
	buyerC := userContext(t.Context(), "shop", 833, 10)

	_, err = first.Checkout(buyerA, &v1.CheckoutRechargeRequest{
		PricingMode: PricingModePackage, PackageId: pkg.Id, PackageRevision: pkg.Revision,
		Method: channel.Alipay, Terminal: channel.Desktop, RequestId: "epay-disallow-check-01",
		PromoCode: noEpayCode.DisplayCode, ExpectedAmountFen: "1500", ExpectedPoints: "2000",
	})
	assertCode(t, err, xerr.CommercePromoIneligible)

	// 2) allow_epay = true, total_quota = 1, max_uses = 1 活动。
	camp, epayCode := createActivePromoCode(t, ops, promoSvc, &v1.SavePromoCampaignRequest{
		Name: "易支付限量1份", BenefitType: promo.BenefitCashOff, ApplyPricingMode: promo.PricingScopePackage,
		DiscountFen: "500", MinOrderAmountFen: "1000", MinPayableFen: "100",
		ValidFrom: validFrom, ValidTo: validTo, TotalQuota: 1, PerUserLimit: 1,
		AllowStackTierBonus: true, AllowEpay: true,
	}, "EPAY-LATE", 1)

	orderA, err := first.Checkout(buyerA, &v1.CheckoutRechargeRequest{
		PricingMode: PricingModePackage, PackageId: pkg.Id, PackageRevision: pkg.Revision,
		Method: channel.Alipay, Terminal: channel.Desktop, RequestId: "epay-buyerA-order-0001",
		PromoCode: epayCode.DisplayCode, ExpectedAmountFen: "1500", ExpectedPoints: "2000",
	})
	require.NoError(t, err)
	require.EqualValues(t, 1500, lastReq.AmountFen)

	sysCtx, sysSession := first.systemSession(t.Context())
	var rowA orderRow
	require.NoError(t, orderQuery(sysSession).Where("r.id = ?", orderA.Order.Id).Take(&rowA).Error)

	// 模拟订单已创建 31 分钟且超过 15 分钟支付有效期，worker 执行补查：释放预占为 EPAY_TIMEOUT，但支付单仍保持 PENDING 低频补查。
	created31mAgo := time.Now().UTC().Add(-31 * time.Minute)
	expired16mAgo := time.Now().UTC().Add(-16 * time.Minute)
	dueNow := time.Now().UTC().Add(-time.Minute)
	require.NoError(t, first.Configuration.DB.Exec(
		"UPDATE blade_commerce_recharge_order SET create_time = ? WHERE tenant_id = 'shop' AND id = ?",
		created31mAgo, rowA.ID,
	).Error)
	require.NoError(t, first.Configuration.DB.Exec(
		"UPDATE blade_commerce_payment_order SET expires_at = ?, next_check_at = ? WHERE tenant_id = 'shop' AND id = ?",
		expired16mAgo, dueNow, rowA.PaymentID,
	).Error)

	require.NoError(t, first.checkPayment(sysCtx, sysSession, rowA.PaymentID))

	// 核对支付单仍为 PENDING（继续低频补查），而优惠码预占已释放为 EPAY_TIMEOUT。
	var payState string
	var nextCheck *time.Time
	require.NoError(t, first.Configuration.DB.Raw(
		"SELECT state, next_check_at FROM blade_commerce_payment_order WHERE tenant_id = 'shop' AND id = ?",
		rowA.PaymentID,
	).Row().Scan(&payState, &nextCheck))
	require.Equal(t, "PENDING", payState)
	require.NotNil(t, nextCheck)

	campAfterTimeout, err := promoSvc.GetPromoCampaign(ops, &v1.IDRequest{Id: camp.Id})
	require.NoError(t, err)
	require.EqualValues(t, 0, campAfterTimeout.ReservedCount)
	require.EqualValues(t, 0, campAfterTimeout.UsedCount)

	makeEpayNotify := func(orderNo, tradeNo, yuan string) *v1.PaymentNotificationRequest {
		vals := url.Values{
			"pid": {"2001"}, "out_trade_no": {orderNo}, "trade_no": {tradeNo},
			"type": {"alipay"}, "money": {yuan}, "trade_status": {"TRADE_SUCCESS"}, "sign_type": {"MD5"},
		}
		canonical := fmt.Sprintf("money=%s&out_trade_no=%s&pid=2001&trade_no=%s&trade_status=TRADE_SUCCESS&type=alipay%s",
			yuan, orderNo, tradeNo, epayKey)
		vals.Set("sign", fmt.Sprintf("%x", md5.Sum([]byte(canonical))))
		return &v1.PaymentNotificationRequest{
			Channel: channel.Epay, MerchantId: merchant.Id,
			ContentType: "application/x-www-form-urlencoded", Body: []byte(vals.Encode()),
		}
	}

	// Buyer B 立即抢走这唯一 1 个名额并完成支付，此时活动 total_quota=1 已满 (used_count=1)。
	orderB, err := first.Checkout(buyerB, &v1.CheckoutRechargeRequest{
		PricingMode: PricingModePackage, PackageId: pkg.Id, PackageRevision: pkg.Revision,
		Method: channel.Alipay, Terminal: channel.Desktop, RequestId: "epay-buyerB-order-0001",
		PromoCode: epayCode.DisplayCode, ExpectedAmountFen: "1500", ExpectedPoints: "2000",
	})
	require.NoError(t, err)
	var rowB orderRow
	require.NoError(t, orderQuery(sysSession).Where("r.id = ?", orderB.Order.Id).Take(&rowB).Error)
	replyB, err := second.Notify(t.Context(), makeEpayNotify(rowB.MerchantOrderNo, "epay-trade-B", "15.00"))
	require.NoError(t, err)
	require.Equal(t, "success", string(replyB.Body))
	require.NoError(t, postCredit(sysCtx, sysSession, rowB.ID))

	// 此时活动和码配额均已用满（used_count = 1 = total_quota），Buyer A 的迟到实收通知抵达！
	replyA, err := second.Notify(t.Context(), makeEpayNotify(rowA.MerchantOrderNo, "epay-trade-A-late", "15.00"))
	require.NoError(t, err)
	require.Equal(t, "success", string(replyA.Body))
	require.NoError(t, postCredit(sysCtx, sysSession, rowA.ID))

	// Buyer A 必须无条件收款入账 2000 积分！
	assets := asset.Service{DB: first.Configuration.DB, Tenant: "shop"}
	balA, err := assets.MyAsset(buyerA)
	require.NoError(t, err)
	require.Equal(t, "2000", balA.Available)
	balB, err := assets.MyAsset(buyerB)
	require.NoError(t, err)
	require.Equal(t, "2000", balB.Available)

	// 核对活动与码计数器：used_count=1, reserved_count=0, late_committed_count=1；usage 保留 released_at & EPAY_TIMEOUT 并写入 committed_at。
	campFinal, err := promoSvc.GetPromoCampaign(ops, &v1.IDRequest{Id: camp.Id})
	require.NoError(t, err)
	require.EqualValues(t, 1, campFinal.UsedCount)
	require.EqualValues(t, 0, campFinal.ReservedCount)
	require.EqualValues(t, 1, campFinal.LateCommittedCount)

	codeList, err := promoSvc.ListPromoCodes(ops, &v1.ListPromoCodesRequest{CampaignId: camp.Id, Current: 1, Size: 10})
	require.NoError(t, err)
	require.Len(t, codeList.Records, 1)
	require.EqualValues(t, 1, codeList.Records[0].UsedCount)
	require.EqualValues(t, 0, codeList.Records[0].ReservedCount)
	require.EqualValues(t, 1, codeList.Records[0].LateCommittedCount)

	lateUsages, err := promoSvc.ListPromoUsages(ops, &v1.ListPromoUsagesRequest{CampaignId: camp.Id, State: promo.UsageLateCommitted, Current: 1, Size: 10})
	require.NoError(t, err)
	require.Len(t, lateUsages.Records, 1)
	require.Equal(t, promo.ReleaseReasonEpayTimeout, lateUsages.Records[0].ReleaseReason)
	require.NotEmpty(t, lateUsages.Records[0].ReleasedAt)
	require.NotEmpty(t, lateUsages.Records[0].CommittedAt)

	// 3) 额外兜底：Buyer C 主动取消易支付订单（payment_state=CLOSED, credit_state=CANCELLED, usage=RELEASED(BUYER_CANCELLED)）后仍收到迟到实收 -> 无条件转为 PAID/CREDITED/LATE_COMMITTED！
	campC, codeC := createActivePromoCode(t, ops, promoSvc, &v1.SavePromoCampaignRequest{
		Name: "易支付取消后迟到", BenefitType: promo.BenefitCashOff, ApplyPricingMode: promo.PricingScopePackage,
		DiscountFen: "500", MinOrderAmountFen: "1000", MinPayableFen: "100",
		ValidFrom: validFrom, ValidTo: validTo, TotalQuota: 1, PerUserLimit: 1,
		AllowStackTierBonus: true, AllowEpay: true,
	}, "EPAY-CNCL", 1)

	orderC, err := first.Checkout(buyerC, &v1.CheckoutRechargeRequest{
		PricingMode: PricingModePackage, PackageId: pkg.Id, PackageRevision: pkg.Revision,
		Method: channel.Alipay, Terminal: channel.Desktop, RequestId: "epay-buyerC-cancel-001",
		PromoCode: codeC.DisplayCode, ExpectedAmountFen: "1500", ExpectedPoints: "2000",
	})
	require.NoError(t, err)
	cancelledC, err := first.CancelMine(buyerC, orderC.Order.Id)
	require.NoError(t, err)
	require.Equal(t, "CLOSED", cancelledC.PaymentState)
	require.Equal(t, "CANCELLED", cancelledC.CreditState)

	var rowC orderRow
	require.NoError(t, orderQuery(sysSession).Where("r.id = ?", orderC.Order.Id).Take(&rowC).Error)
	replyC, err := second.Notify(t.Context(), makeEpayNotify(rowC.MerchantOrderNo, "epay-trade-C-late", "15.00"))
	require.NoError(t, err)
	require.Equal(t, "success", string(replyC.Body))
	require.NoError(t, postCredit(sysCtx, sysSession, rowC.ID))

	balC, err := assets.MyAsset(buyerC)
	require.NoError(t, err)
	require.Equal(t, "2000", balC.Available)
	gotC, err := first.GetMine(buyerC, orderC.Order.Id)
	require.NoError(t, err)
	require.Equal(t, "PAID", gotC.Order.PaymentState)
	require.Equal(t, "CREDITED", gotC.Order.CreditState)
	campCFinal, err := promoSvc.GetPromoCampaign(ops, &v1.IDRequest{Id: campC.Id})
	require.NoError(t, err)
	require.EqualValues(t, 1, campCFinal.LateCommittedCount)
}
