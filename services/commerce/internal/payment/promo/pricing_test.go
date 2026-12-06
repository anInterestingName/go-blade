package promo

import (
	"testing"
	"time"

	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/stretchr/testify/require"
)

func basePricingInput() PricingInput {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	return PricingInput{
		Campaign: CampaignRecord{
			Scene:               SceneRecharge,
			Name:                "测试活动",
			BenefitType:         BenefitCashOff,
			ApplyPricingMode:    PricingScopeAll,
			DiscountFen:         1000,
			MinOrderAmountFen:   0,
			MinPayableFen:       100,
			AllowStackTierBonus: true,
			AllowEpay:           true,
			TotalQuota:          100,
			PerUserLimit:        1,
			ValidFrom:           now.Add(-time.Hour),
			ValidTo:             now.Add(24 * time.Hour),
			CampaignState:       CampaignActive,
		},
		Code: CodeRecord{
			DisplayCode:    "VIP-2026",
			NormalizedCode: "VIP2026",
			MaxUses:        10,
			CodeState:      StateActive,
		},
		BatchState:        StateActive,
		Now:               now,
		PricingMode:       PricingScopePackage,
		Channel:           channel.Alipay,
		OriginalAmountFen: 5000,
		BasePoints:        5000,
		TierBonusPoints:   0,
	}
}

func TestEvaluatePricingFourBenefitsAndClamping(t *testing.T) {
	// 1. CASH_OFF 正常立减：原价 5000 分，减 1000 分 -> 实付 4000 分，未托底。
	in := basePricingInput()
	res, err := EvaluatePricing(in)
	require.NoError(t, err)
	require.Equal(t, int64(5000), res.OriginalAmountFen)
	require.Equal(t, int64(1000), res.DiscountAmountFen)
	require.Equal(t, int64(4000), res.PayableAmountFen)
	require.False(t, res.CappedByMinPayable)
	require.Equal(t, int64(5000), res.FinalPoints)

	// 2. CASH_OFF 自动托底（AC-05）：门槛 0、减 1000 分、最低实付 100 分，原价 1000 分 -> 托底实付 100 分、实际减 900 分、原价积分不变。
	clamped := basePricingInput()
	clamped.OriginalAmountFen = 1000
	clamped.BasePoints = 1000
	res, err = EvaluatePricing(clamped)
	require.NoError(t, err)
	require.Equal(t, int64(900), res.DiscountAmountFen)
	require.Equal(t, int64(100), res.PayableAmountFen)
	require.True(t, res.CappedByMinPayable)
	require.Equal(t, int64(1000), res.FinalPoints)

	// 2b. 可配最低实付 1 分（¥0.01 体验活动）：原价 100 分、减 200 分、min_payable_fen=1 -> 实付 1 分、实减 99 分。
	oneFen := basePricingInput()
	oneFen.Campaign.MinPayableFen = 1
	oneFen.Campaign.DiscountFen = 200
	oneFen.OriginalAmountFen = 100
	oneFen.BasePoints = 100
	res, err = EvaluatePricing(oneFen)
	require.NoError(t, err)
	require.Equal(t, int64(99), res.DiscountAmountFen)
	require.Equal(t, int64(1), res.PayableAmountFen)
	require.True(t, res.CappedByMinPayable)

	// 3. 零优惠防呆：原价 <= min_payable_fen -> 48224 拒绝，不消耗码。
	zeroDisc := basePricingInput()
	zeroDisc.OriginalAmountFen = 100
	zeroDisc.BasePoints = 100
	_, err = EvaluatePricing(zeroDisc)
	require.Equal(t, xerr.CommercePromoIneligible, errCode(t, err))

	// 4. CASH_DISCOUNT 85 折 + 最高减 3000 分（¥30）+ 向下取整纯整数。
	disc := basePricingInput()
	disc.Campaign.BenefitType = BenefitCashDiscount
	disc.Campaign.DiscountFen = 0
	disc.Campaign.DiscountBps = 8500
	disc.Campaign.MaxDiscountFen = 3000
	disc.OriginalAmountFen = 10003 // floor(10003 * 1500 / 10000) = floor(15004500/10000) = 1500
	res, err = EvaluatePricing(disc)
	require.NoError(t, err)
	require.Equal(t, int64(1500), res.DiscountAmountFen)
	require.Equal(t, int64(8503), res.PayableAmountFen)
	require.False(t, res.CappedByMinPayable)

	// 触发封顶：原价 50000 -> 名义减 7500 -> 封顶 3000 -> 实付 47000。
	disc.OriginalAmountFen = 50000
	res, err = EvaluatePricing(disc)
	require.NoError(t, err)
	require.Equal(t, int64(3000), res.DiscountAmountFen)
	require.Equal(t, int64(47000), res.PayableAmountFen)

	// 折扣极小导致向下取整为 0 分 -> 零优惠防呆 48224。
	tinyDisc := disc
	tinyDisc.Campaign.DiscountBps = 9999
	tinyDisc.Campaign.MinPayableFen = 1
	tinyDisc.OriginalAmountFen = 500 // floor(500 * 1 / 10000) = 0
	_, err = EvaluatePricing(tinyDisc)
	require.Equal(t, xerr.CommercePromoIneligible, errCode(t, err))

	// 5. BONUS_POINTS_FIXED + 自定义阶梯加赠叠加开关（true 叠加 vs false 剥离阶梯）。
	fixedPts := basePricingInput()
	fixedPts.Campaign.BenefitType = BenefitBonusPointsFixed
	fixedPts.Campaign.DiscountFen = 0
	fixedPts.Campaign.BonusPoints = 300
	fixedPts.PricingMode = PricingScopeCustom
	fixedPts.OriginalAmountFen = 5000
	fixedPts.BasePoints = 5000
	fixedPts.TierBonusPoints = 500
	fixedPts.Campaign.AllowStackTierBonus = true
	res, err = EvaluatePricing(fixedPts)
	require.NoError(t, err)
	require.Equal(t, int64(5000), res.PayableAmountFen)
	require.Equal(t, int64(0), res.DiscountAmountFen)
	require.Equal(t, int64(500), res.TierBonusPoints)
	require.True(t, res.TierBonusStacked)
	require.Equal(t, int64(300), res.PromoBonusPoints)
	require.Equal(t, int64(5800), res.FinalPoints)

	fixedPts.Campaign.AllowStackTierBonus = false
	res, err = EvaluatePricing(fixedPts)
	require.NoError(t, err)
	require.Equal(t, int64(0), res.TierBonusPoints)
	require.False(t, res.TierBonusStacked)
	require.Equal(t, int64(300), res.PromoBonusPoints)
	require.Equal(t, int64(5300), res.FinalPoints)

	// 6. BONUS_POINTS_PCT 比例加赠 + 封顶 + 向下取整为 0 拦截 + 原价 == min_payable_fen 仍允许积分玩法。
	pctPts := basePricingInput()
	pctPts.Campaign.BenefitType = BenefitBonusPointsPct
	pctPts.Campaign.DiscountFen = 0
	pctPts.Campaign.BonusBps = 2500 // 25%
	pctPts.Campaign.MaxBonusPoints = 2000
	pctPts.OriginalAmountFen = 100 // == min_payable_fen (100)，积分加赠不触发零现金优惠拦截
	pctPts.BasePoints = 10000      // 25% = 2500 -> 封顶 2000
	res, err = EvaluatePricing(pctPts)
	require.NoError(t, err)
	require.Equal(t, int64(2000), res.PromoBonusPoints)
	require.Equal(t, int64(12000), res.FinalPoints)

	pctZero := pctPts
	pctZero.Campaign.BonusBps = 1
	pctZero.BasePoints = 100 // floor(100 * 1 / 10000) = 0
	_, err = EvaluatePricing(pctZero)
	require.Equal(t, xerr.CommercePromoIneligible, errCode(t, err))
}

func TestEvaluatePricingFuzzyInvalidEligibilityQuotaAndOverflow(t *testing.T) {
	// 模糊 48223 场景：活动未激活、批次作废、码作废、未开始、已过活动截止、已过单码截止。
	for name, mutate := range map[string]func(*PricingInput){
		"campaign_draft":  func(in *PricingInput) { in.Campaign.CampaignState = CampaignDraft },
		"campaign_paused": func(in *PricingInput) { in.Campaign.CampaignState = CampaignPaused },
		"campaign_ended":  func(in *PricingInput) { in.Campaign.CampaignState = CampaignEnded },
		"batch_revoked":   func(in *PricingInput) { in.BatchState = StateRevoked },
		"code_revoked":    func(in *PricingInput) { in.Code.CodeState = StateRevoked },
		"before_start":    func(in *PricingInput) { in.Now = in.Campaign.ValidFrom.Add(-time.Second) },
		"after_valid_to":  func(in *PricingInput) { in.Now = in.Campaign.ValidTo },
		"after_code_exp": func(in *PricingInput) {
			exp := in.Now.Add(-time.Millisecond)
			in.Code.ExpiresAt = &exp
		},
	} {
		t.Run(name, func(t *testing.T) {
			in := basePricingInput()
			mutate(&in)
			_, err := EvaluatePricing(in)
			require.Equal(t, xerr.CommercePromoInvalid, errCode(t, err))
		})
	}

	// 范围/渠道/门槛 48224。
	modeMismatch := basePricingInput()
	modeMismatch.Campaign.ApplyPricingMode = PricingScopeCustom
	modeMismatch.PricingMode = PricingScopePackage
	_, err := EvaluatePricing(modeMismatch)
	require.Equal(t, xerr.CommercePromoIneligible, errCode(t, err))

	epayDenied := basePricingInput()
	epayDenied.Campaign.AllowEpay = false
	epayDenied.Channel = channel.Epay
	_, err = EvaluatePricing(epayDenied)
	require.Equal(t, xerr.CommercePromoIneligible, errCode(t, err))

	epayV2Denied := basePricingInput()
	epayV2Denied.Campaign.AllowEpay = false
	epayV2Denied.Channel = channel.EpayV2
	_, err = EvaluatePricing(epayV2Denied)
	require.Equal(t, xerr.CommercePromoIneligible, errCode(t, err))

	epayV2Allowed := basePricingInput()
	epayV2Allowed.Campaign.AllowEpay = true
	epayV2Allowed.Channel = channel.EpayV2
	resV2, err := EvaluatePricing(epayV2Allowed)
	require.NoError(t, err)
	require.Equal(t, int64(4000), resV2.PayableAmountFen)

	belowMin := basePricingInput()
	belowMin.Campaign.MinOrderAmountFen = 10000
	belowMin.OriginalAmountFen = 9999
	_, err = EvaluatePricing(belowMin)
	require.Equal(t, xerr.CommercePromoIneligible, errCode(t, err))

	// 配额耗尽 48225：活动总额、单码总额、活动单人限次、码覆盖单人限次（含 0 覆盖不限）。
	campFull := basePricingInput()
	campFull.Campaign.TotalQuota = 10
	campFull.Campaign.ReservedCount = 4
	campFull.Campaign.UsedCount = 6
	_, err = EvaluatePricing(campFull)
	require.Equal(t, xerr.CommercePromoExhausted, errCode(t, err))

	codeFull := basePricingInput()
	codeFull.Code.MaxUses = 5
	codeFull.Code.ReservedCount = 2
	codeFull.Code.UsedCount = 3
	_, err = EvaluatePricing(codeFull)
	require.Equal(t, xerr.CommercePromoExhausted, errCode(t, err))

	userLimit := basePricingInput()
	userLimit.Campaign.PerUserLimit = 1
	userLimit.UserCampaignUsed = 1
	_, err = EvaluatePricing(userLimit)
	require.Equal(t, xerr.CommercePromoExhausted, errCode(t, err))

	// 单码覆盖 per_user_limit = 0（不限）时覆盖活动级限制 1。
	zero := int32(0)
	userLimit.Code.PerUserLimit = &zero
	_, err = EvaluatePricing(userLimit)
	require.NoError(t, err)

	// 活跃预占冲突 48226（即使自身预占已达 per_user_limit=1，也应优先引导处理待支付单而非误报 48225）。
	reserved := basePricingInput()
	reserved.HasActiveReservation = true
	reserved.UserCampaignUsed = 1
	_, err = EvaluatePricing(reserved)
	require.Equal(t, xerr.CommercePromoReserveLimit, errCode(t, err))

	// 极值积分溢出保护：超过 MaxTotalPoints (10_000_000_000_000_000) 返回 48218。
	overflow := basePricingInput()
	overflow.Campaign.BenefitType = BenefitBonusPointsFixed
	overflow.Campaign.DiscountFen = 0
	overflow.Campaign.BonusPoints = 10
	overflow.BasePoints = MaxTotalPoints
	_, err = EvaluatePricing(overflow)
	require.Equal(t, xerr.CommerceArithmeticInvalid, errCode(t, err))
}

func TestPreviewGuardRateLimitAndCooldown(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	guard := NewPreviewGuard(3, 4, time.Minute, 2, 5*time.Minute)
	guard.nowFn = func() time.Time { return now }

	// 1. 连续 2 次无效试错触发 5 分钟冷却，第 3 次直接被 48227 拦截，过期后恢复。
	require.NoError(t, guard.check(t.Context(), "shop", 101, "198.51.100.1"))
	guard.recordInvalid("shop", 101, "198.51.100.1")
	require.NoError(t, guard.check(t.Context(), "shop", 101, "198.51.100.1"))
	guard.recordInvalid("shop", 101, "198.51.100.1")

	err := guard.check(t.Context(), "shop", 101, "198.51.100.1")
	require.Equal(t, xerr.CommercePromoRateLimited, errCode(t, err))
	// 同 IP 换其他账号亦被 IP 冷却拦截。
	err = guard.check(t.Context(), "shop", 102, "198.51.100.1")
	require.Equal(t, xerr.CommercePromoRateLimited, errCode(t, err))

	// 推进时钟越过冷却期后恢复（使用独立 guard 测试窗口限流）。
	now = now.Add(6 * time.Minute)
	guard2 := NewPreviewGuard(2, 10, time.Minute, 5, 5*time.Minute)
	require.NoError(t, guard2.check(t.Context(), "shop", 201, "203.0.113.9"))
	require.NoError(t, guard2.check(t.Context(), "shop", 201, "203.0.113.9"))
	err = guard2.check(t.Context(), "shop", 201, "203.0.113.9")
	require.Equal(t, xerr.CommercePromoRateLimited, errCode(t, err))
}

func errCode(t *testing.T, err error) int {
	t.Helper()
	var ce *xerr.CodeError
	require.ErrorAs(t, err, &ce)
	return ce.Code
}
