package promo

import (
	"math/big"
	"time"

	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/payment/channel"
)

// PricingInput 封装三步纯整数试算所需的全部权威上下文（无数据库副作用，供试算预览与下单事务复算共用）。
type PricingInput struct {
	Campaign             CampaignRecord
	Code                 CodeRecord
	BatchState           string
	Now                  time.Time
	PricingMode          string
	Channel              string
	OriginalAmountFen    int64
	BasePoints           int64
	TierBonusPoints      int64
	UserCampaignUsed     int64
	UserCodeUsed         int64
	HasActiveReservation bool
	SkipQuotaCheck       bool
}

// PricingResult 封装三步纯整数试算产出的权威资金与积分构成。
type PricingResult struct {
	OriginalAmountFen  int64
	RawDiscountFen     int64
	DiscountAmountFen  int64
	PayableAmountFen   int64
	MinPayableFen      int64
	CappedByMinPayable bool
	BasePoints         int64
	TierBonusPoints    int64
	TierBonusStacked   bool
	PromoBonusPoints   int64
	FinalPoints        int64
}

// EvaluatePricing 执行充值优惠码三步纯整数试算流水线（零浮点误差）：
// Step 1：资格、有效时间窗（模糊 48223）、范围/渠道/门槛（48224）、配额限次（48225）、活跃预占（48226）与现金零优惠防呆（48224）；
// Step 2：按原价使用 math/big.Int 计算阶梯叠加与 4 类玩法名义优惠，并核对最终总积分上限；
// Step 3：对现金类优惠按活动 min_payable_fen 自动封底实付并标注 capped_by_min_payable。
func EvaluatePricing(in PricingInput) (PricingResult, error) {
	// Step 1a：活动、批次、码实例及生效时间窗校验，统一模糊返回 48223，防止未开启活动被枚举探测。
	now := in.Now.UTC()
	if in.Campaign.IsDeleted != 0 ||
		in.Campaign.CampaignState != CampaignActive ||
		in.BatchState != StateActive ||
		in.Code.IsDeleted != 0 ||
		in.Code.CodeState != StateActive ||
		now.Before(in.Campaign.ValidFrom.UTC()) ||
		!now.Before(effectiveExpiry(in.Campaign.ValidTo, in.Code.ExpiresAt)) {
		return PricingResult{}, domain.Fail(xerr.CommercePromoInvalid)
	}

	if (in.PricingMode != PricingScopePackage && in.PricingMode != PricingScopeCustom) ||
		in.OriginalAmountFen <= 0 ||
		in.BasePoints <= 0 ||
		in.TierBonusPoints < 0 ||
		in.Campaign.MinPayableFen < MinPayableFen {
		return PricingResult{}, domain.Invalid()
	}

	// Step 1b：适用充值模式、易支付开关与消费门槛检测（48224）。
	if in.Campaign.ApplyPricingMode != PricingScopeAll && in.Campaign.ApplyPricingMode != in.PricingMode {
		return PricingResult{}, domain.Fail(xerr.CommercePromoIneligible)
	}
	if !in.Campaign.AllowEpay && channel.IsEpay(in.Channel) {
		return PricingResult{}, domain.Fail(xerr.CommercePromoIneligible)
	}
	if in.OriginalAmountFen < in.Campaign.MinOrderAmountFen {
		return PricingResult{}, domain.Fail(xerr.CommercePromoIneligible)
	}

	// Step 1c：买家活跃预占冲突（48226）优先于配额/单人限次检查，避免买家自身未支付预占单把最后一额占满时误报 48225。
	if in.HasActiveReservation {
		return PricingResult{}, domain.Fail(xerr.CommercePromoReserveLimit)
	}

	// Step 1d：配额与单用户限次校验（48225）。
	if !in.SkipQuotaCheck {
		if in.Campaign.TotalQuota > 0 && int64(in.Campaign.ReservedCount)+int64(in.Campaign.UsedCount) >= int64(in.Campaign.TotalQuota) {
			return PricingResult{}, domain.Fail(xerr.CommercePromoExhausted)
		}
		if in.Code.MaxUses > 0 && int64(in.Code.ReservedCount)+int64(in.Code.UsedCount) >= int64(in.Code.MaxUses) {
			return PricingResult{}, domain.Fail(xerr.CommercePromoExhausted)
		}
		if in.Code.PerUserLimit != nil {
			codeLimit := *in.Code.PerUserLimit
			if codeLimit > 0 && in.UserCodeUsed >= int64(codeLimit) {
				return PricingResult{}, domain.Fail(xerr.CommercePromoExhausted)
			}
		} else if in.Campaign.PerUserLimit > 0 && in.UserCampaignUsed >= int64(in.Campaign.PerUserLimit) {
			return PricingResult{}, domain.Fail(xerr.CommercePromoExhausted)
		}
	}

	// Step 1e：现金类零优惠防呆（原价 <= 最低实付时必然零优惠，直接拦截不耗码）。
	isCashBenefit := in.Campaign.BenefitType == BenefitCashOff || in.Campaign.BenefitType == BenefitCashDiscount
	if isCashBenefit && in.OriginalAmountFen <= in.Campaign.MinPayableFen {
		return PricingResult{}, domain.Fail(xerr.CommercePromoIneligible)
	}

	// Step 2：按原价纯整数计算基础积分、自定义阶梯加赠叠加策略及名义优惠（math/big.Int）。
	tierBonus := in.TierBonusPoints
	tierStacked := false
	if tierBonus > 0 {
		if in.Campaign.AllowStackTierBonus {
			tierStacked = true
		} else {
			tierBonus = 0
		}
	}

	origBig := big.NewInt(in.OriginalAmountFen)
	tenThousand := big.NewInt(10000)
	rawDiscountBig := big.NewInt(0)
	promoBonusBig := big.NewInt(0)

	switch in.Campaign.BenefitType {
	case BenefitCashOff:
		if in.Campaign.DiscountFen <= 0 {
			return PricingResult{}, domain.Fail(xerr.CommercePromoIneligible)
		}
		rawDiscountBig = big.NewInt(in.Campaign.DiscountFen)
		if rawDiscountBig.Cmp(origBig) > 0 {
			rawDiscountBig.Set(origBig)
		}
	case BenefitCashDiscount:
		if in.Campaign.DiscountBps < 1 || in.Campaign.DiscountBps > MaxDiscountBps {
			return PricingResult{}, domain.Fail(xerr.CommercePromoIneligible)
		}
		discountRate := big.NewInt(10000 - int64(in.Campaign.DiscountBps))
		rawDiscountBig = new(big.Int).Mul(origBig, discountRate)
		rawDiscountBig.Quo(rawDiscountBig, tenThousand)
		if in.Campaign.MaxDiscountFen > 0 {
			capBig := big.NewInt(in.Campaign.MaxDiscountFen)
			if rawDiscountBig.Cmp(capBig) > 0 {
				rawDiscountBig.Set(capBig)
			}
		}
		if rawDiscountBig.Sign() <= 0 {
			return PricingResult{}, domain.Fail(xerr.CommercePromoIneligible)
		}
	case BenefitBonusPointsFixed:
		if in.Campaign.BonusPoints <= 0 {
			return PricingResult{}, domain.Fail(xerr.CommercePromoIneligible)
		}
		promoBonusBig = big.NewInt(in.Campaign.BonusPoints)
	case BenefitBonusPointsPct:
		if in.Campaign.BonusBps < 1 || in.Campaign.BonusBps > MaxBonusBps {
			return PricingResult{}, domain.Fail(xerr.CommercePromoIneligible)
		}
		promoBonusBig = new(big.Int).Mul(big.NewInt(in.BasePoints), big.NewInt(int64(in.Campaign.BonusBps)))
		promoBonusBig.Quo(promoBonusBig, tenThousand)
		if in.Campaign.MaxBonusPoints > 0 {
			capBig := big.NewInt(in.Campaign.MaxBonusPoints)
			if promoBonusBig.Cmp(capBig) > 0 {
				promoBonusBig.Set(capBig)
			}
		}
		if promoBonusBig.Sign() <= 0 {
			return PricingResult{}, domain.Fail(xerr.CommercePromoIneligible)
		}
	default:
		return PricingResult{}, domain.Invalid()
	}

	finalPointsBig := new(big.Int).Add(big.NewInt(in.BasePoints), big.NewInt(tierBonus))
	finalPointsBig.Add(finalPointsBig, promoBonusBig)
	maxPointsBig := big.NewInt(MaxTotalPoints)
	if finalPointsBig.Sign() <= 0 || finalPointsBig.Cmp(maxPointsBig) > 0 {
		return PricingResult{}, domain.Fail(xerr.CommerceArithmeticInvalid)
	}

	// Step 3：最低实付自动托底（仅现金立减/折扣）。
	rawDiscount := rawDiscountBig.Int64()
	actualDiscount := rawDiscount
	capped := false
	payable := in.OriginalAmountFen
	if isCashBenefit {
		maxAllowedDiscount := in.OriginalAmountFen - in.Campaign.MinPayableFen
		if rawDiscount > maxAllowedDiscount {
			actualDiscount = maxAllowedDiscount
			capped = true
		}
		if actualDiscount <= 0 {
			return PricingResult{}, domain.Fail(xerr.CommercePromoIneligible)
		}
		payable = in.OriginalAmountFen - actualDiscount
	}

	return PricingResult{
		OriginalAmountFen:  in.OriginalAmountFen,
		RawDiscountFen:     rawDiscount,
		DiscountAmountFen:  actualDiscount,
		PayableAmountFen:   payable,
		MinPayableFen:      in.Campaign.MinPayableFen,
		CappedByMinPayable: capped,
		BasePoints:         in.BasePoints,
		TierBonusPoints:    tierBonus,
		TierBonusStacked:   tierStacked,
		PromoBonusPoints:   promoBonusBig.Int64(),
		FinalPoints:        finalPointsBig.Int64(),
	}, nil
}
