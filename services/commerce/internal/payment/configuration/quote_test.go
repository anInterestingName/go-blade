package configuration

import (
	"testing"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/xerr"
	"github.com/stretchr/testify/require"
)

// TestCalculateCustomQuoteLockedFixedRate 验证无论策略中历史 points_per_yuan 为何值，均按固定 100（1:1）计价与折算阶梯加赠。
func TestCalculateCustomQuoteLockedFixedRate(t *testing.T) {
	for _, legacyRate := range []string{"", "1", "100", "120", "10000000"} {
		t.Run("rate_"+legacyRate, func(t *testing.T) {
			policy := &v1.CustomRechargePolicy{
				Enabled:         true,
				PointsPerYuan:   legacyRate,
				MinAmountFen:    "100",
				MaxAmountFen:    "500000",
				IntegerYuanOnly: false,
				ApplyTierBonus:  true,
				Revision:        "1",
			}
			pkgs := []*v1.RechargePackage{
				{Id: "1", AmountFen: "5000", Points: "5500", Enabled: true}, // +10% 按 1:1 基准 (5000 -> 5500)
			}

			// 199 分按 1:1 计价为 199 积分。
			q, err := CalculateCustomQuote(199, policy, pkgs)
			require.NoError(t, err)
			require.Equal(t, CustomQuote{BasePoints: 199, BonusPoints: 0, TotalPoints: 199}, q)

			// 10000 分按 1:1 计价基础 10000 分，命中 +10% 加赠 1000 分。
			q, err = CalculateCustomQuote(10000, policy, pkgs)
			require.NoError(t, err)
			require.Equal(t, CustomQuote{BasePoints: 10000, BonusPoints: 1000, TotalPoints: 11000}, q)
		})
	}

	_, err := CalculateCustomQuote(5000, &v1.CustomRechargePolicy{
		Enabled: false, PointsPerYuan: "120", MinAmountFen: "500", MaxAmountFen: "50000",
	}, nil)
	assertCodeError(t, err, xerr.CommerceSaleChanged)
}
