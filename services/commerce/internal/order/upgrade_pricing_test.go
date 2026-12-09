package order

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCalculateUpgradeCredit(t *testing.T) {
	const day = int64(86400)
	const tb = int64(1024 * 1024 * 1024 * 1024)

	t.Run("时间受限折抵", func(t *testing.T) {
		// 30 天套餐，已用 20 天（剩 10 天 = 1/3），流量仅用 10%（剩 90%） -> 时间受限
		res := CalculateUpgradeCredit(UpgradeCreditInput{
			SourceOrderID:        1001,
			SourceSubscriptionID: 2001,
			SourcePaidPoints:     3000,
			SourceStartsAt:       1000,
			SourceExpiresAt:      1000 + 30*day,
			SourceQuotaBytes:     100 * 1024 * 1024 * 1024,
			SourceUsedBytes:      10 * 1024 * 1024 * 1024,
			TargetPrice:          5000,
			QuotedAt:             1000 + 20*day,
			QuoteExpiresAt:       1000 + 20*day + 300,
		})
		require.Equal(t, LimitingFactorTime, res.LimitingFactor)
		require.Equal(t, int32(3333), res.TimeRatioBps)
		require.Equal(t, int32(9000), res.TrafficRatioBps)
		require.Equal(t, int64(1000), res.RawCreditPoints)
		require.Equal(t, int64(1000), res.CreditPoints)
		require.Equal(t, int64(4000), res.PayablePoints)
	})

	t.Run("流量受限折抵", func(t *testing.T) {
		// 30 天套餐，仅用 5 天（剩 25 天 = 5/6），但流量用了 80%（剩 20%） -> 流量受限
		res := CalculateUpgradeCredit(UpgradeCreditInput{
			SourceOrderID:        1002,
			SourceSubscriptionID: 2002,
			SourcePaidPoints:     3000,
			SourceStartsAt:       1000,
			SourceExpiresAt:      1000 + 30*day,
			SourceQuotaBytes:     100 * 1024 * 1024 * 1024,
			SourceUsedBytes:      80 * 1024 * 1024 * 1024,
			TargetPrice:          5000,
			QuotedAt:             1000 + 5*day,
			QuoteExpiresAt:       1000 + 5*day + 300,
		})
		require.Equal(t, LimitingFactorTraffic, res.LimitingFactor)
		require.Equal(t, int32(8333), res.TimeRatioBps)
		require.Equal(t, int32(2000), res.TrafficRatioBps)
		require.Equal(t, int64(600), res.RawCreditPoints)
		require.Equal(t, int64(600), res.CreditPoints)
		require.Equal(t, int64(4400), res.PayablePoints)
	})

	t.Run("免费发放或原单无实付折抵为0", func(t *testing.T) {
		res := CalculateUpgradeCredit(UpgradeCreditInput{
			SourceOrderID:        0,
			SourceSubscriptionID: 2003,
			SourcePaidPoints:     3000,
			SourceStartsAt:       1000,
			SourceExpiresAt:      1000 + 30*day,
			SourceQuotaBytes:     100 * 1024 * 1024 * 1024,
			SourceUsedBytes:      0,
			TargetPrice:          5000,
			QuotedAt:             1000 + 1*day,
			QuoteExpiresAt:       1000 + 1*day + 300,
		})
		require.Equal(t, LimitingFactorFreeGrant, res.LimitingFactor)
		require.Zero(t, res.SourcePaidPoints)
		require.Zero(t, res.RawCreditPoints)
		require.Zero(t, res.CreditPoints)
		require.Equal(t, int64(5000), res.PayablePoints)
	})

	t.Run("残值大于目标价时不倒找钱实付为0", func(t *testing.T) {
		// 年付原价 10000 剩一半（rawCredit = 5000），升级目标价 3000 -> credit = 3000, payable = 0
		res := CalculateUpgradeCredit(UpgradeCreditInput{
			SourceOrderID:        1004,
			SourceSubscriptionID: 2004,
			SourcePaidPoints:     10000,
			SourceStartsAt:       1000,
			SourceExpiresAt:      1000 + 360*day,
			SourceQuotaBytes:     0, // 不限流量
			SourceUsedBytes:      999999,
			TargetPrice:          3000,
			QuotedAt:             1000 + 180*day,
			QuoteExpiresAt:       1000 + 180*day + 300,
		})
		require.Equal(t, LimitingFactorTime, res.LimitingFactor)
		require.Equal(t, int32(5000), res.TimeRatioBps)
		require.Equal(t, int32(10000), res.TrafficRatioBps)
		require.Equal(t, int64(5000), res.RawCreditPoints)
		require.Equal(t, int64(3000), res.CreditPoints)
		require.Zero(t, res.PayablePoints)
	})

	t.Run("耗尽与10TB大数防溢出边界", func(t *testing.T) {
		// 10TB 配额 * 365天秒数（约 3.46e20，超过 int64 上限 9.22e18）
		res := CalculateUpgradeCredit(UpgradeCreditInput{
			SourceOrderID:        1005,
			SourceSubscriptionID: 2005,
			SourcePaidPoints:     36500,
			SourceStartsAt:       1000,
			SourceExpiresAt:      1000 + 365*day,
			SourceQuotaBytes:     10 * tb,
			SourceUsedBytes:      3 * tb, // 剩 70%，时间剩 50% -> 时间受限
			TargetPrice:          50000,
			QuotedAt:             1000 + 182*day,
			QuoteExpiresAt:       1000 + 182*day + 300,
		})
		require.Equal(t, LimitingFactorTime, res.LimitingFactor)
		// floor(36500 * 183 / 365) = 18300
		require.Equal(t, int64(18300), res.RawCreditPoints)
		require.Equal(t, int64(18300), res.CreditPoints)
		require.Equal(t, int64(31700), res.PayablePoints)

		// 流量耗尽
		exhausted := CalculateUpgradeCredit(UpgradeCreditInput{
			SourceOrderID:        1006,
			SourceSubscriptionID: 2006,
			SourcePaidPoints:     10000,
			SourceStartsAt:       1000,
			SourceExpiresAt:      1000 + 30*day,
			SourceQuotaBytes:     10 * tb,
			SourceUsedBytes:      12 * tb,
			TargetPrice:          5000,
			QuotedAt:             1000 + 5*day,
			QuoteExpiresAt:       1000 + 5*day + 300,
		})
		require.Equal(t, LimitingFactorExhausted, exhausted.LimitingFactor)
		require.Zero(t, exhausted.CreditPoints)
		require.Equal(t, int64(5000), exhausted.PayablePoints)
	})
}
