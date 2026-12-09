package order

import (
	"math/big"
	"strconv"

	v1 "github.com/go-blade/api/proto/commerce/v1"
)

const (
	// LimitingFactorFreeGrant 表示源订阅为免费发放或原单已退款/无实付，折抵金额固定为 0。
	LimitingFactorFreeGrant = "FREE_GRANT"
	// LimitingFactorExhausted 表示源订阅剩余时间或剩余流量已耗尽，折抵金额固定为 0。
	LimitingFactorExhausted = "EXHAUSTED"
	// LimitingFactorTime 表示按剩余时间比例折抵（时间率 <= 流量率，或不限流量）。
	LimitingFactorTime = "TIME"
	// LimitingFactorTraffic 表示按剩余流量比例折抵（流量率 < 时间率）。
	LimitingFactorTraffic = "TRAFFIC"
)

// UpgradeCreditInput 描述计算升档折抵所需的时间、流量与价格输入参数。
type UpgradeCreditInput struct {
	SourceOrderID        int64
	SourceSubscriptionID int64
	SourcePaidPoints     int64
	SourceStartsAt       int64
	SourceExpiresAt      int64
	SourceQuotaBytes     int64
	SourceUsedBytes      int64
	TargetPrice          int64
	QuotedAt             int64
	QuoteExpiresAt       int64
}

// UpgradeCreditResult 保存升档折抵的纯整数计算结果与明细字段。
type UpgradeCreditResult struct {
	SourceOrderID        int64  `json:"source_order_id"`
	SourceSubscriptionID int64  `json:"source_subscription_id"`
	SourcePaidPoints     int64  `json:"source_paid_points"`
	SourceStartsAt       int64  `json:"source_starts_at"`
	SourceExpiresAt      int64  `json:"source_expires_at"`
	RemainingSeconds     int64  `json:"remaining_seconds"`
	TotalSeconds         int64  `json:"total_seconds"`
	SourceQuotaBytes     int64  `json:"source_quota_bytes"`
	SourceUsedBytes      int64  `json:"source_used_bytes"`
	RemainingBytes       int64  `json:"remaining_bytes"`
	TimeRatioBps         int32  `json:"time_ratio_bps"`
	TrafficRatioBps      int32  `json:"traffic_ratio_bps"`
	LimitingFactor       string `json:"limiting_factor"`
	RawCreditPoints      int64  `json:"raw_credit_points"`
	CreditPoints         int64  `json:"credit_points"`
	OriginalPoints       int64  `json:"original_points"`
	PayablePoints        int64  `json:"payable_points"`
	QuotedAt             int64  `json:"quoted_at"`
	QuoteExpiresAt       int64  `json:"quote_expires_at"`
}

// ToProto 将升档折抵明细转换为 Protobuf 响应结构。
func (r UpgradeCreditResult) ToProto() *v1.UpgradeCreditBreakdown {
	sourceOrderID := "0"
	if r.SourceOrderID > 0 {
		sourceOrderID = strconv.FormatInt(r.SourceOrderID, 10)
	}
	sourceSubID := "0"
	if r.SourceSubscriptionID > 0 {
		sourceSubID = strconv.FormatInt(r.SourceSubscriptionID, 10)
	}
	return &v1.UpgradeCreditBreakdown{
		SourceOrderId:        sourceOrderID,
		SourceSubscriptionId: sourceSubID,
		SourcePaidPoints:     strconv.FormatInt(r.SourcePaidPoints, 10),
		SourceStartsAt:       r.SourceStartsAt,
		SourceExpiresAt:      r.SourceExpiresAt,
		RemainingSeconds:     r.RemainingSeconds,
		TotalSeconds:         r.TotalSeconds,
		SourceQuotaBytes:     strconv.FormatInt(r.SourceQuotaBytes, 10),
		SourceUsedBytes:      strconv.FormatInt(r.SourceUsedBytes, 10),
		RemainingBytes:       strconv.FormatInt(r.RemainingBytes, 10),
		TimeRatioBps:         r.TimeRatioBps,
		TrafficRatioBps:      r.TrafficRatioBps,
		LimitingFactor:       r.LimitingFactor,
		RawCreditPoints:      strconv.FormatInt(r.RawCreditPoints, 10),
		CreditPoints:         strconv.FormatInt(r.CreditPoints, 10),
		OriginalPoints:       strconv.FormatInt(r.OriginalPoints, 10),
		PayablePoints:        strconv.FormatInt(r.PayablePoints, 10),
		QuotedAt:             r.QuotedAt,
		QuoteExpiresAt:       r.QuoteExpiresAt,
	}
}

// CalculateUpgradeCredit 使用 math/big 纯整数运算计算升档折抵，避免浮点误差与 10TB 大数溢出。
func CalculateUpgradeCredit(in UpgradeCreditInput) UpgradeCreditResult {
	targetPrice := in.TargetPrice
	if targetPrice < 0 {
		targetPrice = 0
	}
	totalSeconds := in.SourceExpiresAt - in.SourceStartsAt
	if totalSeconds < 0 {
		totalSeconds = 0
	}
	remainingSeconds := in.SourceExpiresAt - in.QuotedAt
	if remainingSeconds < 0 {
		remainingSeconds = 0
	}
	if totalSeconds > 0 && remainingSeconds > totalSeconds {
		remainingSeconds = totalSeconds
	}
	quotaBytes := in.SourceQuotaBytes
	if quotaBytes < 0 {
		quotaBytes = 0
	}
	usedBytes := in.SourceUsedBytes
	if usedBytes < 0 {
		usedBytes = 0
	}
	var remainingBytes int64
	if quotaBytes > 0 {
		remainingBytes = quotaBytes - usedBytes
		if remainingBytes < 0 {
			remainingBytes = 0
		}
		if remainingBytes > quotaBytes {
			remainingBytes = quotaBytes
		}
	}

	timeRatioBps := ratioBps(remainingSeconds, totalSeconds)
	trafficRatioBps := int32(10000)
	if quotaBytes > 0 {
		trafficRatioBps = ratioBps(remainingBytes, quotaBytes)
	}

	paidPoints := in.SourcePaidPoints
	if in.SourceOrderID <= 0 || paidPoints <= 0 {
		paidPoints = 0
	}

	out := UpgradeCreditResult{
		SourceOrderID:        max(in.SourceOrderID, 0),
		SourceSubscriptionID: max(in.SourceSubscriptionID, 0),
		SourcePaidPoints:     paidPoints,
		SourceStartsAt:       in.SourceStartsAt,
		SourceExpiresAt:      in.SourceExpiresAt,
		RemainingSeconds:     remainingSeconds,
		TotalSeconds:         totalSeconds,
		SourceQuotaBytes:     quotaBytes,
		SourceUsedBytes:      usedBytes,
		RemainingBytes:       remainingBytes,
		TimeRatioBps:         timeRatioBps,
		TrafficRatioBps:      trafficRatioBps,
		OriginalPoints:       targetPrice,
		QuotedAt:             in.QuotedAt,
		QuoteExpiresAt:       in.QuoteExpiresAt,
	}

	if paidPoints == 0 {
		out.LimitingFactor = LimitingFactorFreeGrant
		out.RawCreditPoints = 0
		out.CreditPoints = 0
		out.PayablePoints = targetPrice
		return out
	}

	if totalSeconds <= 0 || remainingSeconds <= 0 || (quotaBytes > 0 && remainingBytes <= 0) {
		out.LimitingFactor = LimitingFactorExhausted
		out.RawCreditPoints = 0
		out.CreditPoints = 0
		out.PayablePoints = targetPrice
		return out
	}

	var rawCredit int64
	if quotaBytes == 0 {
		out.LimitingFactor = LimitingFactorTime
		rawCredit = floorMulDiv(paidPoints, remainingSeconds, totalSeconds)
	} else {
		// 比较 remainingSeconds * quotaBytes 与 remainingBytes * totalSeconds，防 int64 乘法溢出。
		timeCross := new(big.Int).Mul(big.NewInt(remainingSeconds), big.NewInt(quotaBytes))
		trafficCross := new(big.Int).Mul(big.NewInt(remainingBytes), big.NewInt(totalSeconds))
		if timeCross.Cmp(trafficCross) <= 0 {
			out.LimitingFactor = LimitingFactorTime
			rawCredit = floorMulDiv(paidPoints, remainingSeconds, totalSeconds)
		} else {
			out.LimitingFactor = LimitingFactorTraffic
			rawCredit = floorMulDiv(paidPoints, remainingBytes, quotaBytes)
		}
	}

	credit := rawCredit
	if credit > targetPrice {
		credit = targetPrice
	}
	if credit < 0 {
		credit = 0
	}
	out.RawCreditPoints = rawCredit
	out.CreditPoints = credit
	out.PayablePoints = targetPrice - credit
	return out
}

func floorMulDiv(value, num, den int64) int64 {
	if value <= 0 || num <= 0 || den <= 0 {
		return 0
	}
	prod := new(big.Int).Mul(big.NewInt(value), big.NewInt(num))
	quot := new(big.Int).Div(prod, big.NewInt(den))
	if !quot.IsInt64() {
		return value
	}
	res := quot.Int64()
	if res < 0 {
		return 0
	}
	return res
}

func ratioBps(num, den int64) int32 {
	if num <= 0 || den <= 0 {
		return 0
	}
	if num >= den {
		return 10000
	}
	bps := floorMulDiv(10000, num, den)
	if bps > 10000 {
		return 10000
	}
	return int32(bps)
}
