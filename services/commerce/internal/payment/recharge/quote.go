// Package recharge 提供自定义金额充值纯整数计价与满额阶梯加赠计算引擎。
package recharge

import (
	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/services/commerce/internal/payment/configuration"
)

const (
	// PricingModePackage 表示按固定推荐档位计价。
	PricingModePackage = "PACKAGE"
	// PricingModeCustom 表示按买家自定义金额计价。
	PricingModeCustom = "CUSTOM"
	// customPackageDisplayName 是自定义金额充值订单在快照中记录的统一展示名称。
	customPackageDisplayName = "自定义金额充值"
	// maxCustomTotalPoints 与推荐档位积分上限保持一致，防止账本累加溢出 int64。
	maxCustomTotalPoints int64 = 10_000_000_000_000_000
)

// CustomQuote 保存自定义金额充值经纯整数计算得到的权威积分明细。
type CustomQuote = configuration.CustomQuote

// CalculateCustomQuote 使用 math/big.Int 纯整数算术计算自定义金额充值的基础积分、满额阶梯加赠与总积分。
func CalculateCustomQuote(amountFen int64, policy *v1.CustomRechargePolicy, enabledPackages []*v1.RechargePackage) (CustomQuote, error) {
	return configuration.CalculateCustomQuote(amountFen, policy, enabledPackages)
}
