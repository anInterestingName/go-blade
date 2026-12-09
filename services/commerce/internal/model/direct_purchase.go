// Package model 定义商城商品在线直付与组合支付意图持久化模型及状态/原因码常量。
package model

import (
	"time"

	"github.com/go-blade/pkg/snowflake"
)

const (
	// DirectPayPointsPerYuan 锁定全平台直付固定兑换比例（1 元 = 100 余额单位，1 单位 = 1 分）。
	DirectPayPointsPerYuan int64 = 100
	// DirectPayMinCashAmountFen 单笔直付现金实付下限（1 分 = ¥0.01）。
	DirectPayMinCashAmountFen int64 = 1
	// DirectPayMaxCashAmountFen 单笔直付现金实付上限（100,000,000 分 = ¥1,000,000.00）。
	DirectPayMaxCashAmountFen int64 = 100_000_000
	// DirectPayMaxUnpaidPerBuyer 单买家在途未支付直付意图数量上限。
	DirectPayMaxUnpaidPerBuyer = 5

	// DirectPurchaseStateUnpaid 表示已生成支付单等待买家付款。
	DirectPurchaseStateUnpaid = "UNPAID"
	// DirectPurchaseStateClosed 表示买家主动取消或超时关闭未支付意图。
	DirectPurchaseStateClosed = "CLOSED"
	// DirectPurchaseStatePaidPendingFulfill 表示渠道已实收现金，待原子成交或兜底转余额。
	DirectPurchaseStatePaidPendingFulfill = "PAID_PENDING_FULFILL"
	// DirectPurchaseStateCompleted 表示实收后已自动成交并生成商品订单。
	DirectPurchaseStateCompleted = "COMPLETED"
	// DirectPurchaseStateFallbackCredited 表示实收瞬间成交条件未满足，现金已安全留存买家余额。
	DirectPurchaseStateFallbackCredited = "FALLBACK_CREDITED"

	// FallbackReasonOutOfStock 表示实收瞬间卡密库存已被其他买家买光。
	FallbackReasonOutOfStock = "OUT_OF_STOCK"
	// FallbackReasonSaleChanged 表示等付期间商品价格或成交条件版本发生变化。
	FallbackReasonSaleChanged = "SALE_CHANGED"
	// FallbackReasonNotSaleable 表示等付期间商品、规格或类目已下架/停售。
	FallbackReasonNotSaleable = "NOT_SALEABLE"
	// FallbackReasonInsufficientBalance 表示组合支付等付期间余额被其他端并发花掉。
	FallbackReasonInsufficientBalance = "INSUFFICIENT_BALANCE"
	// FallbackReasonVPNConflict 表示 VPN 销售总开关关闭或等付期间产生订阅冲突。
	FallbackReasonVPNConflict = "VPN_CONFLICT"
	// FallbackReasonFileUnavailable 表示电子资料绑定版本异常缺失。
	FallbackReasonFileUnavailable = "FILE_UNAVAILABLE"
	// FallbackReasonAccountFrozen 表示支付等待期间买家余额账户被冻结。
	FallbackReasonAccountFrozen = "ACCOUNT_FROZEN"
	// FallbackReasonQuoteExpired 表示升级折抵报价单在渠道实收确认时已过期。
	FallbackReasonQuoteExpired = "QUOTE_EXPIRED"

	// OrderSceneRecharge 表示主动余额充值收款场景。
	OrderSceneRecharge = "RECHARGE"
	// OrderSceneDirectPurchase 表示商品在线直付收款场景。
	OrderSceneDirectPurchase = "DIRECT_PURCHASE"
)

// DirectPurchase 保存商品在线直付或余额组合支付的意图与自动成交/兜底快照，映射表 `blade_commerce_direct_purchase`。
type DirectPurchase struct {
	// ID 表示雪花主键。
	ID snowflake.ID `gorm:"column:id;type:bigint;primaryKey;autoIncrement:false;not null" json:"id"`
	// RechargeID 1:1 关联收款单 blade_commerce_recharge_order.id。
	RechargeID snowflake.ID `gorm:"column:recharge_id;type:bigint;not null" json:"recharge_id"`
	// BuyerID 表示买家用户 ID。
	BuyerID snowflake.ID `gorm:"column:buyer_id;type:bigint;not null" json:"buyer_id"`
	// BuyerDeptID 表示下单时买家部门快照。
	BuyerDeptID snowflake.ID `gorm:"column:buyer_dept_id;type:bigint;not null;default:0" json:"buyer_dept_id"`
	// ProductID 表示目标商品 ID。
	ProductID snowflake.ID `gorm:"column:product_id;type:bigint;not null" json:"product_id"`
	// SKUID 表示目标规格 ID。
	SKUID snowflake.ID `gorm:"column:sku_id;type:bigint;not null" json:"sku_id"`
	// SaleRevision 表示下单时规格成交条件版本号。
	SaleRevision int64 `gorm:"column:sale_revision;type:bigint;not null" json:"sale_revision"`
	// DeliveryType 表示交付类型（CARD / FILE / SERVICE）。
	DeliveryType string `gorm:"column:delivery_type;type:varchar(8);not null" json:"delivery_type"`
	// ProductName 表示下单时商品名快照。
	ProductName string `gorm:"column:product_name;type:varchar(200);not null" json:"product_name"`
	// SKUName 表示下单时规格名快照。
	SKUName string `gorm:"column:sku_name;type:varchar(200);not null" json:"sku_name"`
	// Quantity 表示购买份数。
	Quantity int32 `gorm:"column:quantity;type:int;not null" json:"quantity"`
	// UnitPoints 表示下单时单价（单位=分）。
	UnitPoints int64 `gorm:"column:unit_points;type:bigint;not null" json:"unit_points"`
	// TotalPoints 表示商品总价（单位=分）。
	TotalPoints int64 `gorm:"column:total_points;type:bigint;not null" json:"total_points"`
	// UseBalance 表示是否启用余额优先抵扣组合支付。
	UseBalance bool `gorm:"column:use_balance;type:boolean;not null;default:false" json:"use_balance"`
	// ExpectedBalancePoints 表示下单时预期抵扣余额（纯直付为 0）。
	ExpectedBalancePoints int64 `gorm:"column:expected_balance_points;type:bigint;not null;default:0" json:"expected_balance_points"`
	// CashPoints 表示现金折算余额（固定 1:1 等于 CashAmountFen）。
	CashPoints int64 `gorm:"column:cash_points;type:bigint;not null" json:"cash_points"`
	// CashAmountFen 表示渠道现金实付人民币分（>= 1）。
	CashAmountFen int64 `gorm:"column:cash_amount_fen;type:bigint;not null" json:"cash_amount_fen"`
	// CashMethod 表示支付方式（ALIPAY / WECHAT）。
	CashMethod string `gorm:"column:cash_method;type:varchar(16);not null" json:"cash_method"`
	// VPNConfirmation 表示 SERVICE(VPN) 购买预检令牌快照。
	VPNConfirmation string `gorm:"column:vpn_confirmation;type:varchar(128);not null;default:''" json:"vpn_confirmation"`
	// OriginalPoints 表示折抵前商品原价积分。
	OriginalPoints int64 `gorm:"column:original_points;type:bigint;not null;default:0" json:"original_points"`
	// CreditPoints 表示升级折抵减免积分。
	CreditPoints int64 `gorm:"column:credit_points;type:bigint;not null;default:0" json:"credit_points"`
	// CreditSourceOrderID 表示升级折抵来源原订单 ID。
	CreditSourceOrderID *snowflake.ID `gorm:"column:credit_source_order_id;type:bigint" json:"credit_source_order_id"`
	// CreditSourceSubscriptionID 表示升级折抵来源源订阅 ID。
	CreditSourceSubscriptionID *snowflake.ID `gorm:"column:credit_source_subscription_id;type:bigint" json:"credit_source_subscription_id"`
	// CreditDetailJSON 表示升级折抵计算明细 JSON 快照。
	CreditDetailJSON string `gorm:"column:credit_detail_json;type:text;not null;default:''" json:"credit_detail_json"`
	// QuoteExpiresAt 表示升级报价单锁定过期 UTC 时间。
	QuoteExpiresAt *time.Time `gorm:"column:quote_expires_at;precision:3" json:"quote_expires_at"`
	// VPNChangeAction 表示 VPN 套餐变更动作。
	VPNChangeAction string `gorm:"column:vpn_change_action;type:varchar(16);not null;default:''" json:"vpn_change_action"`
	// IntentState 表示意图状态（UNPAID / CLOSED / PAID_PENDING_FULFILL / COMPLETED / FALLBACK_CREDITED）。
	IntentState string `gorm:"column:intent_state;type:varchar(24);not null;default:'UNPAID'" json:"intent_state"`
	// OrderID 表示自动成交后回写的 blade_commerce_order.id。
	OrderID *snowflake.ID `gorm:"column:order_id;type:bigint" json:"order_id"`
	// FallbackReason 表示未成交转余额原因码。
	FallbackReason string `gorm:"column:fallback_reason;type:varchar(64);not null;default:''" json:"fallback_reason"`
	// FulfillAttempts 表示自动成交/重试累计尝试次数。
	FulfillAttempts int32 `gorm:"column:fulfill_attempts;type:int;not null;default:0" json:"fulfill_attempts"`
	// FulfilledAt 表示到达 COMPLETED 或 FALLBACK_CREDITED 的 UTC 时间。
	FulfilledAt *time.Time `gorm:"column:fulfilled_at;precision:3" json:"fulfilled_at"`
	// TenantID 表示经营租户 ID。
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null" json:"tenant_id"`
	// CreateUser 表示创建人。
	CreateUser snowflake.ID `gorm:"column:create_user;type:bigint;not null;default:0" json:"create_user"`
	// CreateDept 表示创建部门。
	CreateDept snowflake.ID `gorm:"column:create_dept;type:bigint;not null;default:0" json:"create_dept"`
	// CreateTime 表示创建时间（UTC）。
	CreateTime time.Time `gorm:"column:create_time;precision:3;not null;autoCreateTime:false" json:"create_time"`
	// UpdateUser 表示最近更新人。
	UpdateUser snowflake.ID `gorm:"column:update_user;type:bigint;not null;default:0" json:"update_user"`
	// UpdateTime 表示最近更新时间（UTC）。
	UpdateTime time.Time `gorm:"column:update_time;precision:3;not null;autoUpdateTime:false" json:"update_time"`
	// Status 表示记录状态（固定 1）。
	Status int16 `gorm:"column:status;type:smallint;not null;default:1" json:"status"`
	// IsDeleted 表示逻辑删除标记（0 正常、1 删除）。
	IsDeleted int16 `gorm:"column:is_deleted;type:smallint;not null;default:0" json:"is_deleted"`
}

// TableName 返回 DirectPurchase 的固定表名。
func (DirectPurchase) TableName() string { return "blade_commerce_direct_purchase" }
