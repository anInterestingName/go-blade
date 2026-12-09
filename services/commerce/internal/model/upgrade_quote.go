// Package model 定义商城 VPN 升级折抵报价单持久化模型。
package model

import (
	"time"

	"github.com/go-blade/pkg/snowflake"
)

// UpgradeQuote 保存 VPN 套餐升级时的 5 分钟折抵锁定报价单，映射表 `blade_commerce_upgrade_quote`。
type UpgradeQuote struct {
	// ID 表示雪花主键。
	ID snowflake.ID `gorm:"column:id;type:bigint;primaryKey;autoIncrement:false;not null" json:"id"`
	// QuoteToken 表示 64 位十六进制随机报价确认令牌。
	QuoteToken string `gorm:"column:quote_token;type:varchar(64);not null" json:"quote_token"`
	// BuyerID 表示买家用户 ID。
	BuyerID snowflake.ID `gorm:"column:buyer_id;type:bigint;not null" json:"buyer_id"`
	// ProductID 表示目标商品 ID。
	ProductID snowflake.ID `gorm:"column:product_id;type:bigint;not null" json:"product_id"`
	// SKUID 表示目标规格 ID。
	SKUID snowflake.ID `gorm:"column:sku_id;type:bigint;not null" json:"sku_id"`
	// SaleRevision 表示报价时规格成交条件修订版本。
	SaleRevision int64 `gorm:"column:sale_revision;type:bigint;not null" json:"sale_revision"`
	// VersionID 表示报价时绑定的 VPN 权益版本标识。
	VersionID string `gorm:"column:version_id;type:varchar(128);not null" json:"version_id"`
	// SourceSubscriptionID 表示被升级的源订阅 ID。
	SourceSubscriptionID snowflake.ID `gorm:"column:source_subscription_id;type:bigint;not null" json:"source_subscription_id"`
	// SourceOrderID 表示源订阅关联的商城订单 ID；免费发放或外部导入为 0。
	SourceOrderID snowflake.ID `gorm:"column:source_order_id;type:bigint;not null;default:0" json:"source_order_id"`
	// SourceTier 表示源套餐等级。
	SourceTier int32 `gorm:"column:source_tier;type:int;not null" json:"source_tier"`
	// TargetTier 表示目标套餐等级。
	TargetTier int32 `gorm:"column:target_tier;type:int;not null" json:"target_tier"`
	// SourceStartsAt 表示源订阅生效 Unix 秒。
	SourceStartsAt int64 `gorm:"column:source_starts_at;type:bigint;not null" json:"source_starts_at"`
	// SourceExpiresAt 表示源订阅到期 Unix 秒。
	SourceExpiresAt int64 `gorm:"column:source_expires_at;type:bigint;not null" json:"source_expires_at"`
	// SourceQuotaBytes 表示源订阅总流量配额字节数（0 表示不限）。
	SourceQuotaBytes int64 `gorm:"column:source_quota_bytes;type:bigint;not null" json:"source_quota_bytes"`
	// SourceUsedBytes 表示报价时刻源订阅已使用流量字节数。
	SourceUsedBytes int64 `gorm:"column:source_used_bytes;type:bigint;not null" json:"source_used_bytes"`
	// OriginalPoints 表示折抵前目标规格原价积分。
	OriginalPoints int64 `gorm:"column:original_points;type:bigint;not null" json:"original_points"`
	// CreditPoints 表示实际折抵减免积分。
	CreditPoints int64 `gorm:"column:credit_points;type:bigint;not null" json:"credit_points"`
	// PayablePoints 表示折抵后最终应付积分。
	PayablePoints int64 `gorm:"column:payable_points;type:bigint;not null" json:"payable_points"`
	// DetailJSON 表示折抵计算明细 JSON 快照。
	DetailJSON string `gorm:"column:detail_json;type:text;not null;default:''" json:"detail_json"`
	// QuotedAt 表示报价生成 UTC 时间。
	QuotedAt time.Time `gorm:"column:quoted_at;precision:3;not null" json:"quoted_at"`
	// ExpiresAt 表示报价锁定失效 UTC 时间（默认 QuotedAt + 5m）。
	ExpiresAt time.Time `gorm:"column:expires_at;precision:3;not null" json:"expires_at"`
	// ConsumedOrderID 表示核销该报价的商城订单 ID；未核销为空。
	ConsumedOrderID *snowflake.ID `gorm:"column:consumed_order_id;type:bigint" json:"consumed_order_id"`
	// TenantID 表示授权租户。
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null" json:"tenant_id"`
	// CreateUser 表示创建人。
	CreateUser snowflake.ID `gorm:"column:create_user;type:bigint;not null;default:0" json:"create_user"`
	// CreateDept 表示创建部门。
	CreateDept snowflake.ID `gorm:"column:create_dept;type:bigint;not null;default:0" json:"create_dept"`
	// CreateTime 表示创建时间（UTC）。
	CreateTime time.Time `gorm:"column:create_time;precision:3;not null;autoCreateTime:false" json:"create_time"`
	// UpdateUser 表示最近修改人。
	UpdateUser snowflake.ID `gorm:"column:update_user;type:bigint;not null;default:0" json:"update_user"`
	// UpdateTime 表示最近修改时间（UTC）。
	UpdateTime time.Time `gorm:"column:update_time;precision:3;not null;autoUpdateTime:false" json:"update_time"`
	// Status 表示记录状态（1 有效）。
	Status int16 `gorm:"column:status;type:smallint;not null;default:1" json:"status"`
	// IsDeleted 表示逻辑删除标记（0 正常、1 删除）。
	IsDeleted int16 `gorm:"column:is_deleted;type:smallint;not null;default:0" json:"is_deleted"`
}

// TableName 返回 UpgradeQuote 的固定表名。
func (UpgradeQuote) TableName() string { return "blade_commerce_upgrade_quote" }
