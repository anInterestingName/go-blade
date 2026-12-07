// Package model 定义商城租户级策略的持久化模型。
package model

import (
	"time"

	"github.com/go-blade/pkg/snowflake"
)

// ShopPolicy 保存一个租户的默认兑换须知、买家端库存展示与货架展示策略。
type ShopPolicy struct {
	ID                    snowflake.ID `gorm:"primaryKey;autoIncrement:false"`                                                               // ID 是服务端生成的主键。
	DefaultExchangeNotice string       `gorm:"type:text;not null"`                                                                           // DefaultExchangeNotice 是自定义默认正文。
	StockDisplayMode      string       `gorm:"type:varchar(16);not null;default:'exact'"`                                                    // StockDisplayMode 是买家端卡密库存展示模式。
	LowStockThreshold     int32        `gorm:"not null;default:5"`                                                                           // LowStockThreshold 是买家端卡密低库存阈值。
	ShelfDisplayMode      string       `gorm:"column:shelf_display_mode;type:varchar(16);not null;default:'flat'" json:"shelf_display_mode"` // ShelfDisplayMode 是买家端货架展示模式：flat（默认）或 grouped。
	LockVersion           int64        // LockVersion 是并发编辑版本。
	TenantID              string       // TenantID 是经过授权的租户。
	CreateUser            snowflake.ID // CreateUser 是创建人。
	CreateDept            snowflake.ID // CreateDept 是创建时部门。
	CreateTime            time.Time    `gorm:"autoCreateTime:false"` // CreateTime 是毫秒精度 UTC 创建时间。
	UpdateUser            snowflake.ID // UpdateUser 是最近修改人。
	UpdateTime            time.Time    `gorm:"autoUpdateTime:false"` // UpdateTime 是毫秒精度 UTC 修改时间。
	Status                int16        // Status 固定为启用。
	IsDeleted             int16        // IsDeleted 表示逻辑删除状态。
}

// TableName 返回租户级兑换须知表名。
func (ShopPolicy) TableName() string { return "blade_commerce_shop_policy" }
