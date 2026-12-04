// Package model 定义商城业务模型与持久化约束。
package model

import (
	"time"

	"github.com/go-blade/pkg/snowflake"
)

// FulfillmentTask 保存成交权益快照及可恢复的派发状态。
type FulfillmentTask struct {
	// ID 是交付方接收和回查时使用的稳定履约 ID。
	ID snowflake.ID `gorm:"primaryKey;autoIncrement:false"`
	// OrderID 关联同租户订单。
	OrderID snowflake.ID
	// BuyerID 表示成交买家。
	BuyerID snowflake.ID
	// ProviderCode 是成交时选定的交付方。
	ProviderCode string
	// VersionID 是成交时引用的不可变权益版本。
	VersionID string
	// Quantity 是成交数量。
	Quantity int32
	// DisplayJSON 是成交权益的安全展示快照。
	DisplayJSON string `gorm:"column:display_json;type:json"`
	// State 记录本地待派发或交付方持久结果。
	State int32
	// ResourceID 是交付方确认交付后的安全资源标识。
	ResourceID string
	// FailureCode 是确认未交付的业务原因码。
	FailureCode string
	// NextAttempt 是下次处理时间或领取租约到期时间，全部处理完成后为空。
	NextAttempt *time.Time
	// LeaseToken 是领取任务时生成的 CAS 标识。
	LeaseToken snowflake.ID
	// TenantID 继承成交订单的租户。
	TenantID string
	// CreateTime 为结算时刻。
	CreateTime time.Time `gorm:"autoCreateTime:false"`
	// UpdateTime 为最近一次派发状态变更时间。
	UpdateTime time.Time `gorm:"autoUpdateTime:false"`
}

// TableName 返回持久履约任务表。
func (FulfillmentTask) TableName() string { return "blade_commerce_fulfillment_task" }
