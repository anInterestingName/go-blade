// Package model 定义商城业务模型与持久化约束。
package model

import (
	"time"

	"github.com/go-blade/pkg/snowflake"
)

// ServiceBinding 保存服务 SKU 当前引用的已发布权益。
type ServiceBinding struct {
	// SKUID 同时标识关系和所附属的规格。
	SKUID snowflake.ID `gorm:"column:sku_id;primaryKey;autoIncrement:false"`
	// ProviderCode 是内部注册表的稳定标识。
	ProviderCode string
	// VersionID 是交付方的不可变版本标识。
	VersionID string
	// DisplayJSON 是从已核验版本获得的安全展示快照。
	DisplayJSON string `gorm:"column:display_json;type:json"`
	// TenantID 是所属规格的租户。
	TenantID string
	// CreateUser 是首次绑定人。
	CreateUser snowflake.ID
	// CreateTime 是首次绑定时间。
	CreateTime time.Time
	// UpdateUser 是最近绑定人。
	UpdateUser snowflake.ID
	// UpdateTime 是最近绑定时间。
	UpdateTime time.Time
}

// TableName 返回规格权益绑定关系表。
func (ServiceBinding) TableName() string { return "blade_commerce_service_binding" }
