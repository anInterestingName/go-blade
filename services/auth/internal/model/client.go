// Package model 定义认证域的客户端目录和操作记录。
package model

import (
	"time"

	"github.com/go-blade/pkg/snowflake"
)

// ClientRecord 维护不可变的租户、记录和 Hydra 标识映射，不保存明文凭据。
type ClientRecord struct {
	// ID 雪花主键标识。
	ID snowflake.ID `gorm:"primaryKey"`
	// TenantID 记录所属租户。
	TenantID string `gorm:"size:12;not null;index"`
	// ClientID 不可变的协议客户端标识。
	ClientID string `gorm:"size:100;not null;uniqueIndex"`
	// Metadata 不含凭据的协议元数据。
	Metadata string `gorm:"type:text;not null"`
	// TokenPolicy 保存已经确认同步的协议策略，空对象保留 Hydra 继承规则。
	TokenPolicy string `gorm:"type:jsonb;not null;default:'{}'"`
	// Revision 乐观并发修订号。
	Revision int64
	// State 可回查的持久化操作状态。
	State string `gorm:"size:20"`
	// OperationKey 稳定且不可复用于其他请求的操作键。
	OperationKey string `gorm:"size:80"`
	// OperationAction 最近一次协议操作类型。
	OperationAction string `gorm:"size:20"`
	// LeaseUntil 排他操作租约的到期秒数。
	LeaseUntil int64
	// CreateUser 创建人 ID，0 表示历史未知或系统主体。
	CreateUser snowflake.ID `gorm:"column:create_user;not null;default:0"`
	// CreateDept 创建时部门 ID，0 表示历史未知或无部门。
	CreateDept snowflake.ID `gorm:"column:create_dept;not null;default:0"`
	// CreateTime 创建时间，历史记录无法还原时为 NULL。
	CreateTime *time.Time `gorm:"column:create_time;precision:3;autoCreateTime"`
	// UpdateUser 最近修改人 ID，0 表示历史未知或系统主体。
	UpdateUser snowflake.ID `gorm:"column:update_user;not null;default:0"`
	// UpdateTime 最近修改时间，历史记录无法还原时为 NULL。
	UpdateTime *time.Time `gorm:"column:update_time;precision:3;autoUpdateTime"`
}

// TableName 返回客户端目录表名。
func (ClientRecord) TableName() string { return "blade_auth_client" }

// ClientOperation 保存幂等请求摘要与状态，响应不持久化 secret。
type ClientOperation struct {
	// ID 雪花主键标识。
	ID snowflake.ID `gorm:"primaryKey"`
	// TenantID 记录所属租户。
	TenantID string `gorm:"size:12;not null;uniqueIndex:uk_client_operation"`
	// OperationKey 稳定且不可复用于其他请求的操作键。
	OperationKey string `gorm:"size:80;not null;uniqueIndex:uk_client_operation"`
	// RecordID 关联的本地客户端目录标识。
	RecordID snowflake.ID
	// RequestHash 不含凭据的原请求摘要。
	RequestHash string `gorm:"size:64"`
	// RequestBody 保存不含凭据的原始白名单请求，供故障恢复。
	RequestBody string `gorm:"type:text"`
	// State 可回查的持久化操作状态。
	State string `gorm:"size:20"`
	// ActorID 发起操作的用户标识。
	ActorID snowflake.ID
}

// TableName 返回客户端操作表名。
func (ClientOperation) TableName() string { return "blade_auth_client_operation" }
