// Package database 提供 GORM 数据库连接配置、基础模型契约、多租户隔离、自动审计与行级数据权限驱动支持。
package database

import (
	"time"

	"github.com/go-blade/pkg/snowflake"
)

// BaseEntity 全局业务表通用写模型基础字段。
// 对齐 AGENTS.md §3.5.1/§3.5.2 持久化契约：主键及创建/更新主体统一使用 snowflake.ID，
// 状态与逻辑删除标记统一使用 int16。
type BaseEntity struct {
	// ID 雪花主键 ID
	ID snowflake.ID `gorm:"column:id;type:bigint;primaryKey;autoIncrement:false;not null" json:"id"`
	// CreateUser 创建人 ID（0 表示系统或未登录匿名主体）
	CreateUser snowflake.ID `gorm:"column:create_user;type:bigint;not null;default:0" json:"create_user"`
	// CreateDept 创建时部门 ID（0 表示无部门）
	CreateDept snowflake.ID `gorm:"column:create_dept;type:bigint;not null;default:0" json:"create_dept"`
	// CreateTime 创建时间
	CreateTime time.Time `gorm:"column:create_time;precision:3;not null;autoCreateTime" json:"create_time"`
	// UpdateUser 最近修改人 ID
	UpdateUser snowflake.ID `gorm:"column:update_user;type:bigint;not null;default:0" json:"update_user"`
	// UpdateTime 最近修改时间
	UpdateTime time.Time `gorm:"column:update_time;precision:3;not null;autoUpdateTime" json:"update_time"`
	// Status 业务状态（默认值为 1，需在业务写入或表默认约束中明确语义）
	Status int16 `gorm:"column:status;type:smallint;not null;default:1" json:"status"`
	// IsDeleted 逻辑删除标记（0:正常，1:已删除）
	IsDeleted int16 `gorm:"column:is_deleted;type:smallint;not null;default:0" json:"is_deleted"`
}

// TenantEntity 租户业务表通用写模型基础字段（在 BaseEntity 基础上增加租户归属列 TenantID）。
type TenantEntity struct {
	BaseEntity
	// TenantID 所属租户编号
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null;default:'000000';index" json:"tenant_id"`
}
