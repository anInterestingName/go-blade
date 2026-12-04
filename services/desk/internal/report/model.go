// Package report 提供Desk托管的独立报表目录、受控设计与jsreport适配。
package report

import (
	"time"

	"github.com/go-blade/pkg/snowflake"
)

// Record 保存稳定租户目录和CAS修订，不保存引擎凭据。
type Record struct {
	// ID 雪花主键标识。
	ID snowflake.ID `gorm:"primaryKey"`
	// TenantID 记录所属租户。
	TenantID string `gorm:"size:12;not null;uniqueIndex:uk_report_create;index"`
	// CreationKey 新建目录时的稳定幂等键。
	CreationKey string `gorm:"size:80;not null;uniqueIndex:uk_report_create"`
	// Name 报表或客户端的展示名称。
	Name string `gorm:"size:100"`
	// Content 当前已提交并经过白名单验证的HTML模板。
	Content string `gorm:"type:text"`
	// Revision 乐观并发修订号。
	Revision int64
	// State 可回查的持久化操作状态。
	State string `gorm:"size:24"`
	// OperationKey 稳定且不可复用于其他请求的操作键。
	OperationKey string `gorm:"size:80"`
	// OperationOwner 未完成保存的原操作者标识。
	OperationOwner snowflake.ID
	// PendingName 用于故障恢复的原保存名称。
	PendingName string `gorm:"size:100"`
	// PendingContent 用于故障恢复的原保存内容。
	PendingContent string `gorm:"type:text"`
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

// TableName 返回报表目录表名。
func (Record) TableName() string { return "blade_report" }

// Session 仅保存随机会话的摘要，并绑定当前访问令牌身份。
type Session struct {
	// Digest 带服务端密钥的验证码或随机会话摘要。
	Digest string `gorm:"primaryKey;size:64"`
	// TenantID 记录所属租户。
	TenantID string `gorm:"size:12;not null;index"`
	// UserID 关联的认证用户标识。
	UserID snowflake.ID
	// ReportID 会话绑定的稳定报表标识。
	ReportID snowflake.ID
	// Revision 乐观并发修订号。
	Revision int64
	// TokenID 会话绑定的访问令牌JTI。
	TokenID string `gorm:"size:255"`
	// ExpiresAt 凭证或窗口的到期Unix秒数。
	ExpiresAt int64
}

// TableName 返回短效设计会话表名。
func (Session) TableName() string { return "blade_report_design_session" }
