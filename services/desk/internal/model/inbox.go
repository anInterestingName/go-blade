// Package model 定义协同工作台服务的数据持久化模型（通知公告、个人定向收件箱与订阅偏好）。
package model

import (
	"time"

	"github.com/go-blade/pkg/snowflake"
)

const (
	// InboxEventPaymentRefundPending 表示等待运营审核的充值退款待办通知事件类型。
	InboxEventPaymentRefundPending = "PAYMENT_REFUND_PENDING"
	// InboxEventPaymentRefundResult 表示发往买家的充值退款审批结果通知事件类型。
	InboxEventPaymentRefundResult = "PAYMENT_REFUND_RESULT"
	// InboxEventDirectPurchaseFallback 表示发往买家的商品直付未成交兜底转余额通知事件类型。
	InboxEventDirectPurchaseFallback = "DIRECT_PURCHASE_FALLBACK"

	// InboxBizTypePaymentRefund 表示关联业务单据类型为充值退款单。
	InboxBizTypePaymentRefund = "PAYMENT_REFUND"
	// InboxBizTypeDirectPurchaseFallback 表示关联业务单据类型为直付兜底转余额意图单。
	InboxBizTypeDirectPurchaseFallback = "DIRECT_PURCHASE_FALLBACK"

	// InboxActionStatusOpen 表示待协同处理的待办通知状态。
	InboxActionStatusOpen = "OPEN"
	// InboxActionStatusHandled 表示已由任一有权限运营或撤销流程闭环归档的通知状态。
	InboxActionStatusHandled = "HANDLED"
	// InboxActionStatusInfo 表示纯告知型通知状态（无需多人协同消红点）。
	InboxActionStatusInfo = "INFO"

	// InboxChannelMaskInbox 表示站内工作台收件箱推送通道位掩码。
	InboxChannelMaskInbox int16 = 1
	// InboxChannelMaskEmail 表示预留邮件通知通道位掩码。
	InboxChannelMaskEmail int16 = 2
)

// KnownInboxEventTypes 返回已注册的全部个人定向通知事件类型有序列表。
func KnownInboxEventTypes() []string {
	return []string{
		InboxEventPaymentRefundPending,
		InboxEventPaymentRefundResult,
		InboxEventDirectPurchaseFallback,
	}
}

// IsValidInboxEventType 校验事件类型是否属于受支持的个人定向通知事件域。
func IsValidInboxEventType(eventType string) bool {
	return eventType == InboxEventPaymentRefundPending ||
		eventType == InboxEventPaymentRefundResult ||
		eventType == InboxEventDirectPurchaseFallback
}

// IsValidInboxActionStatus 校验收件箱协同状态是否合法。
func IsValidInboxActionStatus(actionStatus string) bool {
	return actionStatus == InboxActionStatusOpen ||
		actionStatus == InboxActionStatusHandled ||
		actionStatus == InboxActionStatusInfo
}

// InboxItem 工作台个人定向通知收件箱实体，映射数据库表 `blade_desk_inbox`。
type InboxItem struct {
	// ID 雪花主键 ID
	ID snowflake.ID `gorm:"primaryKey;column:id;autoIncrement:false" json:"id"`
	// RecipientUserID 接收人用户主键 ID
	RecipientUserID snowflake.ID `gorm:"column:recipient_user_id;not null;uniqueIndex:uq_desk_inbox_idempotent" json:"recipient_user_id"`
	// EventType 事件类型（PAYMENT_REFUND_PENDING / PAYMENT_REFUND_RESULT）
	EventType string `gorm:"column:event_type;type:varchar(48);not null;uniqueIndex:uq_desk_inbox_idempotent" json:"event_type"`
	// BizType 关联业务实体类型（如 PAYMENT_REFUND）
	BizType string `gorm:"column:biz_type;type:varchar(32);not null;uniqueIndex:uq_desk_inbox_idempotent" json:"biz_type"`
	// BizID 关联业务单据雪花主键 ID
	BizID snowflake.ID `gorm:"column:biz_id;not null;uniqueIndex:uq_desk_inbox_idempotent" json:"biz_id"`
	// Title 通知标题（脱敏纯文本）
	Title string `gorm:"column:title;type:varchar(200);not null" json:"title"`
	// Summary 通知摘要（脱敏纯文本）
	Summary string `gorm:"column:summary;type:varchar(500);not null;default:''" json:"summary"`
	// ActionURL 点击跳转前端路由
	ActionURL string `gorm:"column:action_url;type:varchar(256);not null;default:''" json:"action_url"`
	// ActionStatus 协同状态（OPEN / HANDLED / INFO）
	ActionStatus string `gorm:"column:action_status;type:varchar(16);not null;default:'OPEN'" json:"action_status"`
	// HandledBy 闭环处理人用户 ID（可空）
	HandledBy *snowflake.ID `gorm:"column:handled_by" json:"handled_by,omitempty"`
	// HandledByName 处理人展示名快照
	HandledByName string `gorm:"column:handled_by_name;type:varchar(100);not null;default:''" json:"handled_by_name"`
	// HandledAt 闭环归档 UTC 时间
	HandledAt *time.Time `gorm:"column:handled_at" json:"handled_at,omitempty"`
	// HandleResult 处理结论（APPROVED / REJECTED / BUYER_CANCELLED）
	HandleResult string `gorm:"column:handle_result;type:varchar(32);not null;default:''" json:"handle_result"`
	// IsRead 是否已读
	IsRead bool `gorm:"column:is_read;not null;default:false" json:"is_read"`
	// ReadTime 首次已读 UTC 时间
	ReadTime *time.Time `gorm:"column:read_time" json:"read_time,omitempty"`
	// ChannelMask 已触发通道位掩码（1=INBOX，预留 2=EMAIL）
	ChannelMask int16 `gorm:"column:channel_mask;type:smallint;not null;default:1" json:"channel_mask"`
	// TenantID 所属租户编号
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null;uniqueIndex:uq_desk_inbox_idempotent" json:"tenant_id"`
	// CreateUser 创建人主键 ID（系统投递写 0）
	CreateUser snowflake.ID `gorm:"column:create_user;not null;default:0" json:"create_user"`
	// CreateDept 创建时部门主键 ID
	CreateDept snowflake.ID `gorm:"column:create_dept;not null;default:0" json:"create_dept"`
	// CreateTime 创建时间（UTC）
	CreateTime time.Time `gorm:"column:create_time;not null;autoCreateTime" json:"create_time"`
	// UpdateUser 最近修改人主键 ID
	UpdateUser snowflake.ID `gorm:"column:update_user;not null;default:0" json:"update_user"`
	// UpdateTime 最近修改时间（UTC）
	UpdateTime time.Time `gorm:"column:update_time;not null;autoUpdateTime" json:"update_time"`
	// Status 业务状态（1 有效）
	Status int16 `gorm:"column:status;type:smallint;not null;default:1" json:"status"`
	// IsDeleted 逻辑删除标记（0 正常，1 已删除）
	IsDeleted int16 `gorm:"column:is_deleted;type:smallint;not null;default:0" json:"is_deleted"`
}

// TableName 指定工作台个人定向收件箱数据表名。
func (InboxItem) TableName() string {
	return "blade_desk_inbox"
}

// NotificationPreference 工作台个人通知订阅偏好实体，映射数据库表 `blade_desk_notification_preference`。
type NotificationPreference struct {
	// ID 雪花主键 ID
	ID snowflake.ID `gorm:"primaryKey;column:id;autoIncrement:false" json:"id"`
	// UserID 订阅用户主键 ID
	UserID snowflake.ID `gorm:"column:user_id;not null;uniqueIndex:uq_desk_notif_pref_user_event" json:"user_id"`
	// EventType 事件类型（PAYMENT_REFUND_PENDING / PAYMENT_REFUND_RESULT）
	EventType string `gorm:"column:event_type;type:varchar(48);not null;uniqueIndex:uq_desk_notif_pref_user_event" json:"event_type"`
	// InboxEnabled 是否开启工作台站内通知（刻意不设 GORM default:true，防止写入 false 时被零值跳过）
	InboxEnabled bool `gorm:"column:inbox_enabled;not null" json:"inbox_enabled"`
	// EmailEnabled 预留邮件通知开关
	EmailEnabled bool `gorm:"column:email_enabled;not null;default:false" json:"email_enabled"`
	// TenantID 所属租户编号
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null;uniqueIndex:uq_desk_notif_pref_user_event" json:"tenant_id"`
	// CreateUser 创建人主键 ID
	CreateUser snowflake.ID `gorm:"column:create_user;not null;default:0" json:"create_user"`
	// CreateDept 创建时部门主键 ID
	CreateDept snowflake.ID `gorm:"column:create_dept;not null;default:0" json:"create_dept"`
	// CreateTime 创建时间（UTC）
	CreateTime time.Time `gorm:"column:create_time;not null;autoCreateTime" json:"create_time"`
	// UpdateUser 最近修改人主键 ID
	UpdateUser snowflake.ID `gorm:"column:update_user;not null;default:0" json:"update_user"`
	// UpdateTime 最近修改时间（UTC）
	UpdateTime time.Time `gorm:"column:update_time;not null;autoUpdateTime" json:"update_time"`
	// Status 业务状态（1 有效）
	Status int16 `gorm:"column:status;type:smallint;not null;default:1" json:"status"`
	// IsDeleted 逻辑删除标记（0 正常，1 已删除）
	IsDeleted int16 `gorm:"column:is_deleted;type:smallint;not null;default:0" json:"is_deleted"`
}

// TableName 指定工作台个人通知订阅偏好数据表名。
func (NotificationPreference) TableName() string {
	return "blade_desk_notification_preference"
}
