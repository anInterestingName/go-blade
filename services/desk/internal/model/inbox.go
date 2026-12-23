// Package model 定义协同工作台服务的数据持久化模型（通知公告、个人定向收件箱与订阅偏好）。
package model

import (
	"context"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/snowflake"
)

const (
	inboxCleanupWatermarkKeyPrefix = "blade:desk:inbox:cleanup_wm:"
	inboxCleanupWatermarkLuaScript = `
local cur = tonumber(redis.call('GET', KEYS[1]) or '0')
local nextVal = tonumber(ARGV[1])
if nextVal > cur then
  redis.call('SET', KEYS[1], tostring(nextVal))
  return nextVal
end
return cur
`
)

var (
	inboxCleanupWatermarkMu sync.RWMutex
	inboxCleanupWatermarks  = make(map[string]int64)
)

func inboxCleanupWatermarkKey(tenantID string) string {
	return inboxCleanupWatermarkKeyPrefix + strings.TrimSpace(tenantID)
}

func recordLocalInboxCleanupWatermark(tenantID string, seq int64) {
	if tenantID == "" || seq <= 0 {
		return
	}
	inboxCleanupWatermarkMu.Lock()
	if seq > inboxCleanupWatermarks[tenantID] {
		inboxCleanupWatermarks[tenantID] = seq
	}
	inboxCleanupWatermarkMu.Unlock()
}

func getLocalInboxCleanupWatermark(tenantID string) int64 {
	if tenantID == "" {
		return 0
	}
	inboxCleanupWatermarkMu.RLock()
	val := inboxCleanupWatermarks[tenantID]
	inboxCleanupWatermarkMu.RUnlock()
	return val
}

// RecordInboxCleanupWatermark 按租户单调推进已清理收件箱记录的最大 sync_seq 水位线。
// 优先持久化至 Redis 共享键 blade:desk:inbox:cleanup_wm:{tenant_id}（多副本一致），
// 无 Redis 环境（如离线单测）回退至按租户隔离的进程内映射。
func RecordInboxCleanupWatermark(ctx context.Context, tenantID string, seq int64) {
	tid := strings.TrimSpace(tenantID)
	if tid == "" || seq <= 0 {
		return
	}
	recordLocalInboxCleanupWatermark(tid, seq)

	client, err := redis.GetRedis()
	if err != nil || client == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if res, evalErr := client.EvalCtx(ctx, inboxCleanupWatermarkLuaScript, []string{inboxCleanupWatermarkKey(tid)}, strconv.FormatInt(seq, 10)); evalErr == nil {
		if parsed, ok := res.(int64); ok && parsed > 0 {
			recordLocalInboxCleanupWatermark(tid, parsed)
		}
	}
}

// GetInboxCleanupWatermark 返回指定租户记录的收件箱清理边界最大 sync_seq。
// 优先读取 Redis 共享水位线并与进程内缓存取较大值，杜绝多副本脑裂与跨租户污染。
func GetInboxCleanupWatermark(ctx context.Context, tenantID string) int64 {
	tid := strings.TrimSpace(tenantID)
	if tid == "" {
		return 0
	}
	localVal := getLocalInboxCleanupWatermark(tid)

	client, err := redis.GetRedis()
	if err != nil || client == nil {
		return localVal
	}
	if ctx == nil {
		ctx = context.Background()
	}
	raw, getErr := client.GetCtx(ctx, inboxCleanupWatermarkKey(tid))
	if getErr != nil || strings.TrimSpace(raw) == "" {
		return localVal
	}
	remoteVal, parseErr := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	if parseErr != nil || remoteVal <= 0 {
		return localVal
	}
	if remoteVal > localVal {
		recordLocalInboxCleanupWatermark(tid, remoteVal)
		return remoteVal
	}
	return localVal
}

const (
	// InboxEventPaymentRefundPending 表示等待运营审核的充值退款待办通知事件类型。
	InboxEventPaymentRefundPending = "PAYMENT_REFUND_PENDING"
	// InboxEventPaymentRefundResult 表示发往买家的充值退款审批结果通知事件类型。
	InboxEventPaymentRefundResult = "PAYMENT_REFUND_RESULT"
	// InboxEventDirectPurchaseFallback 表示发往买家的下单未成交已转余额通知事件类型。
	InboxEventDirectPurchaseFallback = "DIRECT_PURCHASE_FALLBACK"

	// InboxBizTypePaymentRefund 表示关联业务单据类型为充值退款单。
	InboxBizTypePaymentRefund = "PAYMENT_REFUND"
	// InboxBizTypeDirectPurchaseFallback 表示关联业务单据类型为未成交已转余额订单。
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
	// SyncSeq 单调递增增量同步游标
	SyncSeq int64 `gorm:"column:sync_seq;not null;default:0" json:"sync_seq"`
	// EventCode 统一通知事件编码（如 commerce.refund.pending）
	EventCode string `gorm:"column:event_code;type:varchar(64);not null;default:''" json:"event_code"`
	// Priority 通知优先级（P0 / P1 / P2）
	Priority string `gorm:"column:priority;type:varchar(8);not null;default:'P1'" json:"priority"`
	// GroupKey 通知分组聚合键
	GroupKey string `gorm:"column:group_key;type:varchar(128);not null;default:''" json:"group_key"`
	// MetadataJSON 脱敏结构化摘要 JSON（严禁敏感凭据）
	MetadataJSON string `gorm:"column:metadata_json;type:text;not null;default:'{}'" json:"metadata_json"`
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
	// EmailEnabled 邮件通知开关
	EmailEnabled bool `gorm:"column:email_enabled;not null;default:false" json:"email_enabled"`
	// EmailDigestMode 邮件摘要聚合模式（IMMEDIATE | DIGEST_5M | DIGEST_1H）
	EmailDigestMode string `gorm:"column:email_digest_mode;type:varchar(16);not null;default:'IMMEDIATE'" json:"email_digest_mode"`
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
