// Package events 定义跨微服务通过消息队列传输的领域事件主题常量与事件载荷契约（DTO）。
// 本包仅依赖 Go 标准库，避免与 pkg 模块产生循环依赖。
package events

import (
	"encoding/json"
	"fmt"
	"strconv"
)

// TopicRBACChanged RBAC 角色菜单或用户权限发生变更时的标准跨服务广播主题名称。
const TopicRBACChanged = "blade.system.rbac.changed"

// TopicNoticePublished 协同工作台发布或更新通知公告时的标准跨服务实时广播主题名称。
const TopicNoticePublished = "blade.desk.notice.published"

// TopicInboxPushed 协同工作台向指定接收人推送个人定向通知时的标准跨服务实时事件主题名称。
const TopicInboxPushed = "blade.desk.inbox.pushed"

// TopicInboxResolved 协同工作台按业务单据归档待办通知并消除关联接收人红点时的标准跨服务实时事件主题名称。
const TopicInboxResolved = "blade.desk.inbox.resolved"

// ID 定义跨服务事件载荷中使用的 64 位雪花整型标识类型。
// 在执行 JSON 序列化时自动转为十进制字符串以防止前端 JavaScript 精度截断，反序列化兼容字符串与数字输入。
type ID int64

// MarshalJSON 将 ID 序列化为符合 JSON 规范的十进制字符串格式。
func (i ID) MarshalJSON() ([]byte, error) {
	return json.Marshal(strconv.FormatInt(int64(i), 10))
}

// UnmarshalJSON 实现 json.Unmarshaler 接口，支持从十进制字符串或整数还原为 ID。
func (i *ID) UnmarshalJSON(b []byte) error {
	if len(b) >= 2 && b[0] == '"' && b[len(b)-1] == '"' {
		var s string
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
		if s == "" {
			*i = 0
			return nil
		}
		val, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return err
		}
		*i = ID(val)
		return nil
	}

	var val int64
	if err := json.Unmarshal(b, &val); err != nil {
		return fmt.Errorf("ID must be int64 or string, got %s", string(b))
	}
	*i = ID(val)
	return nil
}

// Int64 将 ID 转换为 Go 原生 int64 类型。
func (i ID) Int64() int64 {
	return int64(i)
}

// String 将 ID 转换为十进制字符串表达。
func (i ID) String() string {
	return strconv.FormatInt(int64(i), 10)
}

// RBACChangedEvent 定义当系统角色、菜单授权或用户角色发生变更时发布的广播事件载荷。
type RBACChangedEvent struct {
	// TenantID 发生权限变更的租户编号
	TenantID string `json:"tenant_id"`
	// Action 触发变更的操作类型（如 "grant_role_menus", "save_role", "delete_roles", "save_menu", "delete_menus", "save_user", "delete_users"）
	Action string `json:"action"`
	// RoleIDs 受影响的角色主键 ID 列表（可选）
	RoleIDs []int64 `json:"role_ids,omitempty"`
	// UserIDs 受影响的用户主键 ID 列表（可选）
	UserIDs []int64 `json:"user_ids,omitempty"`
}

// NoticePublishedEvent 定义当协同工作台发布或更新通知公告时触发的实时广播事件载荷。
type NoticePublishedEvent struct {
	// ID 公告雪花主键 ID
	ID ID `json:"id"`
	// TenantID 所属租户编号
	TenantID string `json:"tenant_id"`
	// Title 公告标题
	Title string `json:"title"`
	// Category 公告分类
	Category int32 `json:"category"`
	// ReleaseTime 发布时间
	ReleaseTime string `json:"release_time"`
}

// InboxPushedRecipient 描述单条新落库个人定向收件箱通知的接收人索引。
type InboxPushedRecipient struct {
	// ID 收件箱条目雪花主键 ID
	ID ID `json:"id"`
	// RecipientUserID 接收人用户主键 ID
	RecipientUserID ID `json:"recipient_user_id"`
}

// InboxPushedEvent 定义协同工作台落库个人定向通知后触发的脱敏事件载荷（不含商户号、卡密明文、手机号或风控差额）。
type InboxPushedEvent struct {
	// TenantID 所属租户编号
	TenantID string `json:"tenant_id"`
	// EventType 事件类型（如 "PAYMENT_REFUND_PENDING"、"PAYMENT_REFUND_RESULT"）
	EventType string `json:"event_type"`
	// BizType 业务实体类型（如 "PAYMENT_REFUND"）
	BizType string `json:"biz_type"`
	// BizID 关联业务单据雪花主键 ID
	BizID ID `json:"biz_id"`
	// Title 通知标题（脱敏纯文本）
	Title string `json:"title"`
	// Summary 通知摘要（脱敏纯文本）
	Summary string `json:"summary"`
	// ActionURL 点击跳转前端路由
	ActionURL string `json:"action_url"`
	// ActionStatus 协同状态（"OPEN" / "INFO"）
	ActionStatus string `json:"action_status"`
	// CreateTime 创建时间（UTC RFC3339Nano 字符串）
	CreateTime string `json:"create_time"`
	// Recipients 本次新落库的接收人及收件箱条目列表
	Recipients []InboxPushedRecipient `json:"recipients"`
}

// InboxResolvedEvent 定义按业务单据批量归档待办通知并消除相关运营红点时触发的脱敏事件载荷。
type InboxResolvedEvent struct {
	// TenantID 所属租户编号
	TenantID string `json:"tenant_id"`
	// BizType 业务实体类型（如 "PAYMENT_REFUND"）
	BizType string `json:"biz_type"`
	// BizID 关联业务单据雪花主键 ID
	BizID ID `json:"biz_id"`
	// HandledBy 闭环处理人用户主键 ID
	HandledBy ID `json:"handled_by"`
	// HandledByName 闭环处理人展示名快照
	HandledByName string `json:"handled_by_name"`
	// HandledAt 闭环归档时间（UTC RFC3339Nano 字符串）
	HandledAt string `json:"handled_at"`
	// HandleResult 处理结论（如 "APPROVED"、"REJECTED"、"BUYER_CANCELLED"）
	HandleResult string `json:"handle_result"`
	// AffectedUserIDs 本次由 OPEN 转为 HANDLED 且需消除红点的接收人用户 ID 列表
	AffectedUserIDs []ID `json:"affected_user_ids"`
}
