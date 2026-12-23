package model

import (
	"time"

	"github.com/go-blade/pkg/snowflake"
)

const (
	// NotifDispatchAccepted 表示事件已幂等受理待异步分发。
	NotifDispatchAccepted = "ACCEPTED"
	// NotifDispatchDispatched 表示事件已完成受众投递。
	NotifDispatchDispatched = "DISPATCHED"
	// NotifDispatchPartialFailed 表示事件部分通道或接收人投递失败。
	NotifDispatchPartialFailed = "PARTIAL_FAILED"
	// NotifDispatchFailed 表示事件分发失败。
	NotifDispatchFailed = "FAILED"

	// NotifDeliveryPending 表示投递记录待处理。
	NotifDeliveryPending = "PENDING"
	// NotifDeliverySent 表示投递成功。
	NotifDeliverySent = "SENT"
	// NotifDeliverySuppressed 表示被偏好、免打扰、频控或通道不可用策略抑制。
	NotifDeliverySuppressed = "SUPPRESSED"
	// NotifDeliveryFailed 表示投递失败待重试。
	NotifDeliveryFailed = "FAILED"
	// NotifDeliveryDeadLetter 表示达到重试上限进入死信。
	NotifDeliveryDeadLetter = "DEAD_LETTER"

	// NotifEmailDigestImmediate 表示立即发送邮件。
	NotifEmailDigestImmediate = "IMMEDIATE"
	// NotifEmailDigest5M 表示按 5 分钟窗口聚合邮件摘要。
	NotifEmailDigest5M = "DIGEST_5M"
	// NotifEmailDigest1H 表示按 1 小时窗口聚合邮件摘要。
	NotifEmailDigest1H = "DIGEST_1H"
)

// NotifEventRecord 统一通知事件接入幂等记录实体，映射数据库表 `blade_notif_event_record`。
type NotifEventRecord struct {
	ID                     snowflake.ID `gorm:"primaryKey;column:id;autoIncrement:false" json:"id"`
	IdempotencyKey         string       `gorm:"column:idempotency_key;type:varchar(128);not null;uniqueIndex:uq_notif_event_idempotency" json:"idempotency_key"`
	EventCode              string       `gorm:"column:event_code;type:varchar(64);not null" json:"event_code"`
	SourceService          string       `gorm:"column:source_service;type:varchar(64);not null;default:''" json:"source_service"`
	BizType                string       `gorm:"column:biz_type;type:varchar(64);not null;default:''" json:"biz_type"`
	BizID                  snowflake.ID `gorm:"column:biz_id;not null;default:0" json:"biz_id"`
	Priority               string       `gorm:"column:priority;type:varchar(8);not null;default:'P1'" json:"priority"`
	AudienceJSON           string       `gorm:"column:audience_json;type:text;not null;default:'{}'" json:"audience_json"`
	VarsJSON               string       `gorm:"column:vars_json;type:text;not null;default:'{}'" json:"vars_json"`
	LocaleHint             string       `gorm:"column:locale_hint;type:varchar(16);not null;default:''" json:"locale_hint"`
	DispatchState          string       `gorm:"column:dispatch_state;type:varchar(24);not null;default:'ACCEPTED'" json:"dispatch_state"`
	ResolvedRecipientCount int32        `gorm:"column:resolved_recipient_count;not null;default:0" json:"resolved_recipient_count"`
	ErrorSummary           string       `gorm:"column:error_summary;type:varchar(500);not null;default:''" json:"error_summary"`
	TraceID                string       `gorm:"column:trace_id;type:varchar(64);not null;default:''" json:"trace_id"`
	PayloadDigest          string       `gorm:"column:payload_digest;type:varchar(64);not null;default:''" json:"payload_digest"`
	TenantID               string       `gorm:"column:tenant_id;type:varchar(12);not null;uniqueIndex:uq_notif_event_idempotency" json:"tenant_id"`
	CreateUser             snowflake.ID `gorm:"column:create_user;not null;default:0" json:"create_user"`
	CreateDept             snowflake.ID `gorm:"column:create_dept;not null;default:0" json:"create_dept"`
	CreateTime             time.Time    `gorm:"column:create_time;not null;autoCreateTime" json:"create_time"`
	UpdateUser             snowflake.ID `gorm:"column:update_user;not null;default:0" json:"update_user"`
	UpdateTime             time.Time    `gorm:"column:update_time;not null;autoUpdateTime" json:"update_time"`
	Status                 int16        `gorm:"column:status;type:smallint;not null;default:1" json:"status"`
	IsDeleted              int16        `gorm:"column:is_deleted;type:smallint;not null;default:0" json:"is_deleted"`
}

// TableName 指定通知事件接入幂等记录表名。
func (NotifEventRecord) TableName() string {
	return "blade_notif_event_record"
}

// NotifTemplate 统一多渠道通知模板租户覆写实体，映射数据库表 `blade_notif_template`。
type NotifTemplate struct {
	ID           snowflake.ID `gorm:"primaryKey;column:id;autoIncrement:false" json:"id"`
	EventCode    string       `gorm:"column:event_code;type:varchar(64);not null;uniqueIndex:uq_notif_template_key" json:"event_code"`
	Channel      string       `gorm:"column:channel;type:varchar(24);not null;uniqueIndex:uq_notif_template_key" json:"channel"`
	Locale       string       `gorm:"column:locale;type:varchar(16);not null;uniqueIndex:uq_notif_template_key" json:"locale"`
	TitleTpl     string       `gorm:"column:title_tpl;type:varchar(255);not null;default:''" json:"title_tpl"`
	BodyTpl      string       `gorm:"column:body_tpl;type:text;not null;default:''" json:"body_tpl"`
	ActionURLTpl string       `gorm:"column:action_url_tpl;type:varchar(256);not null;default:''" json:"action_url_tpl"`
	Format       string       `gorm:"column:format;type:varchar(16);not null;default:'TEXT'" json:"format"`
	LockVersion  int64        `gorm:"column:lock_version;not null;default:1" json:"lock_version"`
	TenantID     string       `gorm:"column:tenant_id;type:varchar(12);not null;uniqueIndex:uq_notif_template_key" json:"tenant_id"`
	CreateUser   snowflake.ID `gorm:"column:create_user;not null;default:0" json:"create_user"`
	CreateDept   snowflake.ID `gorm:"column:create_dept;not null;default:0" json:"create_dept"`
	CreateTime   time.Time    `gorm:"column:create_time;not null;autoCreateTime" json:"create_time"`
	UpdateUser   snowflake.ID `gorm:"column:update_user;not null;default:0" json:"update_user"`
	UpdateTime   time.Time    `gorm:"column:update_time;not null;autoUpdateTime" json:"update_time"`
	Status       int16        `gorm:"column:status;type:smallint;not null;default:1" json:"status"`
	IsDeleted    int16        `gorm:"column:is_deleted;type:smallint;not null;default:0" json:"is_deleted"`
}

// TableName 指定多渠道通知模板覆写表名。
func (NotifTemplate) TableName() string {
	return "blade_notif_template"
}

// NotifDelivery 全渠道脱敏投递审计实体，映射数据库表 `blade_notif_delivery`。
type NotifDelivery struct {
	ID              snowflake.ID `gorm:"primaryKey;column:id;autoIncrement:false" json:"id"`
	EventRecordID   snowflake.ID `gorm:"column:event_record_id;not null" json:"event_record_id"`
	EventCode       string       `gorm:"column:event_code;type:varchar(64);not null" json:"event_code"`
	Channel         string       `gorm:"column:channel;type:varchar(24);not null" json:"channel"`
	TargetType      string       `gorm:"column:target_type;type:varchar(24);not null;default:'USER'" json:"target_type"`
	TargetID        snowflake.ID `gorm:"column:target_id;not null;default:0" json:"target_id"`
	TargetMasked    string       `gorm:"column:target_masked;type:varchar(128);not null;default:''" json:"target_masked"`
	DeliveryStatus  string       `gorm:"column:delivery_status;type:varchar(24);not null;default:'PENDING'" json:"delivery_status"`
	SuppressReason  string       `gorm:"column:suppress_reason;type:varchar(48);not null;default:''" json:"suppress_reason"`
	RetryCount      int32        `gorm:"column:retry_count;not null;default:0" json:"retry_count"`
	ErrorCode       string       `gorm:"column:error_code;type:varchar(64);not null;default:''" json:"error_code"`
	ErrorMessage    string       `gorm:"column:error_message;type:varchar(500);not null;default:''" json:"error_message"`
	ProviderReceipt string       `gorm:"column:provider_receipt;type:varchar(128);not null;default:''" json:"provider_receipt"`
	LatencyMs       int32        `gorm:"column:latency_ms;not null;default:0" json:"latency_ms"`
	TraceID         string       `gorm:"column:trace_id;type:varchar(64);not null;default:''" json:"trace_id"`
	LastAttemptAt   *time.Time   `gorm:"column:last_attempt_at" json:"last_attempt_at,omitempty"`
	TenantID        string       `gorm:"column:tenant_id;type:varchar(12);not null" json:"tenant_id"`
	CreateUser      snowflake.ID `gorm:"column:create_user;not null;default:0" json:"create_user"`
	CreateDept      snowflake.ID `gorm:"column:create_dept;not null;default:0" json:"create_dept"`
	CreateTime      time.Time    `gorm:"column:create_time;not null;autoCreateTime" json:"create_time"`
	UpdateUser      snowflake.ID `gorm:"column:update_user;not null;default:0" json:"update_user"`
	UpdateTime      time.Time    `gorm:"column:update_time;not null;autoUpdateTime" json:"update_time"`
	Status          int16        `gorm:"column:status;type:smallint;not null;default:1" json:"status"`
	IsDeleted       int16        `gorm:"column:is_deleted;type:smallint;not null;default:0" json:"is_deleted"`
}

// TableName 指定全渠道投递审计表名。
func (NotifDelivery) TableName() string {
	return "blade_notif_delivery"
}
