package model

import (
	"time"

	"github.com/go-blade/pkg/snowflake"
)

const (
	// WebhookDriverFeishu 飞书机器人驱动。
	WebhookDriverFeishu = "FEISHU"
	// WebhookDriverDingTalk 钉钉机器人驱动。
	WebhookDriverDingTalk = "DINGTALK"
	// WebhookDriverWeCom 企业微信机器人驱动。
	WebhookDriverWeCom = "WECOM"
	// WebhookDriverGeneric 通用 HTTP Webhook 驱动。
	WebhookDriverGeneric = "GENERIC_WEBHOOK"
)

// IsValidWebhookDriver 校验 Webhook 驱动类型是否受支持。
func IsValidWebhookDriver(driver string) bool {
	return driver == WebhookDriverFeishu ||
		driver == WebhookDriverDingTalk ||
		driver == WebhookDriverWeCom ||
		driver == WebhookDriverGeneric
}

// NotifWebhookChannel 租户级 Webhook / IM 机器人通道配置实体，映射数据库表 `blade_notif_webhook_channel`。
type NotifWebhookChannel struct {
	ID                 snowflake.ID `gorm:"primaryKey;column:id;autoIncrement:false" json:"id"`
	Name               string       `gorm:"column:name;type:varchar(128);not null;uniqueIndex:uq_notif_webhook_name" json:"name"`
	Driver             string       `gorm:"column:driver;type:varchar(32);not null" json:"driver"`
	EndpointURLEnc     []byte       `gorm:"column:endpoint_url_enc;type:bytea;not null" json:"-"`
	EndpointHostMasked string       `gorm:"column:endpoint_host_masked;type:varchar(255);not null;default:''" json:"endpoint_host_masked"`
	SigningSecretEnc   []byte       `gorm:"column:signing_secret_enc;type:bytea" json:"-"`
	CustomHeadersEnc   []byte       `gorm:"column:custom_headers_enc;type:bytea" json:"-"`
	KeyID              string       `gorm:"column:key_id;type:varchar(64);not null;default:''" json:"key_id"`
	EventCodesJSON     string       `gorm:"column:event_codes_json;type:text;not null;default:'[]'" json:"event_codes_json"`
	LastTestedAt       *time.Time   `gorm:"column:last_tested_at" json:"last_tested_at,omitempty"`
	LastTestOK         *bool        `gorm:"column:last_test_ok" json:"last_test_ok,omitempty"`
	LastTestSummary    string       `gorm:"column:last_test_summary;type:varchar(500);not null;default:''" json:"last_test_summary"`
	LockVersion        int64        `gorm:"column:lock_version;not null;default:1" json:"lock_version"`
	TenantID           string       `gorm:"column:tenant_id;type:varchar(12);not null;uniqueIndex:uq_notif_webhook_name" json:"tenant_id"`
	CreateUser         snowflake.ID `gorm:"column:create_user;not null;default:0" json:"create_user"`
	CreateDept         snowflake.ID `gorm:"column:create_dept;not null;default:0" json:"create_dept"`
	CreateTime         time.Time    `gorm:"column:create_time;not null;autoCreateTime" json:"create_time"`
	UpdateUser         snowflake.ID `gorm:"column:update_user;not null;default:0" json:"update_user"`
	UpdateTime         time.Time    `gorm:"column:update_time;not null;autoUpdateTime" json:"update_time"`
	// Status 1=启用、2=停用（刻意不设 GORM default:1，避免合法状态写零值）
	Status    int16 `gorm:"column:status;type:smallint;not null" json:"status"`
	IsDeleted int16 `gorm:"column:is_deleted;type:smallint;not null;default:0" json:"is_deleted"`
}

// TableName 指定租户级 Webhook 通道配置表名。
func (NotifWebhookChannel) TableName() string {
	return "blade_notif_webhook_channel"
}
