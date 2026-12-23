package model

import (
	"time"

	"github.com/go-blade/pkg/snowflake"
)

const (
	// DigestStateCollecting 表示摘要桶正在收集待聚合条目。
	DigestStateCollecting = "COLLECTING"
	// DigestStateFlushing 表示摘要桶已被 Worker 认领，正在事务外投递。
	DigestStateFlushing = "FLUSHING"
	// DigestStateSent 表示摘要桶已成功发出。
	DigestStateSent = "SENT"
	// DigestStateFailed 表示摘要桶投递失败。
	DigestStateFailed = "FAILED"

	// MaxDigestItems 单个摘要桶 items_json 最多保留的脱敏明细条数，超出部分仅累加 overflow_count。
	MaxDigestItems = 50
)

// NotifDigestBucket 邮件与 Webhook 摘要聚合桶实体，映射数据库表 `blade_notif_digest_bucket`。
type NotifDigestBucket struct {
	ID            snowflake.ID `gorm:"primaryKey;column:id;autoIncrement:false" json:"id"`
	BucketKey     string       `gorm:"column:bucket_key;type:varchar(192);not null" json:"bucket_key"`
	Channel       string       `gorm:"column:channel;type:varchar(24);not null" json:"channel"`
	TargetType    string       `gorm:"column:target_type;type:varchar(24);not null;default:'USER'" json:"target_type"`
	TargetID      snowflake.ID `gorm:"column:target_id;not null;default:0" json:"target_id"`
	EventCode     string       `gorm:"column:event_code;type:varchar(64);not null" json:"event_code"`
	DigestMode    string       `gorm:"column:digest_mode;type:varchar(16);not null;default:'DIGEST_5M'" json:"digest_mode"`
	WindowEndAt   time.Time    `gorm:"column:window_end_at;not null" json:"window_end_at"`
	ItemCount     int32        `gorm:"column:item_count;not null;default:0" json:"item_count"`
	OverflowCount int32        `gorm:"column:overflow_count;not null;default:0" json:"overflow_count"`
	ItemsJSON     string       `gorm:"column:items_json;type:text;not null;default:'[]'" json:"items_json"`
	BucketState   string       `gorm:"column:bucket_state;type:varchar(16);not null;default:'COLLECTING'" json:"bucket_state"`
	TenantID      string       `gorm:"column:tenant_id;type:varchar(12);not null" json:"tenant_id"`
	CreateUser    snowflake.ID `gorm:"column:create_user;not null;default:0" json:"create_user"`
	CreateDept    snowflake.ID `gorm:"column:create_dept;not null;default:0" json:"create_dept"`
	CreateTime    time.Time    `gorm:"column:create_time;not null;autoCreateTime" json:"create_time"`
	UpdateUser    snowflake.ID `gorm:"column:update_user;not null;default:0" json:"update_user"`
	UpdateTime    time.Time    `gorm:"column:update_time;not null;autoUpdateTime" json:"update_time"`
	Status        int16        `gorm:"column:status;type:smallint;not null;default:1" json:"status"`
	IsDeleted     int16        `gorm:"column:is_deleted;type:smallint;not null;default:0" json:"is_deleted"`
}

// TableName 指定摘要聚合桶表名。
func (NotifDigestBucket) TableName() string {
	return "blade_notif_digest_bucket"
}
