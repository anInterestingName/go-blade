package model

import (
	"time"

	"github.com/go-blade/pkg/snowflake"
)

// NotifUserState 用户通知水位线与免打扰设置实体，映射数据库表 `blade_notif_user_state`。
type NotifUserState struct {
	// ID 雪花主键 ID
	ID snowflake.ID `gorm:"primaryKey;column:id;autoIncrement:false" json:"id"`
	// UserID 用户主键 ID
	UserID snowflake.ID `gorm:"column:user_id;not null;uniqueIndex:uq_notif_user_state_tenant_user" json:"user_id"`
	// NoticeReadWatermark 公告全部已读水位线（UTC 时间；为空表示尚未执行过全部已读）
	NoticeReadWatermark *time.Time `gorm:"column:notice_read_watermark" json:"notice_read_watermark,omitempty"`
	// QuietHoursEnabled 是否启用免打扰时段
	QuietHoursEnabled bool `gorm:"column:quiet_hours_enabled;not null;default:false" json:"quiet_hours_enabled"`
	// QuietStartMin 免打扰开始时间（距当日 00:00 的分钟数；刻意不设 GORM default:1320，防止写入 00:00 被零值覆盖）
	QuietStartMin int16 `gorm:"column:quiet_start_min;type:smallint;not null" json:"quiet_start_min"`
	// QuietEndMin 免打扰结束时间（距当日 00:00 的分钟数；刻意不设 GORM default:480，防止写入 00:00 被零值覆盖）
	QuietEndMin int16 `gorm:"column:quiet_end_min;type:smallint;not null" json:"quiet_end_min"`
	// Timezone IANA 时区名称
	Timezone string `gorm:"column:timezone;type:varchar(64);not null;default:'Asia/Shanghai'" json:"timezone"`
	// TenantID 所属租户编号
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null;uniqueIndex:uq_notif_user_state_tenant_user" json:"tenant_id"`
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

// TableName 指定用户通知水位线与免打扰设置数据表名。
func (NotifUserState) TableName() string {
	return "blade_notif_user_state"
}

// NoticeRead 公告读扩散用户已读明细实体，映射数据库表 `blade_notice_read`。
type NoticeRead struct {
	// ID 雪花主键 ID
	ID snowflake.ID `gorm:"primaryKey;column:id;autoIncrement:false" json:"id"`
	// UserID 用户主键 ID
	UserID snowflake.ID `gorm:"column:user_id;not null;uniqueIndex:uq_notice_read_tenant_user_notice" json:"user_id"`
	// NoticeID 公告主键 ID
	NoticeID snowflake.ID `gorm:"column:notice_id;not null;uniqueIndex:uq_notice_read_tenant_user_notice;index:ix_notice_read_notice" json:"notice_id"`
	// ReadTime 首次已读时间（UTC）
	ReadTime time.Time `gorm:"column:read_time;not null" json:"read_time"`
	// TenantID 所属租户编号
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null;uniqueIndex:uq_notice_read_tenant_user_notice;index:ix_notice_read_notice" json:"tenant_id"`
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

// TableName 指定公告读扩散已读明细数据表名。
func (NoticeRead) TableName() string {
	return "blade_notice_read"
}
