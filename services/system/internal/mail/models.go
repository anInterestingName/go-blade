// Package mail 实现系统微服务的邮件通道管理、凭据加密、两级租户策略解析、缓存失效与四段连通性诊断。
package mail

import (
	"context"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// ChannelModel 对应 blade_mail_channel 发信通道配置表（不含任何明文或密文凭据）。
type ChannelModel struct {
	ID                snowflake.ID `gorm:"column:id;type:bigint;primaryKey;autoIncrement:false;not null"`
	Name              string       `gorm:"column:name;type:varchar(80);not null"`
	Provider          string       `gorm:"column:provider;type:varchar(24);not null"`
	Preset            string       `gorm:"column:preset;type:varchar(32);not null;default:'custom'"`
	Host              string       `gorm:"column:host;type:varchar(255);not null;default:''"`
	Port              int          `gorm:"column:port;type:integer;not null;default:587"`
	SecurityMode      string       `gorm:"column:security_mode;type:varchar(24);not null;default:'STARTTLS'"`
	Username          string       `gorm:"column:username;type:varchar(255);not null;default:''"`
	FromAddress       string       `gorm:"column:from_address;type:varchar(254);not null"`
	FromName          string       `gorm:"column:from_name;type:varchar(100);not null;default:''"`
	ReplyTo           string       `gorm:"column:reply_to;type:varchar(254);not null;default:''"`
	Remark            string       `gorm:"column:remark;type:varchar(500);not null;default:''"`
	IsActive          bool         `gorm:"column:is_active;not null;default:false"`
	CredentialVersion int64        `gorm:"column:credential_version;type:bigint;not null;default:0"`
	LastTestedAt      *time.Time   `gorm:"column:last_tested_at;precision:3"`
	LastTestOK        *bool        `gorm:"column:last_test_ok"`
	LastTestSummary   string       `gorm:"column:last_test_summary;type:varchar(300);not null;default:''"`
	Revision          int64        `gorm:"column:revision;type:bigint;not null;default:1"`
	TenantID          string       `gorm:"column:tenant_id;type:varchar(12);not null"`
	CreateUser        snowflake.ID `gorm:"column:create_user;type:bigint;not null;default:0"`
	CreateDept        snowflake.ID `gorm:"column:create_dept;type:bigint;not null;default:0"`
	CreateTime        time.Time    `gorm:"column:create_time;precision:3;not null;autoCreateTime"`
	UpdateUser        snowflake.ID `gorm:"column:update_user;type:bigint;not null;default:0"`
	UpdateTime        time.Time    `gorm:"column:update_time;precision:3;not null;autoUpdateTime"`
	Status            int16        `gorm:"column:status;type:smallint;not null;default:1"`
	IsDeleted         int16        `gorm:"column:is_deleted;type:smallint;not null;default:0"`
}

// TableName 返回 blade_mail_channel 物理表名。
func (ChannelModel) TableName() string { return "blade_mail_channel" }

// CredentialModel 对应 blade_mail_credential 通道加密凭据版本表（追加不可变，按通道物理删除清理）。
type CredentialModel struct {
	ID         snowflake.ID `gorm:"column:id;type:bigint;primaryKey;autoIncrement:false;not null"`
	ChannelID  snowflake.ID `gorm:"column:channel_id;type:bigint;not null;uniqueIndex:uq_mail_credential_ver,priority:2"`
	Provider   string       `gorm:"column:provider;type:varchar(24);not null"`
	Version    int64        `gorm:"column:version;type:bigint;not null;uniqueIndex:uq_mail_credential_ver,priority:3"`
	KeyID      string       `gorm:"column:key_id;type:varchar(64);not null"`
	Ciphertext []byte       `gorm:"column:ciphertext;type:bytea;not null"`
	TenantID   string       `gorm:"column:tenant_id;type:varchar(12);not null;uniqueIndex:uq_mail_credential_ver,priority:1"`
	CreateUser snowflake.ID `gorm:"column:create_user;type:bigint;not null;default:0"`
	CreateTime time.Time    `gorm:"column:create_time;precision:3;not null;autoCreateTime"`
}

// TableName 返回 blade_mail_credential 物理表名。
func (CredentialModel) TableName() string { return "blade_mail_credential" }

// BrandProfileModel 对应 blade_mail_brand_profile 租户发信策略与品牌外观配置表。
type BrandProfileModel struct {
	ID              snowflake.ID `gorm:"column:id;type:bigint;primaryKey;autoIncrement:false;not null"`
	ChannelMode     string       `gorm:"column:channel_mode;type:varchar(24);not null;default:'INHERIT_PLATFORM'"`
	BrandName       string       `gorm:"column:brand_name;type:varchar(80);not null;default:'Blade'"`
	LogoURL         string       `gorm:"column:logo_url;type:varchar(512);not null;default:''"`
	PrimaryColor    string       `gorm:"column:primary_color;type:varchar(16);not null;default:'#1677FF'"`
	DefaultFromName string       `gorm:"column:default_from_name;type:varchar(100);not null;default:''"`
	FooterText      string       `gorm:"column:footer_text;type:varchar(500);not null;default:''"`
	SupportEmail    string       `gorm:"column:support_email;type:varchar(254);not null;default:''"`
	SupportURL      string       `gorm:"column:support_url;type:varchar(512);not null;default:''"`
	Revision        int64        `gorm:"column:revision;type:bigint;not null;default:1"`
	TenantID        string       `gorm:"column:tenant_id;type:varchar(12);not null"`
	CreateUser      snowflake.ID `gorm:"column:create_user;type:bigint;not null;default:0"`
	CreateDept      snowflake.ID `gorm:"column:create_dept;type:bigint;not null;default:0"`
	CreateTime      time.Time    `gorm:"column:create_time;precision:3;not null;autoCreateTime"`
	UpdateUser      snowflake.ID `gorm:"column:update_user;type:bigint;not null;default:0"`
	UpdateTime      time.Time    `gorm:"column:update_time;precision:3;not null;autoUpdateTime"`
	Status          int16        `gorm:"column:status;type:smallint;not null;default:1"`
	IsDeleted       int16        `gorm:"column:is_deleted;type:smallint;not null;default:0"`
}

// TableName 返回 blade_mail_brand_profile 物理表名。
func (BrandProfileModel) TableName() string { return "blade_mail_brand_profile" }

// TemplateModel 对应 blade_mail_template 邮件场景格式模板表。
type TemplateModel struct {
	ID                snowflake.ID `gorm:"column:id;type:bigint;primaryKey;autoIncrement:false;not null"`
	SceneCode         string       `gorm:"column:scene_code;type:varchar(64);not null"`
	Locale            string       `gorm:"column:locale;type:varchar(16);not null"`
	Format            string       `gorm:"column:format;type:varchar(16);not null;default:'HTML'"`
	EditMode          string       `gorm:"column:edit_mode;type:varchar(24);not null;default:'STRUCTURED'"`
	Subject           string       `gorm:"column:subject;type:varchar(200);not null"`
	StructuredPayload string       `gorm:"column:structured_payload;type:text;not null;default:'{}'"`
	CustomHTML        string       `gorm:"column:custom_html;type:text;not null;default:''"`
	CustomText        string       `gorm:"column:custom_text;type:text;not null;default:''"`
	Revision          int64        `gorm:"column:revision;type:bigint;not null;default:1"`
	TenantID          string       `gorm:"column:tenant_id;type:varchar(12);not null"`
	CreateUser        snowflake.ID `gorm:"column:create_user;type:bigint;not null;default:0"`
	CreateDept        snowflake.ID `gorm:"column:create_dept;type:bigint;not null;default:0"`
	CreateTime        time.Time    `gorm:"column:create_time;precision:3;not null;autoCreateTime"`
	UpdateUser        snowflake.ID `gorm:"column:update_user;type:bigint;not null;default:0"`
	UpdateTime        time.Time    `gorm:"column:update_time;precision:3;not null;autoUpdateTime"`
	Status            int16        `gorm:"column:status;type:smallint;not null;default:1"`
	IsDeleted         int16        `gorm:"column:is_deleted;type:smallint;not null;default:0"`
}

// TableName 返回 blade_mail_template 物理表名。
func (TemplateModel) TableName() string { return "blade_mail_template" }

// DeliveryLogModel 对应 blade_mail_delivery_log 脱敏邮件投递记录表（追加不可变，严禁存储验证码明文或敏感正文）。
type DeliveryLogModel struct {
	ID                snowflake.ID `gorm:"column:id;type:bigint;primaryKey;autoIncrement:false;not null"`
	ChannelID         snowflake.ID `gorm:"column:channel_id;type:bigint;not null;default:0"`
	ChannelName       string       `gorm:"column:channel_name;type:varchar(80);not null;default:''"`
	Provider          string       `gorm:"column:provider;type:varchar(24);not null;default:''"`
	SceneCode         string       `gorm:"column:scene_code;type:varchar(64);not null"`
	Locale            string       `gorm:"column:locale;type:varchar(16);not null;default:''"`
	Format            string       `gorm:"column:format;type:varchar(16);not null;default:''"`
	RecipientMasked   string       `gorm:"column:recipient_masked;type:varchar(254);not null"`
	SubjectPreview    string       `gorm:"column:subject_preview;type:varchar(200);not null;default:''"`
	SendStatus        string       `gorm:"column:send_status;type:varchar(16);not null"`
	ErrorStage        string       `gorm:"column:error_stage;type:varchar(32);not null;default:''"`
	ErrorCode         string       `gorm:"column:error_code;type:varchar(32);not null;default:''"`
	ErrorMessage      string       `gorm:"column:error_message;type:varchar(300);not null;default:''"`
	ProviderMessageID string       `gorm:"column:provider_message_id;type:varchar(128);not null;default:''"`
	LatencyMs         int32        `gorm:"column:latency_ms;type:integer;not null;default:0"`
	TraceID           string       `gorm:"column:trace_id;type:varchar(64);not null;default:''"`
	TenantID          string       `gorm:"column:tenant_id;type:varchar(12);not null"`
	CreateUser        snowflake.ID `gorm:"column:create_user;type:bigint;not null;default:0"`
	CreateTime        time.Time    `gorm:"column:create_time;precision:3;not null;autoCreateTime"`
}

// TableName 返回 blade_mail_delivery_log 物理表名。
func (DeliveryLogModel) TableName() string { return "blade_mail_delivery_log" }

// AutoMigrateModels 返回 5 张邮件中心 GORM 模型列表，仅供离线 SQLite 单元测试建表使用（生产运行时严禁执行 AutoMigrate）。
func AutoMigrateModels() []any {
	return []any{
		&ChannelModel{},
		&CredentialModel{},
		&BrandProfileModel{},
		&TemplateModel{},
		&DeliveryLogModel{},
	}
}

// withForUpdate 在 PostgreSQL 方言下追加行级排他锁 FOR UPDATE，SQLite 单测环境下安全跳过。
func withForUpdate(tx *gorm.DB) *gorm.DB {
	if tx != nil && tx.Dialector != nil && tx.Dialector.Name() == database.DriverPostgres {
		return tx.Clauses(clause.Locking{Strength: "UPDATE"})
	}
	return tx
}

func isUniqueConstraintErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "23505") ||
		strings.Contains(msg, "duplicate key") ||
		strings.Contains(msg, "unique constraint")
}

func formatRFC3339(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}

func formatRFC3339Ptr(t *time.Time) string {
	if t == nil || t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}

func truncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 || utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	runes := []rune(s)
	return string(runes[:maxRunes])
}

func extractActor(ctx context.Context) (userID snowflake.ID, deptID snowflake.ID, operatorName string) {
	claims := jwt.FromClaims(ctx)
	if claims == nil {
		return 0, 0, ""
	}
	name := strings.TrimSpace(claims.UserName)
	if name == "" {
		name = strings.TrimSpace(claims.Account)
	}
	return snowflake.ID(claims.UserID), snowflake.ID(claims.DeptID), name
}
