// Package model 定义资源与附件管理服务的数据持久化模型（附件元数据与多租户 OSS 配置）。
package model

import (
	"time"

	"github.com/go-blade/pkg/crypto"
	"github.com/go-blade/pkg/snowflake"
)

// Attach 附件元数据实体，映射数据库表 `blade_attach`。
type Attach struct {
	// ID 雪花主键 ID
	ID snowflake.ID `gorm:"primaryKey;column:id" json:"id"`
	// StorageConfigID 上传时绑定的不可删除存储配置，0 表示系统默认。
	StorageConfigID snowflake.ID `gorm:"column:storage_config_id;not null;default:0;index" json:"storage_config_id"`
	// StorageFingerprint 上传时存储位置的摘要，空值表示存量归属尚未核对。
	StorageFingerprint string `gorm:"column:storage_fingerprint;type:varchar(64);not null;default:''" json:"-"`
	// Purpose 冻结资料用途；general、public_cover或commerce_private。
	Purpose string `gorm:"column:purpose;type:varchar(32);not null;default:general" json:"-"`
	// ResourceVersion 是托管后不可变的对象版本。
	ResourceVersion string `gorm:"column:resource_version;type:varchar(64);not null;default:''" json:"-"`
	// ContentSHA256 是托管对象的内容校验摘要。
	ContentSHA256 string `gorm:"column:content_sha256;type:char(64);not null;default:''" json:"-"`
	// TenantID 所属租户编号
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null;default:'000000';index" json:"tenant_id"`
	// Link 完整可访问链接 URL
	Link string `gorm:"column:link;type:varchar(500);not null;default:''" json:"link"`
	// Domain 存储服务域名或端点
	Domain string `gorm:"column:domain;type:varchar(255);not null;default:''" json:"domain"`
	// Name 存储后的多租户隔离对象 Key
	Name string `gorm:"column:name;type:varchar(255);not null;default:''" json:"name"`
	// OriginalName 客户端上传时的原始文件名
	OriginalName string `gorm:"column:original_name;type:varchar(255);not null;default:'';index" json:"original_name"`
	// Extension 文件扩展名（不含点号）
	Extension string `gorm:"column:extension;type:varchar(32);not null;default:''" json:"extension"`
	// AttachSize 文件字节大小
	AttachSize int64 `gorm:"column:attach_size;type:bigint;default:0" json:"attach_size"`
	// ContentType 文件 MIME Content-Type
	ContentType string `gorm:"column:content_type;type:varchar(128);default:''" json:"content_type"`
	// Remark 附件备注说明
	Remark string `gorm:"column:remark;type:varchar(500);not null;default:''" json:"remark"`
	// Status 业务状态 (1: 正常, 2: 停用)
	Status int `gorm:"column:status;type:smallint;not null;default:1" json:"status"`
	// IsDeleted 逻辑删除标记 (0: 正常, 1: 已删除)
	IsDeleted int `gorm:"column:is_deleted;type:smallint;not null;default:0;index" json:"is_deleted"`
	// CreateUser 创建人/上传人主键 ID
	CreateUser snowflake.ID `gorm:"column:create_user;type:bigint;not null;default:0" json:"create_user"`
	// CreateDept 创建部门主键 ID
	CreateDept snowflake.ID `gorm:"column:create_dept;type:bigint;not null;default:0;index" json:"create_dept"`
	// UpdateUser 更新人主键 ID
	UpdateUser snowflake.ID `gorm:"column:update_user;type:bigint;not null;default:0" json:"update_user"`
	// CreateTime 创建时间
	CreateTime time.Time `gorm:"column:create_time;autoCreateTime" json:"create_time"`
	// UpdateTime 更新时间
	UpdateTime time.Time `gorm:"column:update_time;autoUpdateTime" json:"update_time"`
}

// TableName 指定附件元数据表名。
func (Attach) TableName() string {
	return "blade_attach"
}

// OssConfig 多租户对象存储配置实体，映射数据库表 `blade_oss`。
// 其中 SecretKey 采用 crypto.EncryptedString 实现 AES-256-GCM 透明落盘加密与查询解密。
type OssConfig struct {
	// ActiveTenant 启用时等于租户编号，否则为 NULL，以唯一约束保证多副本排他启用。
	ActiveTenant *string `gorm:"column:active_tenant;type:varchar(12);uniqueIndex:ux_oss_active_tenant" json:"-"`
	// ID 雪花主键 ID
	ID snowflake.ID `gorm:"primaryKey;column:id" json:"id"`
	// TenantID 所属租户编号
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null;default:'000000';index" json:"tenant_id"`
	// Category 存储驱动类型 ("minio", "s3", "local", "memory")
	Category string `gorm:"column:category;type:varchar(32);not null;default:'local'" json:"category"`
	// OssCode 资源配置编码
	OssCode string `gorm:"column:oss_code;type:varchar(64);not null;default:'';index" json:"oss_code"`
	// Endpoint 对象存储访问端点
	Endpoint string `gorm:"column:endpoint;type:varchar(255);not null;default:''" json:"endpoint"`
	// PublicEndpoint 外部公开访问端点（为空时回退使用 Endpoint）
	PublicEndpoint string `gorm:"column:public_endpoint;type:varchar(255);not null;default:''" json:"public_endpoint"`
	// UsePathStyle URL 路径风格 (1: Path-Style, 0: Virtual-Hosted-Style)
	UsePathStyle int `gorm:"column:use_path_style;type:smallint;not null;default:1" json:"use_path_style"`
	// MaxFileSize 租户级直传单文件上限字节数 (0 表示使用服务默认上限)
	MaxFileSize int64 `gorm:"column:max_file_size;type:bigint;not null;default:0" json:"max_file_size"`
	// AccessKey 访问密钥 ID
	AccessKey string `gorm:"column:access_key;type:varchar(255);not null;default:''" json:"access_key"`
	// SecretKey 秘密访问密钥（AES-256-GCM 透明加密存储）
	SecretKey crypto.EncryptedString `gorm:"column:secret_key;type:varchar(500);not null;default:''" json:"secret_key"`
	// BucketName 存储桶名称
	BucketName string `gorm:"column:bucket_name;type:varchar(128);not null;default:'blade'" json:"bucket_name"`
	// Region 存储区域
	Region string `gorm:"column:region;type:varchar(64);not null;default:'us-east-1'" json:"region"`
	// BaseDir 本地存储根目录（category="local" 时可选）
	BaseDir string `gorm:"column:base_dir;type:varchar(255);default:''" json:"base_dir"`
	// Remark 备注说明
	Remark string `gorm:"column:remark;type:varchar(255);default:''" json:"remark"`
	// Status 状态 (1: 待启用, 2: 当前启用中)
	Status int `gorm:"column:status;type:smallint;not null;default:1;index" json:"status"`
	// IsDeleted 逻辑删除标记 (0: 正常, 1: 已删除)
	IsDeleted int `gorm:"column:is_deleted;type:smallint;not null;default:0;index" json:"is_deleted"`
	// CreateUser 创建人主键 ID
	CreateUser snowflake.ID `gorm:"column:create_user;type:bigint;not null;default:0" json:"create_user"`
	// CreateDept 创建部门主键 ID
	CreateDept snowflake.ID `gorm:"column:create_dept;type:bigint;not null;default:0;index" json:"create_dept"`
	// UpdateUser 更新人主键 ID
	UpdateUser snowflake.ID `gorm:"column:update_user;type:bigint;not null;default:0" json:"update_user"`
	// CreateTime 创建时间
	CreateTime time.Time `gorm:"column:create_time;autoCreateTime" json:"create_time"`
	// UpdateTime 更新时间
	UpdateTime time.Time `gorm:"column:update_time;autoUpdateTime" json:"update_time"`
}

// TableName 指定多租户对象存储配置表名。
func (OssConfig) TableName() string {
	return "blade_oss"
}

// AttachUploadSession 预签名直传会话实体，映射数据库表 `blade_attach_upload_session`。
type AttachUploadSession struct {
	// ID 雪花主键 ID
	ID snowflake.ID `gorm:"primaryKey;column:id" json:"id"`
	// ObjectKey 多租户隔离对象存储 Key
	ObjectKey string `gorm:"column:object_key;type:varchar(255);not null" json:"object_key"`
	// OriginalName 客户端申报原始文件名
	OriginalName string `gorm:"column:original_name;type:varchar(255);not null" json:"original_name"`
	// Extension 规范化扩展名（不含点号）
	Extension string `gorm:"column:extension;type:varchar(32);not null;default:''" json:"extension"`
	// DeclaredSize 客户端申报文件字节大小
	DeclaredSize int64 `gorm:"column:declared_size;type:bigint;not null;default:0" json:"declared_size"`
	// DeclaredContentType 客户端申报 MIME 类型
	DeclaredContentType string `gorm:"column:declared_content_type;type:varchar(128);not null;default:''" json:"declared_content_type"`
	// Remark 附件备注说明
	Remark string `gorm:"column:remark;type:varchar(500);not null;default:''" json:"remark"`
	// StorageConfigID 绑定的 OSS 配置主键 ID，0 表示系统默认存储
	StorageConfigID snowflake.ID `gorm:"column:storage_config_id;type:bigint;not null;default:0" json:"storage_config_id"`
	// StorageFingerprint 绑定存储配置的位置摘要指纹
	StorageFingerprint string `gorm:"column:storage_fingerprint;type:varchar(64);not null;default:''" json:"storage_fingerprint"`
	// AttachID 确认落库后关联的 blade_attach 主键 ID
	AttachID snowflake.ID `gorm:"column:attach_id;type:bigint;not null;default:0" json:"attach_id"`
	// ExpiresAt 直传会话截止时间
	ExpiresAt time.Time `gorm:"column:expires_at;not null" json:"expires_at"`
	// CompletedAt 确认完成时间
	CompletedAt *time.Time `gorm:"column:completed_at" json:"completed_at,omitempty"`
	// TenantID 所属租户编号
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null;default:'000000'" json:"tenant_id"`
	// CreateUser 创建人主键 ID
	CreateUser snowflake.ID `gorm:"column:create_user;type:bigint;not null;default:0" json:"create_user"`
	// CreateDept 创建部门主键 ID
	CreateDept snowflake.ID `gorm:"column:create_dept;type:bigint;not null;default:0" json:"create_dept"`
	// CreateTime 创建时间
	CreateTime time.Time `gorm:"column:create_time;autoCreateTime" json:"create_time"`
	// UpdateUser 更新人主键 ID
	UpdateUser snowflake.ID `gorm:"column:update_user;type:bigint;not null;default:0" json:"update_user"`
	// UpdateTime 更新时间
	UpdateTime time.Time `gorm:"column:update_time;autoUpdateTime" json:"update_time"`
	// Status 会话状态 (1: pending, 2: completed, 3: aborted, 4: expired)
	Status int `gorm:"column:status;type:smallint;not null;default:1" json:"status"`
	// IsDeleted 逻辑删除标记 (0: 正常, 1: 已删除)
	IsDeleted int `gorm:"column:is_deleted;type:smallint;not null;default:0" json:"is_deleted"`
}

// TableName 指定预签名直传会话表名。
func (AttachUploadSession) TableName() string {
	return "blade_attach_upload_session"
}
