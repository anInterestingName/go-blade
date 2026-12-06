// Package model 定义 AI 提示词草稿、不可变发布版本及访问保护所需的持久化实体。
package model

import (
	"time"

	"github.com/go-blade/pkg/snowflake"
)

// Prompt AI 提示词可变草稿主表实体，映射数据库表 `blade_ai_prompt`。
type Prompt struct {
	// ID 提示词雪花主键 ID
	ID snowflake.ID `gorm:"primaryKey;column:id" json:"id"`
	// TenantID 所属租户编号
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null;default:'000000';uniqueIndex:uk_blade_ai_prompt_tenant_code;index:idx_blade_ai_prompt_tenant_creator;index:idx_blade_ai_prompt_tenant_type" json:"tenant_id"`
	// PromptCode 稳定编码（租户内唯一，创建后不可修改，逻辑删除后不可复用）
	PromptCode string `gorm:"column:prompt_code;type:varchar(64);not null;uniqueIndex:uk_blade_ai_prompt_tenant_code" json:"prompt_code"`
	// PromptName 提示词名称
	PromptName string `gorm:"column:prompt_name;type:varchar(100);not null" json:"prompt_name"`
	// PromptType 提示词业务类型（GENERAL / SYSTEM / TEXT / IMAGE）
	PromptType string `gorm:"column:prompt_type;type:varchar(32);not null;default:'GENERAL';index:idx_blade_ai_prompt_tenant_type" json:"prompt_type"`
	// PublishMode 发布方式（1:普通发布 MANUAL, 2:自动发布 AUTO）
	PublishMode int `gorm:"column:publish_mode;type:smallint;not null;default:1" json:"publish_mode"`
	// FixedInstruction 当前草稿固定指令
	FixedInstruction string `gorm:"column:fixed_instruction;type:text" json:"fixed_instruction"`
	// UserTemplate 当前草稿用户输入模板
	UserTemplate string `gorm:"column:user_template;type:text" json:"user_template"`
	// VariableSchema 当前草稿有序变量定义 JSON 数组文本
	VariableSchema string `gorm:"column:variable_schema;type:text;not null" json:"variable_schema"`
	// DraftRevision 草稿修订号（初始为 1）
	DraftRevision int64 `gorm:"column:draft_revision;type:bigint;not null;default:1" json:"draft_revision"`
	// DraftDirty 是否存在待发布草稿（0:否, 1:是）
	DraftDirty int `gorm:"column:draft_dirty;type:smallint;not null;default:1" json:"draft_dirty"`
	// CurrentVersionID 当前生效发布版本主键 ID（未发布时为 NULL）
	CurrentVersionID *int64 `gorm:"column:current_version_id;type:bigint" json:"current_version_id"`
	// CurrentVersionNo 当前生效发布版本号（未发布时为 0）
	CurrentVersionNo int `gorm:"column:current_version_no;type:int;not null;default:0" json:"current_version_no"`
	// LockVersion 乐观并发控制版本号
	LockVersion int64 `gorm:"column:lock_version;type:bigint;not null;default:0" json:"lock_version"`
	// Status 状态（0:草稿, 1:已发布, 2:已停用）
	Status int `gorm:"column:status;type:smallint;not null;default:0" json:"status"`
	// IsDeleted 逻辑删除（0:正常, 1:已删除）
	IsDeleted int `gorm:"column:is_deleted;type:smallint;not null;default:0;index:idx_blade_ai_prompt_tenant_creator;index:idx_blade_ai_prompt_tenant_type" json:"is_deleted"`
	// CreateUser 创建人/数据所有者 ID
	CreateUser snowflake.ID `gorm:"column:create_user;type:bigint;not null;default:0;index:idx_blade_ai_prompt_tenant_creator" json:"create_user"`
	// CreateDept 创建部门 ID
	CreateDept snowflake.ID `gorm:"column:create_dept;type:bigint;not null;default:0" json:"create_dept"`
	// UpdateUser 修改人 ID
	UpdateUser snowflake.ID `gorm:"column:update_user;type:bigint;not null;default:0" json:"update_user"`
	// CreateTime 创建时间
	CreateTime time.Time `gorm:"column:create_time;autoCreateTime" json:"create_time"`
	// UpdateTime 修改时间
	UpdateTime time.Time `gorm:"column:update_time;autoUpdateTime;index:idx_blade_ai_prompt_tenant_creator;index:idx_blade_ai_prompt_tenant_type" json:"update_time"`
}

// TableName 指定 AI 提示词草稿数据表名。
func (Prompt) TableName() string {
	return "blade_ai_prompt"
}

// PromptVersion AI 提示词不可变发布版本快照实体，映射数据库表 `blade_ai_prompt_version`。
type PromptVersion struct {
	// ID 提示词版本雪花主键 ID
	ID snowflake.ID `gorm:"primaryKey;column:id" json:"id"`
	// TenantID 所属租户编号
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null;default:'000000';uniqueIndex:uk_blade_ai_prompt_version_no;index:idx_blade_ai_prompt_version_time" json:"tenant_id"`
	// PromptID 所属提示词主记录 ID
	PromptID snowflake.ID `gorm:"column:prompt_id;type:bigint;not null;uniqueIndex:uk_blade_ai_prompt_version_no;index:idx_blade_ai_prompt_version_time" json:"prompt_id"`
	// VersionNo 递增版本号（1, 2, ...）
	VersionNo int `gorm:"column:version_no;type:int;not null;uniqueIndex:uk_blade_ai_prompt_version_no" json:"version_no"`
	// PromptCode 稳定编码快照
	PromptCode string `gorm:"column:prompt_code;type:varchar(64);not null" json:"prompt_code"`
	// PromptName 名称快照
	PromptName string `gorm:"column:prompt_name;type:varchar(100);not null" json:"prompt_name"`
	// PromptType 类型快照
	PromptType string `gorm:"column:prompt_type;type:varchar(32);not null;default:'GENERAL'" json:"prompt_type"`
	// FixedInstruction 固定指令快照
	FixedInstruction string `gorm:"column:fixed_instruction;type:text" json:"fixed_instruction"`
	// UserTemplate 用户输入模板快照
	UserTemplate string `gorm:"column:user_template;type:text" json:"user_template"`
	// VariableSchema 有序变量定义快照 JSON 数组文本
	VariableSchema string `gorm:"column:variable_schema;type:text;not null" json:"variable_schema"`
	// SourceType 版本来源类型（1:手工发布, 2:回滚发布, 3:自动发布）
	SourceType int `gorm:"column:source_type;type:int;not null;default:1" json:"source_type"`
	// SourceVersionID 回滚来源历史版本 ID
	SourceVersionID *int64 `gorm:"column:source_version_id;type:bigint" json:"source_version_id"`
	// SourceDraftRevision 发布来源草稿修订号
	SourceDraftRevision *int64 `gorm:"column:source_draft_revision;type:bigint" json:"source_draft_revision"`
	// ContentHash 快照内容 SHA-256 哈希（64位十六进制）
	ContentHash string `gorm:"column:content_hash;type:varchar(64);not null" json:"content_hash"`
	// ChangeNote 变更或回滚说明
	ChangeNote string `gorm:"column:change_note;type:varchar(500);not null;default:''" json:"change_note"`
	// PublishUser 发布人 ID
	PublishUser snowflake.ID `gorm:"column:publish_user;type:bigint;not null;default:0" json:"publish_user"`
	// PublishTime 发布时间
	PublishTime time.Time `gorm:"column:publish_time;index:idx_blade_ai_prompt_version_time" json:"publish_time"`
	// Status 状态（1:有效）
	Status int `gorm:"column:status;type:smallint;not null;default:1" json:"status"`
	// IsDeleted 逻辑删除（0:正常, 1:已删除）
	IsDeleted int `gorm:"column:is_deleted;type:smallint;not null;default:0" json:"is_deleted"`
	// CreateUser 创建人 ID
	CreateUser snowflake.ID `gorm:"column:create_user;type:bigint;default:0" json:"create_user"`
	// CreateDept 创建部门 ID
	CreateDept snowflake.ID `gorm:"column:create_dept;type:bigint;not null;default:0" json:"create_dept"`
	// UpdateUser 修改人 ID
	UpdateUser snowflake.ID `gorm:"column:update_user;type:bigint;not null;default:0" json:"update_user"`
	// CreateTime 创建时间
	CreateTime time.Time `gorm:"column:create_time;autoCreateTime" json:"create_time"`
	// UpdateTime 修改时间
	UpdateTime time.Time `gorm:"column:update_time;autoUpdateTime" json:"update_time"`
}

// TableName 指定 AI 提示词不可变发布版本数据表名。
func (PromptVersion) TableName() string {
	return "blade_ai_prompt_version"
}
