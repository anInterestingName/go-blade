// Package model 定义已验证邮箱身份、单次验证码与跨副本频控记录。
package model

import "github.com/go-blade/pkg/snowflake"

// EmailBinding 绑定租户内唯一登录邮箱，资料邮箱修订后自动失效。
type EmailBinding struct {
	// ID 雪花主键标识。
	ID snowflake.ID `gorm:"primaryKey"`
	// TenantID 记录所属租户。
	TenantID string `gorm:"size:12;not null;uniqueIndex:uk_email_binding;uniqueIndex:uk_email_user"`
	// Email 规范化的已验证邮箱地址。
	Email string `gorm:"size:254;not null;uniqueIndex:uk_email_binding"`
	// UserID 关联的认证用户标识。
	UserID snowflake.ID `gorm:"not null;uniqueIndex:uk_email_user"`
	// ProfileRevision 验证时绑定的用户邮箱修订。
	ProfileRevision int64
}

// TableName 返回已验证邮箱表名。
func (EmailBinding) TableName() string { return "blade_auth_email_binding" }

// EmailCode 保存带密钥摘要及受限错误次数，不存储验证码明文。
type EmailCode struct {
	// Key 经过HMAC派生的状态位置键。
	Key string `gorm:"primaryKey;size:64"`
	// TenantID 记录所属租户。
	TenantID string `gorm:"size:12;not null;index"`
	// UserID 关联的认证用户标识。
	UserID snowflake.ID
	// ProfileRevision 验证时绑定的用户邮箱修订。
	ProfileRevision int64
	// Digest 带服务端密钥的验证码或随机会话摘要。
	Digest string `gorm:"size:64"`
	// Nonce 用于区分重发批次的安全随机值。
	Nonce string `gorm:"size:64"`
	// ExpiresAt 凭证或窗口的到期Unix秒数。
	ExpiresAt int64
	// Attempts 当前验证码累计错误次数。
	Attempts int
}

// TableName 返回单次邮箱验证码表名。
func (EmailCode) TableName() string { return "blade_auth_email_code" }

// EmailRate 保存共享发送频控窗口计数，键不包含明文邮箱或IP。
type EmailRate struct {
	// Key 经过HMAC派生的状态位置键。
	Key string `gorm:"primaryKey;size:64"`
	// TenantID 记录所属租户。
	TenantID string `gorm:"size:12;index"`
	// Count 共享发送窗口内累计请求数。
	Count int64
	// ExpiresAt 凭证或窗口的到期Unix秒数。
	ExpiresAt int64
}

// TableName 返回共享发送频控表名。
func (EmailRate) TableName() string { return "blade_auth_email_rate" }
