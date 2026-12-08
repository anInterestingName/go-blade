// Package model 定义认证服务的持久化模型。
package model

import "github.com/go-blade/pkg/snowflake"

// BrowserSession 是固定期限的浏览器会话族，数据库不保存原始恢复凭据。
type BrowserSession struct {
	// ID 随机会话选择器。
	ID string `gorm:"primaryKey;size:64"`
	// OwnerTenant 是权威租户；随机选择器查询不受请求头租户影响，后续用户查询显式绑定此值。
	OwnerTenant string `gorm:"size:12;not null;index:idx_session_owner"`
	// UserID 所属用户标识。
	UserID snowflake.ID `gorm:"not null;index:idx_session_owner"`
	// FamilyID 不可变会话族标识。
	FamilyID string `gorm:"size:64;not null;uniqueIndex"`
	// AuthenticationMethod 完整认证方式。
	AuthenticationMethod string `gorm:"size:24;not null"`
	// AuthenticatedAt 首次完整认证完成时间。
	AuthenticatedAt int64
	// AbsoluteExpiresAt 固定绝对期限。
	AbsoluteExpiresAt int64 `gorm:"index"`
	// LastUsedAt 最近成功轮换时间。
	LastUsedAt int64
	// Remembered 是否授予浏览器重启恢复能力。
	Remembered bool
	// PolicyVersion 建立会话时的认证策略版本。
	PolicyVersion int64
	// SecurityRevision 建立会话时的用户安全修订。
	SecurityRevision int64
	// TenantRevision 建立会话时的租户安全修订。
	TenantRevision int64
	// EmailRevision 建立会话时的邮箱资格修订。
	EmailRevision int64
	// PasswordDigest 密码哈希的摘要，不保存明文密码。
	PasswordDigest string `gorm:"size:64;not null"`
	// CredentialDigest 当前随机 verifier 的摘要。
	CredentialDigest string `gorm:"size:64;not null"`
	// PrevCredentialDigest 上一次成功轮换被替换的旧 verifier 摘要，单次宽限期消费或撤销后清空。
	PrevCredentialDigest string `gorm:"size:64;not null;default:''"`
	// GraceUntil 旧 verifier 单次宽限窗口截止时间戳（Unix 秒），零表示无可用宽限。
	GraceUntil int64 `gorm:"not null;default:0"`
	// Version 单调递增的轮换版本。
	Version int64
	// RevokedAt 族撤销时间，零表示未撤销。
	RevokedAt int64
}

// TableName 返回浏览器会话权威表名。
func (BrowserSession) TableName() string { return "blade_auth_browser_session" }

// ConsumedSessionCredential 保留已消费摘要至会话期限，以识别重放并撤销会话族。
type ConsumedSessionCredential struct {
	// SessionID 消费记录所属会话。
	SessionID string `gorm:"primaryKey;size:64"`
	// Digest 已消费 verifier 的摘要。
	Digest string `gorm:"primaryKey;size:64"`
	// ExpiresAt 摘要最早可清理时间。
	ExpiresAt int64 `gorm:"index"`
}

// TableName 返回浏览器恢复凭据消费记录表名。
func (ConsumedSessionCredential) TableName() string { return "blade_auth_session_consumed" }
