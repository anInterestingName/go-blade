// Package model 定义跨副本共享的邮箱联合认证事务。
package model

import "github.com/go-blade/pkg/snowflake"

// EmailFlow 保存单次认证事务，不保存明文密码、验证码或浏览器事务凭证。
type EmailFlow struct {
	// Key 记录浏览器随机事务凭证的 HMAC。
	Key string `gorm:"primaryKey;size:64"`
	// Slot 保证每用户每用途与挑战仅保留最后一批验证码。
	Slot string `gorm:"size:64;not null;uniqueIndex"`
	// TenantID 限定事务所属租户。
	TenantID string `gorm:"size:12;not null;index"`
	// UserID 限定事务所属用户。
	UserID snowflake.ID `gorm:"not null;index"`
	// Purpose 隔离联合登录、首次绑定和两阶段改绑。
	Purpose string `gorm:"size:24;not null"`
	// Email 记录已由服务端确定的登录邮箱或待绑定目标邮箱。
	Email string `gorm:"size:254;not null"`
	// Revision 绑定用户资料修订，变更后旧事务失效。
	Revision int64
	// PasswordDigest 记录创建事务时密码哈希的 HMAC，密码修改后失效。
	PasswordDigest string `gorm:"size:64;not null"`
	// Challenge 保存 Hydra 挑战摘要，本地登录使用空值。
	Challenge string `gorm:"size:64;not null"`
	// Digest 保存随机验证码的 HMAC 摘要。
	Digest string `gorm:"size:64;not null"`
	// ExpiresAt 记录五分钟有效期的 Unix 秒数。
	ExpiresAt int64 `gorm:"index"`
	// Attempts 累计事务验证码与密码失败次数，最多五次。
	Attempts int
}

// TableName 返回邮箱认证事务表名。
func (EmailFlow) TableName() string { return "blade_auth_email_flow" }

// EmailRecovery 记录人工核验后的短时恢复授权，绑定修订变化后自动失效。
type EmailRecovery struct {
	// ID 使用雪花主键保留不可变恢复审计。
	ID snowflake.ID `gorm:"primaryKey"`
	// TenantID 限定恢复授权所属租户。
	TenantID string `gorm:"size:12;not null;index:idx_recovery_user"`
	// UserID 记录被恢复用户。
	UserID snowflake.ID `gorm:"not null;index:idx_recovery_user"`
	// ActorID 记录经实时核验的管理员，零值表示部署负责人线下操作。
	ActorID snowflake.ID
	// Revision 将授权绑定至恢复时的用户修订。
	Revision int64
	// Reference 记录线下身份核验工单号，不允许录入密码等敏感资料。
	Reference string `gorm:"size:80;not null"`
	// CreatedAt 记录审计创建的 Unix 秒数。
	CreatedAt int64
	// ExpiresAt 记录十五分钟恢复窗口的到期 Unix 秒数。
	ExpiresAt int64
}

// TableName 返回不可变的邮箱恢复审计表名。
func (EmailRecovery) TableName() string { return "blade_auth_email_recovery" }
