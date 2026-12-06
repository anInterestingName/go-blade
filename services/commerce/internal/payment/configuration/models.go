// Package configuration 管理当前租户的支付配置和独立凭据版本。
package configuration

import (
	"time"

	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/services/commerce/internal/domain"
)

const (
	statusEnabled  int16 = 1
	statusDisabled int16 = 2
)

// ConfigRecord 保存支付配置通用元数据。
type ConfigRecord struct {
	// ID 是配置雪花主键。
	ID snowflake.ID `gorm:"primaryKey;autoIncrement:false"`
	// Revision 是并发修改版本。
	Revision int64
	// TenantID 是配置所属租户。
	TenantID string
	// CreateUser 是创建人。
	CreateUser snowflake.ID
	// CreateDept 是创建时部门。
	CreateDept snowflake.ID
	// CreateTime 是创建时间。
	CreateTime time.Time `gorm:"autoCreateTime:false"`
	// UpdateUser 是最近修改人。
	UpdateUser snowflake.ID
	// UpdateTime 是最近修改时间。
	UpdateTime time.Time `gorm:"autoUpdateTime:false"`
	// Status 是启停状态。
	Status int16
	// IsDeleted 是逻辑删除状态。
	IsDeleted int16
}

// MerchantRecord 保存商户身份与当前修订。
type MerchantRecord struct {
	ConfigRecord
	// Channel 是渠道标识。
	Channel string
	// MerchantRef 是渠道侧商户标识。
	MerchantRef string
	// AppRef 是渠道侧应用标识。
	AppRef string
	// Name 是租户可编辑的名称。
	Name string
	// GatewayURL 是易支付（V1/V2）商户创建时固定的 API 基地址。
	GatewayURL string
	// NotifyURL 是商户可选覆盖的 HTTPS 支付异步通知地址，空字符串表示沿用租户全局回调域名。
	NotifyURL string
	// AllowRefund 表示是否允许对该商户已支付订单发起原路退款（各渠道默认 false，按需显式开启）。
	AllowRefund bool
	// AllowUserRefund 表示是否允许买家自助提交充值退款申请（需同时开启 AllowRefund）。
	AllowUserRefund bool
}

type bindingRecord struct {
	ConfigRecord
	// Method 是面向买家的支付方式。
	Method string
	// MerchantID 是当前绑定的租户商户。
	MerchantID snowflake.ID
	// Channel 是绑定商户的渠道。
	Channel string
	// Sort 是买家收银台展示顺序，越小越靠前。
	Sort int32
}

type packageRecord struct {
	ConfigRecord
	// Name 是买家可见的档位名。
	Name string
	// AmountFen 是人民币整数分。
	AmountFen int64
	// Points 是充值到账积分。
	Points int64
	// Sort 是档位展示顺序。
	Sort int32
	// Badge 是档位运营角标。
	Badge string
}

type credentialRecord struct {
	// ID 是凭据版本雪花主键。
	ID snowflake.ID `gorm:"primaryKey;autoIncrement:false"`
	// MerchantID 是该版本所属商户。
	MerchantID snowflake.ID
	// Channel 是该版本对应的渠道。
	Channel string
	// Version 是商户内的追加版本编号。
	Version int64
	// KeyID 指向部署密钥环中的密钥版本。
	KeyID string
	// Ciphertext 是随机 nonce 和 AES-256-GCM 密文。
	Ciphertext []byte `json:"-"`
	// TenantID 是凭据所属租户。
	TenantID string
	// CreateUser 是凭据提交人。
	CreateUser snowflake.ID
	// CreateTime 是提交时间。
	CreateTime time.Time `gorm:"autoCreateTime:false"`
}

func newConfigRecord(s *domain.Session, status int16) ConfigRecord {
	now := domain.Now()
	return ConfigRecord{
		ID: snowflake.NextID(), Revision: 1, TenantID: s.Tenant, CreateUser: snowflake.ID(s.Actor.UserID),
		CreateDept: snowflake.ID(s.Actor.DeptID), CreateTime: now, UpdateUser: snowflake.ID(s.Actor.UserID), UpdateTime: now, Status: status,
	}
}

func statusFor(enabled bool) int16 {
	if enabled {
		return statusEnabled
	}
	return statusDisabled
}
