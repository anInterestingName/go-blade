// Package promo 实现充值优惠活动规则管理、统一属性发码与作废、CSV 导出、使用记录查询及试算计价引擎。
package promo

import (
	"context"
	"errors"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/payment/configuration"
	"gorm.io/gorm"
)

const (
	// SceneRecharge 表示首期唯一的充值优惠场景。
	SceneRecharge = "RECHARGE"
	// BizRefTypeRechargeOrder 表示优惠使用记录关联的充值订单业务类型。
	BizRefTypeRechargeOrder = "RECHARGE_ORDER"

	// BenefitCashOff 表示现金满减玩法。
	BenefitCashOff = "CASH_OFF"
	// BenefitCashDiscount 表示现金折扣（万分比）玩法。
	BenefitCashDiscount = "CASH_DISCOUNT"
	// BenefitBonusPointsFixed 表示固定额外加赠积分玩法。
	BenefitBonusPointsFixed = "BONUS_POINTS_FIXED"
	// BenefitBonusPointsPct 表示按基础积分比例额外加赠玩法。
	BenefitBonusPointsPct = "BONUS_POINTS_PCT"

	// PricingScopeAll 表示同时适用固定档位与自定义金额充值。
	PricingScopeAll = "ALL"
	// PricingScopePackage 表示仅适用固定推荐档位充值。
	PricingScopePackage = "PACKAGE"
	// PricingScopeCustom 表示仅适用自定义金额充值。
	PricingScopeCustom = "CUSTOM"

	// CampaignDraft 表示草稿态活动。
	CampaignDraft = "DRAFT"
	// CampaignActive 表示进行中活动。
	CampaignActive = "ACTIVE"
	// CampaignPaused 表示已暂停活动。
	CampaignPaused = "PAUSED"
	// CampaignEnded 表示已结束活动（不可逆）。
	CampaignEnded = "ENDED"

	// StateActive 表示可用批次或可用优惠码。
	StateActive = "ACTIVE"
	// StateRevoked 表示已作废批次或优惠码（不可逆）。
	StateRevoked = "REVOKED"

	// CreateModeCustom 表示手动指定单个优惠码创建模式。
	CreateModeCustom = "CUSTOM"
	// CreateModeGenerated 表示批量随机生成优惠码创建模式。
	CreateModeGenerated = "GENERATED"

	// UsageReserved 表示支付中预占状态。
	UsageReserved = "RESERVED"
	// UsageCommitted 表示正常支付核销状态。
	UsageCommitted = "COMMITTED"
	// UsageReleased 表示取消或超时已释放状态。
	UsageReleased = "RELEASED"
	// UsageLateCommitted 表示释放后迟到实收无条件入账状态。
	UsageLateCommitted = "LATE_COMMITTED"

	// MinPayableFen 是活动可配置的最低实付下限（1 分）。
	MinPayableFen int64 = 1
	// MaxPayableFen 是活动允许的最低实付/金额配置上限（100 万元，与充值档位上限一致）。
	MaxPayableFen int64 = 100_000_000
	// MaxDiscountBps 是现金折扣万分比上限（99.99%，至少减免 0.01%）。
	MaxDiscountBps int32 = 9999
	// MaxBonusBps 是比例加赠积分万分比上限（1000%，即 100000 bps）。
	MaxBonusBps int32 = 100_000
	// MaxTotalPoints 是最终入账总积分安全上限（与充值单一致）。
	MaxTotalPoints int64 = 10_000_000_000_000_000
	// MaxBatchCodeCount 是单批随机生成优惠码的最大数量。
	MaxBatchCodeCount int32 = 5000

	statusNormal int16 = 1
)

var batchRequestIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{16,128}$`)

// SettingsClient 提供充值优惠码受管总开关的权威或短缓存读取能力。
type SettingsClient interface {
	GetBool(context.Context, settings.Definition, settings.ReadMode) (settings.BoolResult, error)
}

// Service 聚合充值优惠码管理、发码、查询与试算能力。
type Service struct {
	// DB 是商城事务数据库。
	DB *gorm.DB
	// Tenant 是服务唯一经营租户。
	Tenant string
	// Settings 用于读取 commerce.promo.recharge_enabled 运行时受管总开关。
	Settings SettingsClient
	// Config 用于试算阶段读取充值档位、自定义策略与支付渠道绑定。
	Config configuration.Service
	// PreviewGuard 控制买家试算接口的短周期限流与连续无效试错冷却；为空时使用包级默认防护器。
	PreviewGuard *PreviewGuard
	// Now 允许单测注入稳定 UTC 时钟，为空时使用 domain.Now。
	Now func() time.Time
}

// CampaignRecord 对应 blade_commerce_promo_campaign 表。
type CampaignRecord struct {
	ID                  snowflake.ID `gorm:"primaryKey;autoIncrement:false"`
	Scene               string
	Name                string
	BenefitType         string
	ApplyPricingMode    string
	DiscountFen         int64
	DiscountBps         int32
	MaxDiscountFen      int64
	BonusPoints         int64
	BonusBps            int32
	MaxBonusPoints      int64
	MinOrderAmountFen   int64
	MinPayableFen       int64
	AllowStackTierBonus bool
	AllowEpay           bool
	TotalQuota          int32
	ReservedCount       int32
	UsedCount           int32
	LateCommittedCount  int32
	PerUserLimit        int32
	ValidFrom           time.Time
	ValidTo             time.Time
	CampaignState       string
	LockVersion         int64
	TenantID            string
	CreateUser          snowflake.ID
	CreateDept          snowflake.ID
	CreateTime          time.Time `gorm:"autoCreateTime:false"`
	UpdateUser          snowflake.ID
	UpdateTime          time.Time `gorm:"autoUpdateTime:false"`
	Status              int16
	IsDeleted           int16
}

// BatchRecord 对应 blade_commerce_promo_batch 表。
type BatchRecord struct {
	ID         snowflake.ID `gorm:"primaryKey;autoIncrement:false"`
	CampaignID snowflake.ID
	SourceName string
	CreateMode string
	CodePrefix string
	CodeCount  int32
	RequestID  string
	BatchState string
	TenantID   string
	CreateUser snowflake.ID
	CreateDept snowflake.ID
	CreateTime time.Time `gorm:"autoCreateTime:false"`
	UpdateUser snowflake.ID
	UpdateTime time.Time `gorm:"autoUpdateTime:false"`
	Status     int16
	IsDeleted  int16
}

// CodeRecord 对应 blade_commerce_promo_code 表。
type CodeRecord struct {
	ID                 snowflake.ID `gorm:"primaryKey;autoIncrement:false"`
	CampaignID         snowflake.ID
	BatchID            snowflake.ID
	NormalizedCode     string
	DisplayCode        string
	MaxUses            int32
	PerUserLimit       *int32
	ReservedCount      int32
	UsedCount          int32
	LateCommittedCount int32
	ExpiresAt          *time.Time
	CodeState          string
	TenantID           string
	CreateUser         snowflake.ID
	CreateDept         snowflake.ID
	CreateTime         time.Time `gorm:"autoCreateTime:false"`
	UpdateUser         snowflake.ID
	UpdateTime         time.Time `gorm:"autoUpdateTime:false"`
	Status             int16
	IsDeleted          int16
}

// UsageRecord 对应 blade_commerce_promo_usage 表。
type UsageRecord struct {
	ID                  snowflake.ID `gorm:"primaryKey;autoIncrement:false"`
	Scene               string
	CampaignID          snowflake.ID
	BatchID             snowflake.ID
	CodeID              snowflake.ID
	UserID              snowflake.ID
	BizRefType          string
	BizRefID            snowflake.ID
	State               string
	OriginalAmountFen   int64
	DiscountAmountFen   int64
	PayableAmountFen    int64
	PromoBonusPoints    int64
	BenefitSnapshotJSON string
	ReleaseReason       string
	ReservedAt          time.Time
	CommittedAt         *time.Time
	ReleasedAt          *time.Time
	TenantID            string
	CreateTime          time.Time `gorm:"autoCreateTime:false"`
	UpdateTime          time.Time `gorm:"autoUpdateTime:false"`
}

// PromoEnabledAuthoritative 使用权威读取校验当前租户充值优惠码总开关；依赖异常时 fail-closed 返回 Unavailable。
func (s Service) PromoEnabledAuthoritative(ctx context.Context) (bool, error) {
	if _, err := s.open(ctx); err != nil {
		return false, err
	}
	if s.Settings == nil {
		return false, domain.Fail(xerr.SettingsUnavailable)
	}
	result, err := s.Settings.GetBool(ctx, v1.PromoRechargeEnabled, settings.ReadAuthoritative)
	if err != nil {
		return false, settingError(err)
	}
	return result.Value, nil
}

// RequirePromoEnabled 确保充值优惠码总开关已开启，关闭返回 48222，依赖故障 fail-closed 返回 48303。
func (s Service) RequirePromoEnabled(ctx context.Context) error {
	enabled, err := s.PromoEnabledAuthoritative(ctx)
	if err != nil {
		return err
	}
	if !enabled {
		return domain.Fail(xerr.CommercePromoUnavailable)
	}
	return nil
}

func (s Service) open(ctx context.Context) (*domain.Session, error) {
	db := s.DB
	if db == nil {
		db = s.Config.DB
	}
	tenantID := s.Tenant
	if tenantID == "" {
		tenantID = s.Config.Tenant
	}
	return domain.Open(ctx, db, tenantID)
}

func (s Service) now() time.Time {
	if s.Now != nil {
		return s.Now().UTC().Truncate(time.Millisecond)
	}
	return domain.Now()
}

func settingError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, settings.ErrVersionConflict):
		return domain.Fail(xerr.SettingsConflict)
	case errors.Is(err, settings.ErrPermissionDenied):
		return domain.Fail(xerr.Forbidden)
	case errors.Is(err, settings.ErrUnauthenticated):
		return domain.Fail(xerr.Unauthorized)
	default:
		return domain.Fail(xerr.SettingsUnavailable)
	}
}

func decimal(v int64) string {
	return strconv.FormatInt(v, 10)
}

func parseNonNegativeDecimal(raw string, defaultZero bool) (int64, error) {
	if raw == "" {
		if defaultZero {
			return 0, nil
		}
		return 0, domain.Invalid()
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n < 0 || strconv.FormatInt(n, 10) != raw {
		return 0, domain.Invalid()
	}
	return n, nil
}

func parsePositiveDecimal(raw string) (int64, error) {
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n <= 0 || strconv.FormatInt(n, 10) != raw {
		return 0, domain.Invalid()
	}
	return n, nil
}

func parseUTCTimestamp(raw string) (time.Time, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return time.Time{}, domain.Invalid()
	}
	parsed, err := time.Parse(time.RFC3339Nano, trimmed)
	if err != nil {
		parsed, err = time.Parse(time.RFC3339, trimmed)
		if err != nil {
			return time.Time{}, domain.Invalid()
		}
	}
	return parsed.UTC().Truncate(time.Millisecond), nil
}

func formatUTCTimestamp(t time.Time) string {
	return t.UTC().Format(time.RFC3339Nano)
}

func formatOptionalTimestamp(t *time.Time) string {
	if t == nil || t.IsZero() {
		return ""
	}
	return formatUTCTimestamp(*t)
}

func validText(raw string, maxRunes int, optional bool) bool {
	return (optional || raw != "") &&
		raw == strings.TrimSpace(raw) &&
		utf8.ValidString(raw) &&
		utf8.RuneCountInString(raw) <= maxRunes &&
		strings.IndexFunc(raw, unicode.IsControl) == -1
}

func escapeLike(raw string) string {
	replacer := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)
	return replacer.Replace(raw)
}

func validBenefitType(v string) bool {
	switch v {
	case BenefitCashOff, BenefitCashDiscount, BenefitBonusPointsFixed, BenefitBonusPointsPct:
		return true
	default:
		return false
	}
}

func validPricingScope(v string) bool {
	switch v {
	case PricingScopeAll, PricingScopePackage, PricingScopeCustom:
		return true
	default:
		return false
	}
}

func validCampaignState(v string) bool {
	switch v {
	case CampaignDraft, CampaignActive, CampaignPaused, CampaignEnded:
		return true
	default:
		return false
	}
}

func validCodeOrBatchState(v string) bool {
	return v == StateActive || v == StateRevoked
}

func validUsageState(v string) bool {
	switch v {
	case UsageReserved, UsageCommitted, UsageReleased, UsageLateCommitted:
		return true
	default:
		return false
	}
}

func effectiveExpiry(campaignValidTo time.Time, codeExpiresAt *time.Time) time.Time {
	if codeExpiresAt != nil && codeExpiresAt.Before(campaignValidTo) {
		return codeExpiresAt.UTC()
	}
	return campaignValidTo.UTC()
}

func effectivePerUserLimit(campaignLimit int32, codeLimit *int32) int32 {
	if codeLimit != nil {
		return *codeLimit
	}
	return campaignLimit
}
