package promo

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/jackc/pgx/v5/pgconn"
	"gorm.io/gorm"
)

var promoLogger = logger.Component("commerce.payment.promo")

const (
	// ReleaseReasonBuyerCancelled 表示买家主动取消未支付充值单释放预占。
	ReleaseReasonBuyerCancelled = "BUYER_CANCELLED"
	// ReleaseReasonPaymentClosed 表示支付单超时关单释放预占。
	ReleaseReasonPaymentClosed = "PAYMENT_CLOSED"
	// ReleaseReasonEpayTimeout 表示易支付订单超 30 分钟未付款释放预占。
	ReleaseReasonEpayTimeout = "EPAY_TIMEOUT"
)

// CheckoutPromo 保存下单只读预检阶段读取的优惠活动（含 lock_version）、码与批次状态快照。
type CheckoutPromo struct {
	Campaign   CampaignRecord
	Code       CodeRecord
	BatchState string
}

// LoadForCheckout 只读加载优惠码、所属活动与批次状态快照，不持有共享行锁，避免早期锁住活动/码执行多次统计与路由校验。
func LoadForCheckout(s *domain.Session, normalizedCode string) (CheckoutPromo, error) {
	var codeRow CodeRecord
	err := s.Live("promo_code").
		Where("normalized_code = ?", normalizedCode).
		Take(&codeRow).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return CheckoutPromo{}, domain.Fail(xerr.CommercePromoInvalid)
	}
	if err != nil {
		return CheckoutPromo{}, err
	}

	var campaign CampaignRecord
	err = s.Live("promo_campaign").Where("id = ?", codeRow.CampaignID).Take(&campaign).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return CheckoutPromo{}, domain.Fail(xerr.CommercePromoInvalid)
	}
	if err != nil {
		return CheckoutPromo{}, err
	}

	var batch BatchRecord
	err = s.Live("promo_batch").Where("id = ?", codeRow.BatchID).Take(&batch).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return CheckoutPromo{}, domain.Fail(xerr.CommercePromoInvalid)
	}
	if err != nil {
		return CheckoutPromo{}, err
	}

	return CheckoutPromo{
		Campaign:   campaign,
		Code:       codeRow,
		BatchState: batch.BatchState,
	}, nil
}

// CountBuyerUsage 在事务内统计当前买家在本活动/本码的已占用/已核销次数以及是否存在活跃 RESERVED 预占。
func CountBuyerUsage(tx *domain.Session, campaignID, codeID, buyerID snowflake.ID) (campaignUsed, codeUsed int64, hasActiveReserve bool, err error) {
	if err = tx.Table("promo_usage").
		Where("campaign_id = ? AND user_id = ? AND state IN ?", campaignID, buyerID, []string{UsageReserved, UsageCommitted, UsageLateCommitted}).
		Count(&campaignUsed).Error; err != nil {
		return 0, 0, false, err
	}
	if err = tx.Table("promo_usage").
		Where("code_id = ? AND user_id = ? AND state IN ?", codeID, buyerID, []string{UsageReserved, UsageCommitted, UsageLateCommitted}).
		Count(&codeUsed).Error; err != nil {
		return 0, 0, false, err
	}
	var activeCount int64
	if err = tx.Table("promo_usage").
		Where("user_id = ? AND scene = ? AND state = ?", buyerID, SceneRecharge, UsageReserved).
		Limit(1).
		Count(&activeCount).Error; err != nil {
		return 0, 0, false, err
	}
	return campaignUsed, codeUsed, activeCount > 0, nil
}

type benefitSnapshot struct {
	BenefitType         string `json:"benefit_type"`
	CampaignName        string `json:"campaign_name"`
	DisplayCode         string `json:"display_code"`
	ApplyPricingMode    string `json:"apply_pricing_mode"`
	DiscountFen         int64  `json:"discount_fen,omitempty"`
	DiscountBps         int32  `json:"discount_bps,omitempty"`
	MaxDiscountFen      int64  `json:"max_discount_fen,omitempty"`
	BonusPoints         int64  `json:"bonus_points,omitempty"`
	BonusBps            int32  `json:"bonus_bps,omitempty"`
	MaxBonusPoints      int64  `json:"max_bonus_points,omitempty"`
	MinOrderAmountFen   int64  `json:"min_order_amount_fen"`
	MinPayableFen       int64  `json:"min_payable_fen"`
	AllowStackTierBonus bool   `json:"allow_stack_tier_bonus"`
	AllowEpay           bool   `json:"allow_epay"`
	CappedByMinPayable  bool   `json:"capped_by_min_payable"`
}

// ReserveUsage 在下单事务末期通过条件原子更新递增活动与码的 reserved_count 并插入 RESERVED 状态的使用事实行。
// 命中活动规则/版本变更返回 48206；活动/码停用或作废返回 48223；命中配额上限返回 48225；命中部分唯一索引 uk_c_promo_usage_active_reserve 返回 48226。
func ReserveUsage(
	tx *domain.Session,
	snap CheckoutPromo,
	buyerID, rechargeID snowflake.ID,
	pricing PricingResult,
	now time.Time,
) (snowflake.ID, error) {
	// 1. 原子条件更新活动预占计数（受活动状态、lock_version 防 TOCTOU 与剩余额度谓词保护）。
	campRes := tx.Live("promo_campaign").
		Where("id = ? AND campaign_state = ? AND lock_version = ? AND (total_quota = 0 OR CAST(reserved_count AS BIGINT) + CAST(used_count AS BIGINT) < CAST(total_quota AS BIGINT))",
			snap.Campaign.ID, CampaignActive, snap.Campaign.LockVersion).
		Updates(map[string]any{
			"reserved_count": gorm.Expr("reserved_count + 1"),
			"update_user":    tx.Actor.UserID,
			"update_time":    now,
		})
	if campRes.Error != nil {
		return 0, campRes.Error
	}
	if campRes.RowsAffected != 1 {
		var latest CampaignRecord
		err := tx.Live("promo_campaign").Where("id = ?", snap.Campaign.ID).Take(&latest).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return 0, domain.Fail(xerr.CommercePromoInvalid)
		}
		if err != nil {
			return 0, err
		}
		if latest.CampaignState != CampaignActive {
			return 0, domain.Fail(xerr.CommercePromoInvalid)
		}
		if latest.LockVersion != snap.Campaign.LockVersion {
			return 0, domain.Fail(xerr.CommerceSaleChanged)
		}
		return 0, domain.Fail(xerr.CommercePromoExhausted)
	}

	// 2. 原子条件更新单码预占计数（受单码状态与单码上限谓词保护）。
	codeRes := tx.Live("promo_code").
		Where("id = ? AND code_state = ? AND (max_uses = 0 OR CAST(reserved_count AS BIGINT) + CAST(used_count AS BIGINT) < CAST(max_uses AS BIGINT))",
			snap.Code.ID, StateActive).
		Updates(map[string]any{
			"reserved_count": gorm.Expr("reserved_count + 1"),
			"update_user":    tx.Actor.UserID,
			"update_time":    now,
		})
	if codeRes.Error != nil {
		return 0, codeRes.Error
	}
	if codeRes.RowsAffected != 1 {
		var latest CodeRecord
		err := tx.Live("promo_code").Where("id = ?", snap.Code.ID).Take(&latest).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return 0, domain.Fail(xerr.CommercePromoInvalid)
		}
		if err != nil {
			return 0, err
		}
		if latest.CodeState != StateActive {
			return 0, domain.Fail(xerr.CommercePromoInvalid)
		}
		return 0, domain.Fail(xerr.CommercePromoExhausted)
	}

	snapRaw, err := json.Marshal(benefitSnapshot{
		BenefitType:         snap.Campaign.BenefitType,
		CampaignName:        snap.Campaign.Name,
		DisplayCode:         snap.Code.DisplayCode,
		ApplyPricingMode:    snap.Campaign.ApplyPricingMode,
		DiscountFen:         snap.Campaign.DiscountFen,
		DiscountBps:         snap.Campaign.DiscountBps,
		MaxDiscountFen:      snap.Campaign.MaxDiscountFen,
		BonusPoints:         snap.Campaign.BonusPoints,
		BonusBps:            snap.Campaign.BonusBps,
		MaxBonusPoints:      snap.Campaign.MaxBonusPoints,
		MinOrderAmountFen:   snap.Campaign.MinOrderAmountFen,
		MinPayableFen:       snap.Campaign.MinPayableFen,
		AllowStackTierBonus: snap.Campaign.AllowStackTierBonus,
		AllowEpay:           snap.Campaign.AllowEpay,
		CappedByMinPayable:  pricing.CappedByMinPayable,
	})
	if err != nil {
		return 0, err
	}

	usageID := snowflake.NextID()
	usage := UsageRecord{
		ID:                  usageID,
		Scene:               SceneRecharge,
		CampaignID:          snap.Campaign.ID,
		BatchID:             snap.Code.BatchID,
		CodeID:              snap.Code.ID,
		UserID:              buyerID,
		BizRefType:          BizRefTypeRechargeOrder,
		BizRefID:            rechargeID,
		State:               UsageReserved,
		OriginalAmountFen:   pricing.OriginalAmountFen,
		DiscountAmountFen:   pricing.DiscountAmountFen,
		PayableAmountFen:    pricing.PayableAmountFen,
		PromoBonusPoints:    pricing.PromoBonusPoints,
		BenefitSnapshotJSON: string(snapRaw),
		ReleaseReason:       "",
		ReservedAt:          now,
		TenantID:            tx.Tenant,
		CreateTime:          now,
		UpdateTime:          now,
	}
	if err := tx.DB.Table("blade_commerce_promo_usage").Create(&usage).Error; err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == "uk_c_promo_usage_active_reserve" {
			return 0, domain.Fail(xerr.CommercePromoReserveLimit)
		}
		if domain.Duplicate(err) {
			return 0, domain.Fail(xerr.CommercePromoReserveLimit)
		}
		return 0, err
	}
	return usageID, nil
}

// CommitUsageOnPaid 在收款确认事务内按固定锁序（usage → campaign → code）核销优惠码：
// - RESERVED -> COMMITTED：原子 reserved_count - 1, used_count + 1；
// - RELEASED -> LATE_COMMITTED：绝不阻断收款与积分入账，保留 released_at 并写入 committed_at，递增独立 late_committed_count 并输出告警日志；
// - COMMITTED / LATE_COMMITTED：幂等跳过。
func CommitUsageOnPaid(ctx context.Context, tx *domain.Session, usageID snowflake.ID, now time.Time) error {
	var usage UsageRecord
	if err := domain.Lock(tx.Table("promo_usage").Where("id = ?", usageID)).Take(&usage).Error; err != nil {
		return err
	}
	if usage.State == UsageCommitted || usage.State == UsageLateCommitted {
		return nil
	}

	var campaign CampaignRecord
	if err := domain.Lock(tx.Table("promo_campaign").Where("id = ?", usage.CampaignID)).Take(&campaign).Error; err != nil {
		return err
	}
	var codeRow CodeRecord
	if err := domain.Lock(tx.Table("promo_code").Where("id = ?", usage.CodeID)).Take(&codeRow).Error; err != nil {
		return err
	}

	switch usage.State {
	case UsageReserved:
		if err := tx.Table("promo_usage").Where("id = ? AND state = ?", usage.ID, UsageReserved).Updates(map[string]any{
			"state":        UsageCommitted,
			"committed_at": now,
			"update_time":  now,
		}).Error; err != nil {
			return err
		}
		if err := tx.Table("promo_campaign").Where("id = ?", campaign.ID).Updates(map[string]any{
			"reserved_count": gorm.Expr("reserved_count - 1"),
			"used_count":     gorm.Expr("used_count + 1"),
			"update_time":    now,
		}).Error; err != nil {
			return err
		}
		return tx.Table("promo_code").Where("id = ?", codeRow.ID).Updates(map[string]any{
			"reserved_count": gorm.Expr("reserved_count - 1"),
			"used_count":     gorm.Expr("used_count + 1"),
			"update_time":    now,
		}).Error

	case UsageReleased:
		// 迟到实收兜底：保留 released_at 与 release_reason，递增不计入配额 CHECK 的 late_committed_count。
		if err := tx.Table("promo_usage").Where("id = ? AND state = ?", usage.ID, UsageReleased).Updates(map[string]any{
			"state":        UsageLateCommitted,
			"committed_at": now,
			"update_time":  now,
		}).Error; err != nil {
			return err
		}
		if err := tx.Table("promo_campaign").Where("id = ?", campaign.ID).Updates(map[string]any{
			"late_committed_count": gorm.Expr("late_committed_count + 1"),
			"update_time":          now,
		}).Error; err != nil {
			return err
		}
		if err := tx.Table("promo_code").Where("id = ?", codeRow.ID).Updates(map[string]any{
			"late_committed_count": gorm.Expr("late_committed_count + 1"),
			"update_time":          now,
		}).Error; err != nil {
			return err
		}
		promoLogger.Warn(ctx, "充值优惠码释放后收到迟到实收，已无条件入账并记为 LATE_COMMITTED",
			logger.Event("commerce.promo.late_committed"),
			logger.String("usage_id", usage.ID.String()),
			logger.String("recharge_id", usage.BizRefID.String()),
			logger.String("campaign_id", usage.CampaignID.String()),
			logger.String("code_id", usage.CodeID.String()),
			logger.String("release_reason", usage.ReleaseReason),
		)
		return nil
	default:
		return nil
	}
}

// ReleaseUsage 在取消/关单/易支付超时事务内按固定锁序（usage → campaign → code）释放 RESERVED 预占（幂等）。
func ReleaseUsage(tx *domain.Session, usageID snowflake.ID, reason string, now time.Time) (bool, error) {
	var usage UsageRecord
	if err := domain.Lock(tx.Table("promo_usage").Where("id = ?", usageID)).Take(&usage).Error; err != nil {
		return false, err
	}
	if usage.State != UsageReserved {
		return false, nil
	}
	var campaign CampaignRecord
	if err := domain.Lock(tx.Table("promo_campaign").Where("id = ?", usage.CampaignID)).Take(&campaign).Error; err != nil {
		return false, err
	}
	var codeRow CodeRecord
	if err := domain.Lock(tx.Table("promo_code").Where("id = ?", usage.CodeID)).Take(&codeRow).Error; err != nil {
		return false, err
	}

	res := tx.Table("promo_usage").
		Where("id = ? AND state = ?", usage.ID, UsageReserved).
		Updates(map[string]any{
			"state":          UsageReleased,
			"release_reason": reason,
			"released_at":    now,
			"update_time":    now,
		})
	if res.Error != nil {
		return false, res.Error
	}
	if res.RowsAffected != 1 {
		return false, nil
	}
	if err := tx.Table("promo_campaign").Where("id = ?", campaign.ID).Updates(map[string]any{
		"reserved_count": gorm.Expr("reserved_count - 1"),
		"update_time":    now,
	}).Error; err != nil {
		return false, err
	}
	if err := tx.Table("promo_code").Where("id = ?", codeRow.ID).Updates(map[string]any{
		"reserved_count": gorm.Expr("reserved_count - 1"),
		"update_time":    now,
	}).Error; err != nil {
		return false, err
	}
	return true, nil
}
