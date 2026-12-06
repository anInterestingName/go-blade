package promo

import (
	"context"
	"math"
	"strings"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"gorm.io/gorm"
)

type campaignSummaryRow struct {
	CampaignRecord
	HasCodes bool
}

// ListPromoCampaigns 分页查询当前租户的充值优惠活动列表。
func (s Service) ListPromoCampaigns(ctx context.Context, req *v1.ListPromoCampaignsRequest) (*v1.PromoCampaignList, error) {
	session, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	current, size, err := domain.Page(req.GetCurrent(), req.GetSize())
	if err != nil {
		return nil, err
	}
	keyword := strings.TrimSpace(req.GetKeyword())
	if !validText(keyword, 100, true) {
		return nil, domain.Invalid()
	}
	stateFilter := req.GetCampaignState()
	if stateFilter != "" && !validCampaignState(stateFilter) {
		return nil, domain.Invalid()
	}
	benefitFilter := req.GetBenefitType()
	if benefitFilter != "" && !validBenefitType(benefitFilter) {
		return nil, domain.Invalid()
	}

	base := session.DB.Table("blade_commerce_promo_campaign AS camp").
		Where("camp.tenant_id = ? AND camp.is_deleted = 0", session.Tenant)
	if keyword != "" {
		base = base.Where("LOWER(camp.name) LIKE LOWER(?) ESCAPE '\\'", "%"+escapeLike(keyword)+"%")
	}
	if stateFilter != "" {
		base = base.Where("camp.campaign_state = ?", stateFilter)
	}
	if benefitFilter != "" {
		base = base.Where("camp.benefit_type = ?", benefitFilter)
	}

	var total int64
	if err := base.Count(&total).Error; err != nil {
		return nil, err
	}
	var rows []campaignSummaryRow
	if err := base.Select(`camp.*,
			EXISTS (SELECT 1 FROM blade_commerce_promo_code AS c WHERE c.tenant_id = camp.tenant_id AND c.campaign_id = camp.id AND c.is_deleted = 0) AS has_codes`).
		Order("camp.valid_to DESC, camp.id DESC").
		Offset(int((current - 1) * size)).
		Limit(int(size)).
		Find(&rows).Error; err != nil {
		return nil, err
	}

	records := make([]*v1.PromoCampaign, 0, len(rows))
	for _, row := range rows {
		records = append(records, campaignView(row.CampaignRecord, row.HasCodes))
	}
	return &v1.PromoCampaignList{
		Records: records,
		Total:   decimal(total),
		Current: current,
		Size:    size,
	}, nil
}

// GetPromoCampaign 查询当前租户单个充值优惠活动详情。
func (s Service) GetPromoCampaign(ctx context.Context, req *v1.IDRequest) (*v1.PromoCampaign, error) {
	session, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	id, err := domain.ID(req.GetId())
	if err != nil {
		return nil, err
	}
	var row campaignSummaryRow
	err = session.DB.Table("blade_commerce_promo_campaign AS camp").
		Select(`camp.*,
			EXISTS (SELECT 1 FROM blade_commerce_promo_code AS c WHERE c.tenant_id = camp.tenant_id AND c.campaign_id = camp.id AND c.is_deleted = 0) AS has_codes`).
		Where("camp.tenant_id = ? AND camp.id = ? AND camp.is_deleted = 0", session.Tenant, id).
		Take(&row).Error
	if err != nil {
		return nil, err
	}
	return campaignView(row.CampaignRecord, row.HasCodes), nil
}

type validatedCampaignInput struct {
	name                string
	benefitType         string
	applyPricingMode    string
	discountFen         int64
	discountBps         int32
	maxDiscountFen      int64
	bonusPoints         int64
	bonusBps            int32
	maxBonusPoints      int64
	minOrderAmountFen   int64
	minPayableFen       int64
	allowStackTierBonus bool
	allowEpay           bool
	totalQuota          int32
	perUserLimit        int32
	validFrom           time.Time
	validTo             time.Time
}

func validateCampaignInput(req *v1.SavePromoCampaignRequest) (validatedCampaignInput, error) {
	if req == nil ||
		!validText(req.Name, 100, false) ||
		!validBenefitType(req.BenefitType) ||
		!validPricingScope(req.ApplyPricingMode) ||
		req.TotalQuota < 0 ||
		req.PerUserLimit < 0 ||
		req.DiscountBps < 0 ||
		req.BonusBps < 0 {
		return validatedCampaignInput{}, domain.Invalid()
	}

	discountFen, err := parseNonNegativeDecimal(req.DiscountFen, true)
	if err != nil {
		return validatedCampaignInput{}, err
	}
	maxDiscountFen, err := parseNonNegativeDecimal(req.MaxDiscountFen, true)
	if err != nil {
		return validatedCampaignInput{}, err
	}
	bonusPoints, err := parseNonNegativeDecimal(req.BonusPoints, true)
	if err != nil {
		return validatedCampaignInput{}, err
	}
	maxBonusPoints, err := parseNonNegativeDecimal(req.MaxBonusPoints, true)
	if err != nil {
		return validatedCampaignInput{}, err
	}
	minOrderAmountFen, err := parseNonNegativeDecimal(req.MinOrderAmountFen, true)
	if err != nil || minOrderAmountFen > MaxPayableFen {
		return validatedCampaignInput{}, domain.Invalid()
	}
	minPayableFen, err := parsePositiveDecimal(req.MinPayableFen)
	if err != nil || minPayableFen < MinPayableFen || minPayableFen > MaxPayableFen {
		return validatedCampaignInput{}, domain.Invalid()
	}
	validFrom, err := parseUTCTimestamp(req.ValidFrom)
	if err != nil {
		return validatedCampaignInput{}, err
	}
	validTo, err := parseUTCTimestamp(req.ValidTo)
	if err != nil || !validTo.After(validFrom) {
		return validatedCampaignInput{}, domain.Invalid()
	}

	// 严格校验 4 类玩法参数互斥有效边界。
	switch req.BenefitType {
	case BenefitCashOff:
		if discountFen <= 0 || discountFen > MaxPayableFen ||
			req.DiscountBps != 0 || maxDiscountFen != 0 ||
			bonusPoints != 0 || req.BonusBps != 0 || maxBonusPoints != 0 {
			return validatedCampaignInput{}, domain.Invalid()
		}
	case BenefitCashDiscount:
		if req.DiscountBps < 1 || req.DiscountBps > MaxDiscountBps ||
			maxDiscountFen > MaxPayableFen ||
			discountFen != 0 || bonusPoints != 0 || req.BonusBps != 0 || maxBonusPoints != 0 {
			return validatedCampaignInput{}, domain.Invalid()
		}
	case BenefitBonusPointsFixed:
		if bonusPoints <= 0 || bonusPoints > MaxTotalPoints ||
			discountFen != 0 || req.DiscountBps != 0 || maxDiscountFen != 0 ||
			req.BonusBps != 0 || maxBonusPoints != 0 {
			return validatedCampaignInput{}, domain.Invalid()
		}
	case BenefitBonusPointsPct:
		if req.BonusBps < 1 || req.BonusBps > MaxBonusBps ||
			maxBonusPoints > MaxTotalPoints ||
			discountFen != 0 || req.DiscountBps != 0 || maxDiscountFen != 0 || bonusPoints != 0 {
			return validatedCampaignInput{}, domain.Invalid()
		}
	default:
		return validatedCampaignInput{}, domain.Invalid()
	}

	return validatedCampaignInput{
		name:                req.Name,
		benefitType:         req.BenefitType,
		applyPricingMode:    req.ApplyPricingMode,
		discountFen:         discountFen,
		discountBps:         req.DiscountBps,
		maxDiscountFen:      maxDiscountFen,
		bonusPoints:         bonusPoints,
		bonusBps:            req.BonusBps,
		maxBonusPoints:      maxBonusPoints,
		minOrderAmountFen:   minOrderAmountFen,
		minPayableFen:       minPayableFen,
		allowStackTierBonus: req.AllowStackTierBonus,
		allowEpay:           req.AllowEpay,
		totalQuota:          req.TotalQuota,
		perUserLimit:        req.PerUserLimit,
		validFrom:           validFrom,
		validTo:             validTo,
	}, nil
}

// SavePromoCampaign 新建或按 lock_version 乐观锁编辑充值优惠活动规则。
func (s Service) SavePromoCampaign(ctx context.Context, req *v1.SavePromoCampaignRequest) (*v1.PromoCampaign, error) {
	session, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	in, err := validateCampaignInput(req)
	if err != nil {
		return nil, err
	}
	id, err := domain.OptionalID(req.GetId())
	if err != nil {
		return nil, err
	}

	if id == nil {
		if req.GetLockVersion() != "" && req.GetLockVersion() != "0" {
			return nil, domain.Fail(xerr.CommerceConflict)
		}
		now := s.now()
		row := CampaignRecord{
			ID:                  snowflake.NextID(),
			Scene:               SceneRecharge,
			Name:                in.name,
			BenefitType:         in.benefitType,
			ApplyPricingMode:    in.applyPricingMode,
			DiscountFen:         in.discountFen,
			DiscountBps:         in.discountBps,
			MaxDiscountFen:      in.maxDiscountFen,
			BonusPoints:         in.bonusPoints,
			BonusBps:            in.bonusBps,
			MaxBonusPoints:      in.maxBonusPoints,
			MinOrderAmountFen:   in.minOrderAmountFen,
			MinPayableFen:       in.minPayableFen,
			AllowStackTierBonus: in.allowStackTierBonus,
			AllowEpay:           in.allowEpay,
			TotalQuota:          in.totalQuota,
			PerUserLimit:        in.perUserLimit,
			ValidFrom:           in.validFrom,
			ValidTo:             in.validTo,
			CampaignState:       CampaignDraft,
			LockVersion:         1,
			TenantID:            session.Tenant,
			CreateUser:          snowflake.ID(session.Actor.UserID),
			CreateDept:          snowflake.ID(session.Actor.DeptID),
			CreateTime:          now,
			UpdateUser:          snowflake.ID(session.Actor.UserID),
			UpdateTime:          now,
			Status:              statusNormal,
			IsDeleted:           0,
		}
		if err := session.DB.Table("blade_commerce_promo_campaign").Create(&row).Error; err != nil {
			return nil, err
		}
		return campaignView(row, false), nil
	}

	expectedVersion, err := parsePositiveDecimal(req.GetLockVersion())
	if err != nil {
		return nil, domain.Invalid()
	}

	var saved CampaignRecord
	var hasCodes bool
	err = session.Transaction(ctx, func(tx *domain.Session) error {
		var row CampaignRecord
		if err := domain.Lock(tx.Live("promo_campaign").Where("id = ?", *id)).Take(&row).Error; err != nil {
			return err
		}
		if row.CampaignState == CampaignEnded {
			return domain.Fail(xerr.CommerceConflict)
		}
		if row.LockVersion != expectedVersion || row.LockVersion == math.MaxInt64 {
			return domain.Fail(xerr.CommerceConflict)
		}
		codesExist, usagesExist, err := campaignHasCodesOrUsages(tx, row.ID)
		if err != nil {
			return err
		}
		hasCodes = codesExist
		if (codesExist || usagesExist || row.ReservedCount > 0 || row.UsedCount > 0 || row.LateCommittedCount > 0) &&
			in.benefitType != row.BenefitType {
			return domain.Invalid()
		}
		occupied := int64(row.ReservedCount) + int64(row.UsedCount)
		if in.totalQuota > 0 && int64(in.totalQuota) < occupied {
			return domain.Invalid()
		}

		nextVersion := row.LockVersion + 1
		now := s.now()
		values := map[string]any{
			"name":                   in.name,
			"benefit_type":           in.benefitType,
			"apply_pricing_mode":     in.applyPricingMode,
			"discount_fen":           in.discountFen,
			"discount_bps":           in.discountBps,
			"max_discount_fen":       in.maxDiscountFen,
			"bonus_points":           in.bonusPoints,
			"bonus_bps":              in.bonusBps,
			"max_bonus_points":       in.maxBonusPoints,
			"min_order_amount_fen":   in.minOrderAmountFen,
			"min_payable_fen":        in.minPayableFen,
			"allow_stack_tier_bonus": in.allowStackTierBonus,
			"allow_epay":             in.allowEpay,
			"total_quota":            in.totalQuota,
			"per_user_limit":         in.perUserLimit,
			"valid_from":             in.validFrom,
			"valid_to":               in.validTo,
			"lock_version":           nextVersion,
			"update_user":            tx.Actor.UserID,
			"update_time":            now,
		}
		res := tx.Live("promo_campaign").Where("id = ? AND lock_version = ?", row.ID, expectedVersion).Updates(values)
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 1 {
			return domain.Fail(xerr.CommerceConflict)
		}

		row.Name = in.name
		row.BenefitType = in.benefitType
		row.ApplyPricingMode = in.applyPricingMode
		row.DiscountFen = in.discountFen
		row.DiscountBps = in.discountBps
		row.MaxDiscountFen = in.maxDiscountFen
		row.BonusPoints = in.bonusPoints
		row.BonusBps = in.bonusBps
		row.MaxBonusPoints = in.maxBonusPoints
		row.MinOrderAmountFen = in.minOrderAmountFen
		row.MinPayableFen = in.minPayableFen
		row.AllowStackTierBonus = in.allowStackTierBonus
		row.AllowEpay = in.allowEpay
		row.TotalQuota = in.totalQuota
		row.PerUserLimit = in.perUserLimit
		row.ValidFrom = in.validFrom
		row.ValidTo = in.validTo
		row.LockVersion = nextVersion
		row.UpdateUser = snowflake.ID(tx.Actor.UserID)
		row.UpdateTime = now
		saved = row
		return nil
	})
	if err != nil {
		return nil, err
	}
	return campaignView(saved, hasCodes), nil
}

// SetPromoCampaignState 按乐观锁执行活动状态流转：DRAFT -> ACTIVE/ENDED，ACTIVE <-> PAUSED，ACTIVE/PAUSED -> ENDED（ENDED 不可逆）。
func (s Service) SetPromoCampaignState(ctx context.Context, req *v1.SetPromoCampaignStateRequest) (*v1.PromoCampaign, error) {
	session, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	if req == nil {
		return nil, domain.Invalid()
	}
	id, err := domain.ID(req.GetId())
	if err != nil {
		return nil, err
	}
	expectedVersion, err := parsePositiveDecimal(req.GetLockVersion())
	if err != nil {
		return nil, domain.Invalid()
	}
	target := req.GetTargetState()
	if target != CampaignActive && target != CampaignPaused && target != CampaignEnded {
		return nil, domain.Invalid()
	}

	var saved CampaignRecord
	var hasCodes bool
	err = session.Transaction(ctx, func(tx *domain.Session) error {
		var row CampaignRecord
		if err := domain.Lock(tx.Live("promo_campaign").Where("id = ?", id)).Take(&row).Error; err != nil {
			return err
		}
		if row.LockVersion != expectedVersion || row.LockVersion == math.MaxInt64 {
			return domain.Fail(xerr.CommerceConflict)
		}
		if !allowedCampaignTransition(row.CampaignState, target) {
			return domain.Invalid()
		}
		codesExist, _, err := campaignHasCodesOrUsages(tx, row.ID)
		if err != nil {
			return err
		}
		hasCodes = codesExist

		nextVersion := row.LockVersion + 1
		now := s.now()
		res := tx.Live("promo_campaign").
			Where("id = ? AND lock_version = ?", row.ID, expectedVersion).
			Updates(map[string]any{
				"campaign_state": target,
				"lock_version":   nextVersion,
				"update_user":    tx.Actor.UserID,
				"update_time":    now,
			})
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 1 {
			return domain.Fail(xerr.CommerceConflict)
		}
		row.CampaignState = target
		row.LockVersion = nextVersion
		row.UpdateUser = snowflake.ID(tx.Actor.UserID)
		row.UpdateTime = now
		saved = row
		return nil
	})
	if err != nil {
		return nil, err
	}
	return campaignView(saved, hasCodes), nil
}

func allowedCampaignTransition(from, to string) bool {
	switch from {
	case CampaignDraft:
		return to == CampaignActive || to == CampaignEnded
	case CampaignActive:
		return to == CampaignPaused || to == CampaignEnded
	case CampaignPaused:
		return to == CampaignActive || to == CampaignEnded
	case CampaignEnded:
		return false
	default:
		return false
	}
}

func campaignHasCodesOrUsages(tx *domain.Session, campaignID snowflake.ID) (bool, bool, error) {
	var codeCount int64
	if err := tx.Live("promo_code").Where("campaign_id = ?", campaignID).Limit(1).Count(&codeCount).Error; err != nil {
		return false, false, err
	}
	var usageCount int64
	if err := tx.Table("promo_usage").Where("campaign_id = ?", campaignID).Limit(1).Count(&usageCount).Error; err != nil {
		return false, false, err
	}
	return codeCount > 0, usageCount > 0, nil
}

func campaignView(row CampaignRecord, hasCodes bool) *v1.PromoCampaign {
	return &v1.PromoCampaign{
		Id:                  row.ID.String(),
		Scene:               row.Scene,
		Name:                row.Name,
		BenefitType:         row.BenefitType,
		ApplyPricingMode:    row.ApplyPricingMode,
		DiscountFen:         decimal(row.DiscountFen),
		DiscountBps:         row.DiscountBps,
		MaxDiscountFen:      decimal(row.MaxDiscountFen),
		BonusPoints:         decimal(row.BonusPoints),
		BonusBps:            row.BonusBps,
		MaxBonusPoints:      decimal(row.MaxBonusPoints),
		MinOrderAmountFen:   decimal(row.MinOrderAmountFen),
		MinPayableFen:       decimal(row.MinPayableFen),
		AllowStackTierBonus: row.AllowStackTierBonus,
		AllowEpay:           row.AllowEpay,
		TotalQuota:          row.TotalQuota,
		ReservedCount:       row.ReservedCount,
		UsedCount:           row.UsedCount,
		LateCommittedCount:  row.LateCommittedCount,
		PerUserLimit:        row.PerUserLimit,
		ValidFrom:           formatUTCTimestamp(row.ValidFrom),
		ValidTo:             formatUTCTimestamp(row.ValidTo),
		CampaignState:       row.CampaignState,
		LockVersion:         decimal(row.LockVersion),
		HasCodes:            hasCodes,
		CreatedAt:           formatUTCTimestamp(row.CreateTime),
		UpdatedAt:           formatUTCTimestamp(row.UpdateTime),
	}
}

func loadLiveCampaign(tx *domain.Session, id snowflake.ID, lock bool) (CampaignRecord, error) {
	var row CampaignRecord
	q := tx.Live("promo_campaign").Where("id = ?", id)
	if lock {
		q = domain.Lock(q)
	}
	err := q.Take(&row).Error
	if err != nil {
		if err == gorm.ErrRecordNotFound {
			return CampaignRecord{}, gorm.ErrRecordNotFound
		}
		return CampaignRecord{}, err
	}
	return row, nil
}
