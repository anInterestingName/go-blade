package promo

import (
	"context"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/services/commerce/internal/domain"
)

type usageWithCodeRow struct {
	UsageRecord
	DisplayCode string
}

// ListPromoUsages 分页查询指定活动下的优惠码预占、核销、释放与迟到实收记录。
func (s Service) ListPromoUsages(ctx context.Context, req *v1.ListPromoUsagesRequest) (*v1.PromoUsageList, error) {
	session, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	current, size, err := domain.Page(req.GetCurrent(), req.GetSize())
	if err != nil {
		return nil, err
	}
	campaignID, err := domain.ID(req.GetCampaignId())
	if err != nil {
		return nil, err
	}
	codeID, err := domain.OptionalID(req.GetCodeId())
	if err != nil {
		return nil, err
	}
	userID, err := domain.OptionalID(req.GetUserId())
	if err != nil {
		return nil, err
	}
	stateFilter := req.GetState()
	if stateFilter != "" && !validUsageState(stateFilter) {
		return nil, domain.Invalid()
	}

	base := session.DB.Table("blade_commerce_promo_usage AS u").
		Joins("JOIN blade_commerce_promo_code AS c ON c.tenant_id = u.tenant_id AND c.id = u.code_id").
		Where("u.tenant_id = ? AND u.campaign_id = ?", session.Tenant, campaignID)
	if codeID != nil {
		base = base.Where("u.code_id = ?", *codeID)
	}
	if userID != nil {
		base = base.Where("u.user_id = ?", *userID)
	}
	if stateFilter != "" {
		base = base.Where("u.state = ?", stateFilter)
	}

	var total int64
	if err := base.Count(&total).Error; err != nil {
		return nil, err
	}
	var rows []usageWithCodeRow
	if err := base.Select("u.*, c.display_code").
		Order("u.reserved_at DESC, u.id DESC").
		Offset(int((current - 1) * size)).
		Limit(int(size)).
		Find(&rows).Error; err != nil {
		return nil, err
	}

	records := make([]*v1.PromoUsage, 0, len(rows))
	for _, row := range rows {
		records = append(records, usageView(row))
	}
	return &v1.PromoUsageList{
		Records: records,
		Total:   decimal(total),
		Current: current,
		Size:    size,
	}, nil
}

func usageView(row usageWithCodeRow) *v1.PromoUsage {
	return &v1.PromoUsage{
		Id:                  row.ID.String(),
		Scene:               row.Scene,
		CampaignId:          row.CampaignID.String(),
		BatchId:             row.BatchID.String(),
		CodeId:              row.CodeID.String(),
		DisplayCode:         row.DisplayCode,
		UserId:              row.UserID.String(),
		BizRefType:          row.BizRefType,
		BizRefId:            row.BizRefID.String(),
		State:               row.State,
		OriginalAmountFen:   decimal(row.OriginalAmountFen),
		DiscountAmountFen:   decimal(row.DiscountAmountFen),
		PayableAmountFen:    decimal(row.PayableAmountFen),
		PromoBonusPoints:    decimal(row.PromoBonusPoints),
		BenefitSnapshotJson: row.BenefitSnapshotJSON,
		ReleaseReason:       row.ReleaseReason,
		ReservedAt:          formatUTCTimestamp(row.ReservedAt),
		CommittedAt:         formatOptionalTimestamp(row.CommittedAt),
		ReleasedAt:          formatOptionalTimestamp(row.ReleasedAt),
	}
}
