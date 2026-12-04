// Package order 隐藏兑换原子事务、持久幂等、历史快照和本人取货。
package order

import (
	"context"
	"regexp"
	"strconv"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/catalog"
	"github.com/go-blade/services/commerce/internal/domain"
)

var purchaseConfirmationPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

// PreviewPurchase 返回本人购买一个 VPN 周期的可确认条件及限制原因。
func (o Service) PreviewPurchase(ctx context.Context, r *v1.ShopPurchasePreviewRequest) (*v1.ShopPurchasePreview, error) {
	id, err := domain.ID(r.GetSkuId())
	if err != nil {
		return nil, err
	}
	session, err := domain.Open(ctx, o.DB, o.Tenant)
	if err != nil {
		return nil, err
	}
	checked, err := o.Catalog.VerifyPurchase(ctx, session, id, 0, 1)
	if err != nil {
		return nil, err
	}
	preview := checked.VPN
	terms, period := preview.GetTerms(), preview.GetTerms().GetPeriod()
	out := &v1.ShopPurchasePreview{
		PointsPrice: strconv.FormatInt(checked.SKU.PointsPrice, 10), SaleRevision: strconv.FormatInt(checked.SKU.SaleRevision, 10),
		VersionId: checked.Binding.VersionID, Action: terms.GetAction(), Reason: preview.GetReason(),
		StartsAt: period.GetStartsAt(), ExpiresAt: period.GetExpiresAt(), CommittedUntil: preview.GetCommittedUntil(),
		DurationDays: preview.GetDurationDays(), VersionTitle: preview.GetVersion().GetTitle(),
	}
	if preview.GetVersion() != nil {
		out.QuotaBytes = strconv.FormatInt(preview.GetQuotaBytes(), 10)
	}
	if terms != nil {
		out.PreviousExpiresAt = terms.GetDirectRenewal().GetPreviousExpiresAt()
		out.RenewedExpiresAt = terms.GetDirectRenewal().GetExpiresAt()
		out.Confirmation = purchaseConfirmation(session, checked)
	}
	return out, nil
}

func purchaseConfirmation(session *domain.Session, checked *catalog.VerifiedPurchase) string {
	terms := checked.VPN.GetTerms()
	period := terms.GetPeriod()
	direct := terms.GetDirectRenewal()
	return domain.Digest("VPN_PURCHASE_V2", session.Tenant, session.Actor.UserID, checked.SKU.ProductID, checked.SKU.ID,
		checked.SKU.SaleRevision, checked.SKU.PointsPrice, checked.Binding.VersionID,
		checked.VPN.GetDurationDays(), checked.VPN.GetQuotaBytes(), terms.GetAction(), period.GetStartsAt(), period.GetExpiresAt(),
		direct.GetSubscriptionId(), direct.GetPreviousExpiresAt(), direct.GetExpiresAt())
}

func checkVPNConfirmation(session *domain.Session, checked *catalog.VerifiedPurchase, raw string) error {
	if checked == nil || checked.VPN == nil {
		if raw != "" {
			return domain.Invalid()
		}
		return nil
	}
	switch checked.VPN.GetReason() {
	case "":
		if (raw != "" || checked.VPN.GetTerms().GetDirectRenewal() != nil) && raw != purchaseConfirmation(session, checked) {
			return domain.Fail(xerr.CommerceSaleChanged)
		}
		return nil
	case "plan_conflict", "plan_change_scheduled", "product_conflict":
		return domain.Fail(xerr.CommerceVPNPlanConflict)
	case "commerce_fulfillment_disabled", "version_not_found", "version_unavailable", "account_unavailable",
		"account_panel_mismatch", "panel_unavailable", "default_panel_required", "schedule_limit":
		return domain.Fail(xerr.CommerceNotSaleable)
	default:
		return domain.Fail(xerr.CommerceUnavailable)
	}
}
