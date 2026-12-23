// Package order 隐藏兑换原子事务、持久幂等、历史快照和本人取货。
package order

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"regexp"
	"strconv"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/database"
	pkgfulfillment "github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/catalog"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"gorm.io/gorm"
)

const upgradeQuoteTTL = 5 * time.Minute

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
		PointsPrice:              strconv.FormatInt(checked.SKU.PointsPrice, 10),
		SaleRevision:             strconv.FormatInt(checked.SKU.SaleRevision, 10),
		VersionId:                checked.Binding.VersionID,
		Action:                   terms.GetAction(),
		Reason:                   preview.GetReason(),
		StartsAt:                 period.GetStartsAt(),
		ExpiresAt:                period.GetExpiresAt(),
		CommittedUntil:           preview.GetCommittedUntil(),
		DurationDays:             preview.GetDurationDays(),
		VersionTitle:             preview.GetVersion().GetTitle(),
		CurrentTier:              preview.GetCurrentTier(),
		TargetTier:               preview.GetTargetTier(),
		CurrentPlanName:          preview.GetCurrentPlanName(),
		PendingRenewalOrderIds:   append([]string(nil), preview.GetPendingRenewalOrderIds()...),
		PendingDowngradeOrderId:  preview.GetPendingDowngradeOrderId(),
		PendingDowngradeStartsAt: preview.GetPendingDowngradeStartsAt(),
	}
	if preview.GetVersion() != nil {
		out.QuotaBytes = strconv.FormatInt(preview.GetQuotaBytes(), 10)
	}
	if terms != nil {
		switch terms.GetAction() {
		case "upgrade":
			up := terms.GetUpgrade()
			if up == nil {
				return nil, domain.Fail(xerr.CommerceUnavailable)
			}
			sourceSubID, parseErr := domain.ID(up.GetSourceSubscriptionId())
			if parseErr != nil {
				return nil, domain.Fail(xerr.CommerceUnavailable)
			}
			var sourceOrderID snowflake.ID
			var sourcePaidPoints int64
			if rawOrderID := up.GetSourceOrderId(); rawOrderID != "" && rawOrderID != "0" {
				parsedOID, oidErr := domain.ID(rawOrderID)
				if oidErr != nil {
					return nil, domain.Fail(xerr.CommerceUnavailable)
				}
				var srcOrd model.Order
				if err := session.Live("order").Where("id = ? AND buyer_id = ? AND status = 1", parsedOID, session.Actor.UserID).Take(&srcOrd).Error; err != nil {
					if errors.Is(err, gorm.ErrRecordNotFound) {
						return nil, domain.Fail(xerr.CommerceNotFound)
					}
					return nil, err
				}
				if srcOrd.UpgradeCreditLocked {
					return nil, domain.Fail(xerr.CommerceVPNPlanConflict)
				}
				refunded, refErr := isOrderRefunded(session, srcOrd.ID)
				if refErr != nil {
					return nil, refErr
				}
				sourceOrderID = srcOrd.ID
				if !refunded {
					effectivePaid := srcOrd.TotalPoints
					if srcOrd.VPNChangeAction == "upgrade" && srcOrd.CreditPoints > 0 && srcOrd.OriginalPoints == srcOrd.TotalPoints+srcOrd.CreditPoints {
						effectivePaid = srcOrd.OriginalPoints
					}
					if effectivePaid > 0 {
						sourcePaidPoints = effectivePaid
					}
				}
			}

			now := domain.Now()
			expiresAt := now.Add(upgradeQuoteTTL)
			quoteExpiresAtUnix := expiresAt.Unix()
			if r.GetPreviewOnly() {
				quoteExpiresAtUnix = 0
			}
			quotedAtUnix := now.Unix()
			if up.GetPreviewedAt() > 0 {
				quotedAtUnix = up.GetPreviewedAt()
			}
			breakdown := CalculateUpgradeCredit(UpgradeCreditInput{
				SourceOrderID:        sourceOrderID.Int64(),
				SourceSubscriptionID: sourceSubID.Int64(),
				SourcePaidPoints:     sourcePaidPoints,
				SourceStartsAt:       up.GetSourceStartsAt(),
				SourceExpiresAt:      up.GetSourceExpiresAt(),
				SourceQuotaBytes:     up.GetSourceQuotaBytes(),
				SourceUsedBytes:      up.GetSourceUsedBytes(),
				TargetPrice:          checked.SKU.PointsPrice,
				QuotedAt:             quotedAtUnix,
				QuoteExpiresAt:       quoteExpiresAtUnix,
			})
			if out.CurrentTier == 0 {
				out.CurrentTier = up.GetSourceTier()
			}
			if out.TargetTier == 0 {
				out.TargetTier = up.GetTargetTier()
			}
			out.UpgradeCredit = breakdown.ToProto()
			out.PayablePoints = strconv.FormatInt(breakdown.PayablePoints, 10)
			if !r.GetPreviewOnly() {
				detailBytes, err := json.Marshal(breakdown)
				if err != nil {
					return nil, err
				}
				quoteToken, err := newUpgradeQuoteToken()
				if err != nil {
					return nil, err
				}
				quote := model.UpgradeQuote{
					ID:                   snowflake.NextID(),
					QuoteToken:           quoteToken,
					BuyerID:              snowflake.ID(session.Actor.UserID),
					ProductID:            checked.SKU.ProductID,
					SKUID:                checked.SKU.ID,
					SaleRevision:         checked.SKU.SaleRevision,
					VersionID:            checked.Binding.VersionID,
					SourceSubscriptionID: sourceSubID,
					SourceOrderID:        sourceOrderID,
					SourceTier:           up.GetSourceTier(),
					TargetTier:           up.GetTargetTier(),
					SourceStartsAt:       up.GetSourceStartsAt(),
					SourceExpiresAt:      up.GetSourceExpiresAt(),
					SourceQuotaBytes:     up.GetSourceQuotaBytes(),
					SourceUsedBytes:      up.GetSourceUsedBytes(),
					OriginalPoints:       breakdown.OriginalPoints,
					CreditPoints:         breakdown.CreditPoints,
					PayablePoints:        breakdown.PayablePoints,
					DetailJSON:           string(detailBytes),
					QuotedAt:             now,
					ExpiresAt:            expiresAt,
				}
				writeCtx := database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})
				if err := session.Insert(writeCtx, &quote); err != nil {
					return nil, err
				}
				out.QuoteExpiresAt = quoteExpiresAtUnix
				out.Confirmation = quoteToken
			}
		case "downgrade":
			down := terms.GetDowngrade()
			if down == nil {
				return nil, domain.Fail(xerr.CommerceUnavailable)
			}
			out.StartsAt = down.GetStartsAt()
			out.ExpiresAt = down.GetExpiresAt()
			out.DowngradeEffectiveAt = down.GetStartsAt()
			if out.CurrentTier == 0 {
				out.CurrentTier = down.GetSourceTier()
			}
			if out.TargetTier == 0 {
				out.TargetTier = down.GetTargetTier()
			}
			out.PayablePoints = strconv.FormatInt(checked.SKU.PointsPrice, 10)
			out.Confirmation = PurchaseConfirmation(session, checked)
		default:
			out.PreviousExpiresAt = terms.GetDirectRenewal().GetPreviousExpiresAt()
			out.RenewedExpiresAt = terms.GetDirectRenewal().GetExpiresAt()
			out.PayablePoints = strconv.FormatInt(checked.SKU.PointsPrice, 10)
			out.Confirmation = PurchaseConfirmation(session, checked)
		}
	}
	return out, nil
}

func newUpgradeQuoteToken() (string, error) {
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(raw[:]), nil
}

func isOrderRefunded(s *domain.Session, orderID snowflake.ID) (bool, error) {
	var failedTaskCount int64
	if err := s.Table("fulfillment_task").
		Where("order_id = ? AND state = ?", orderID, int32(pkgfulfillment.NotDelivered)).
		Count(&failedTaskCount).Error; err != nil {
		return false, err
	}
	if failedTaskCount > 0 {
		return true, nil
	}
	refunded, err := refundedOrders(s, []snowflake.ID{orderID})
	if err != nil {
		return false, err
	}
	return refunded[orderID], nil
}

// PurchaseConfirmation 为非升档的 VPN 购买动作生成确定性确认摘要。
func PurchaseConfirmation(session *domain.Session, checked *catalog.VerifiedPurchase) string {
	terms := checked.VPN.GetTerms()
	if down := terms.GetDowngrade(); down != nil {
		return domain.Digest("VPN_DOWNGRADE_V1", session.Tenant, session.Actor.UserID, checked.SKU.ProductID, checked.SKU.ID,
			checked.SKU.SaleRevision, checked.SKU.PointsPrice, checked.Binding.VersionID,
			checked.VPN.GetDurationDays(), checked.VPN.GetQuotaBytes(), terms.GetAction(),
			down.GetSourceSubscriptionId(), down.GetSourceTier(), down.GetTargetTier(), down.GetStartsAt(), down.GetExpiresAt())
	}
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
		terms := checked.VPN.GetTerms()
		if terms.GetAction() == "upgrade" {
			if !purchaseConfirmationPattern.MatchString(raw) {
				return domain.Fail(xerr.CommerceSaleChanged)
			}
			return nil
		}
		if (raw != "" || terms.GetDirectRenewal() != nil || terms.GetDowngrade() != nil) && raw != PurchaseConfirmation(session, checked) {
			return domain.Fail(xerr.CommerceSaleChanged)
		}
		return nil
	case "pending_renewals_must_refund":
		return domain.Fail(xerr.CommerceVPNPendingRenewalsRequired)
	case "downgrade_pending":
		return domain.Fail(xerr.CommerceVPNDowngradePending)
	case "account_frozen":
		return domain.Fail(xerr.CommerceVPNAccountFrozen)
	case "plan_conflict", "plan_change_scheduled", "product_conflict":
		return domain.Fail(xerr.CommerceVPNPlanConflict)
	case "commerce_fulfillment_disabled", "version_not_found", "version_unavailable", "account_unavailable",
		"account_panel_mismatch", "panel_unavailable", "default_panel_required", "schedule_limit", "inbound_unavailable":
		return domain.Fail(xerr.CommerceNotSaleable)
	default:
		return domain.Fail(xerr.CommerceUnavailable)
	}
}
