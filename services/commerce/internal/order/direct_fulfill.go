package order

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/go-blade/api/events"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/asset"
	"github.com/go-blade/services/commerce/internal/catalog"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/fulfillment"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/servicefulfillment"
	"github.com/go-blade/services/commerce/internal/settlement"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

// DirectFulfillOutcome 描述直付实收后原子成交或转余额兜底的结构化结果。
type DirectFulfillOutcome struct {
	Handled        bool
	Transitioned   bool
	Completed      bool
	Fallback       bool
	DirectID       snowflake.ID
	BuyerID        snowflake.ID
	OrderID        snowflake.ID
	ProductName    string
	SKUName        string
	CashAmountFen  int64
	FallbackReason string
}

// FulfillDirectPurchase 在直付实收后按严格 DAG 锁序完成入账与原子成交，或在确定性异常时保留现金到余额并落入 FALLBACK_CREDITED。
func (o Service) FulfillDirectPurchase(ctx context.Context, session *domain.Session, rechargeID snowflake.ID) (DirectFulfillOutcome, error) {
	if rechargeID <= 0 {
		return DirectFulfillOutcome{}, domain.Invalid()
	}
	baseSession := session
	if baseSession == nil {
		if o.DB == nil || o.Tenant == "" {
			return DirectFulfillOutcome{}, domain.Invalid()
		}
		baseSession = &domain.Session{
			DB:     o.DB.WithContext(database.WithSensitiveSQL(tenant.WithTenant(ctx, o.Tenant))),
			Tenant: o.Tenant,
		}
	}
	sysCtx := jwt.WithClaims(tenant.WithTenant(ctx, baseSession.Tenant), nil)
	sysSession := &domain.Session{DB: baseSession.DB, Tenant: baseSession.Tenant}

	var preDP model.DirectPurchase
	if err := sysSession.Live("direct_purchase").Where("recharge_id = ?", rechargeID).Take(&preDP).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return DirectFulfillOutcome{Handled: false}, nil
		}
		return DirectFulfillOutcome{}, err
	}
	if preDP.IntentState != model.DirectPurchaseStatePaidPendingFulfill {
		return directOutcomeFromModel(preDP), nil
	}

	var (
		checked           *catalog.VerifiedPurchase
		preFallbackReason string
	)
	if preDP.VPNChangeAction == "upgrade" && preDP.QuoteExpiresAt != nil && domain.Now().After(*preDP.QuoteExpiresAt) {
		preFallbackReason = model.FallbackReasonQuoteExpired
	} else if preDP.DeliveryType == model.DeliveryService {
		buyerClaims := &jwt.BladeClaims{
			TenantID: sysSession.Tenant,
			UserID:   preDP.BuyerID.Int64(),
			DeptID:   preDP.BuyerDeptID.Int64(),
		}
		buyerCtx := jwt.WithClaims(tenant.WithTenant(ctx, sysSession.Tenant), buyerClaims)
		buyerSession := &domain.Session{
			DB:     sysSession.DB,
			Actor:  *buyerClaims,
			Tenant: sysSession.Tenant,
		}
		var verifyErr error
		checked, verifyErr = o.Catalog.VerifyPurchase(buyerCtx, buyerSession, preDP.SKUID, preDP.SaleRevision, preDP.Quantity)
		if verifyErr != nil {
			reason, retryable := classifyServicePrecheckError(verifyErr)
			if retryable {
				return DirectFulfillOutcome{}, verifyErr
			}
			preFallbackReason = reason
		} else if checked != nil && checked.VPN != nil {
			readCtx, cancel := context.WithTimeout(rpc.WithRetryDisabled(buyerCtx), 500*time.Millisecond)
			salesErr := o.Catalog.Providers.RequireSales(readCtx, checked.Binding.ProviderCode)
			cancel()
			if salesErr != nil {
				reason, retryable := classifyServicePrecheckError(salesErr)
				if retryable {
					return DirectFulfillOutcome{}, salesErr
				}
				preFallbackReason = reason
			} else if vpnErr := checkVPNConfirmation(buyerSession, checked, preDP.VPNConfirmation); vpnErr != nil {
				reason, retryable := classifyServicePrecheckError(vpnErr)
				if retryable {
					return DirectFulfillOutcome{}, vpnErr
				}
				preFallbackReason = reason
			}
		}
	}

	var outcome DirectFulfillOutcome
	err := sysSession.Transaction(sysCtx, func(tx *domain.Session) error {
		// 严格 DAG 加锁顺序：recharge_order -> direct_purchase -> product -> sku -> asset_account -> card。
		var credit struct {
			ID          snowflake.ID `gorm:"column:id"`
			BuyerID     snowflake.ID `gorm:"column:buyer_id"`
			AccountID   snowflake.ID `gorm:"column:account_id"`
			Points      int64        `gorm:"column:points"`
			CreditState string       `gorm:"column:credit_state"`
			OrderScene  string       `gorm:"column:order_scene"`
		}
		if err := domain.Lock(tx.Live("recharge_order").Where("id = ?", rechargeID)).
			Select("id, buyer_id, account_id, points, credit_state, order_scene").
			Take(&credit).Error; err != nil {
			return err
		}
		if credit.OrderScene != model.OrderSceneDirectPurchase {
			outcome = DirectFulfillOutcome{Handled: false}
			return nil
		}

		var dp model.DirectPurchase
		if err := domain.Lock(tx.Live("direct_purchase").Where("recharge_id = ?", rechargeID)).Take(&dp).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				outcome = DirectFulfillOutcome{Handled: false}
				return nil
			}
			return err
		}
		if dp.IntentState != model.DirectPurchaseStatePaidPendingFulfill {
			outcome = directOutcomeFromModel(dp)
			return nil
		}

		fallbackReason := preFallbackReason
		var (
			product *model.Product
			sku     *model.SKU
		)
		var skuProbe model.SKU
		if err := tx.Live("sku").Where("id = ?", dp.SKUID).Take(&skuProbe).Error; err != nil {
			if !errors.Is(err, gorm.ErrRecordNotFound) {
				return err
			}
			if fallbackReason == "" {
				fallbackReason = model.FallbackReasonNotSaleable
			}
		} else {
			var p model.Product
			if err := domain.LockShare(tx.Live("product").Where("id = ?", dp.ProductID)).Take(&p).Error; err != nil {
				if !errors.Is(err, gorm.ErrRecordNotFound) {
					return err
				}
				if fallbackReason == "" {
					fallbackReason = model.FallbackReasonNotSaleable
				}
			} else {
				var sRow model.SKU
				if err := domain.LockShare(tx.Live("sku").Where("id = ? AND product_id = ?", dp.SKUID, p.ID)).Take(&sRow).Error; err != nil {
					if !errors.Is(err, gorm.ErrRecordNotFound) {
						return err
					}
					if fallbackReason == "" {
						fallbackReason = model.FallbackReasonNotSaleable
					}
				} else {
					product = &p
					sku = &sRow
				}
			}
		}

		now := domain.Now()
		var (
			lockedQuote       *model.UpgradeQuote
			lockedSourceOrder *model.Order
		)
		if dp.VPNChangeAction == "upgrade" && fallbackReason == "" && product != nil && sku != nil {
			if dp.QuoteExpiresAt != nil && now.After(*dp.QuoteExpiresAt) {
				fallbackReason = model.FallbackReasonQuoteExpired
			} else {
				var quote model.UpgradeQuote
				qErr := domain.Lock(tx.Live("upgrade_quote").Where("quote_token = ? AND buyer_id = ?", dp.VPNConfirmation, dp.BuyerID)).Take(&quote).Error
				if errors.Is(qErr, gorm.ErrRecordNotFound) {
					fallbackReason = model.FallbackReasonSaleChanged
				} else if qErr != nil {
					return qErr
				} else if !quote.ExpiresAt.After(now) {
					fallbackReason = model.FallbackReasonQuoteExpired
				} else if quote.SKUID != dp.SKUID || quote.SaleRevision != dp.SaleRevision ||
					quote.PayablePoints != dp.TotalPoints || quote.OriginalPoints != dp.OriginalPoints || quote.CreditPoints != dp.CreditPoints {
					fallbackReason = model.FallbackReasonSaleChanged
				} else if quote.ConsumedOrderID != nil {
					fallbackReason = model.FallbackReasonVPNConflict
				} else if checked == nil || checked.VPN == nil || checked.VPN.GetTerms().GetAction() != "upgrade" ||
					checked.VPN.GetTerms().GetUpgrade() == nil ||
					checked.VPN.GetTerms().GetUpgrade().GetSourceSubscriptionId() != quote.SourceSubscriptionID.String() {
					fallbackReason = model.FallbackReasonVPNConflict
				} else {
					lockedQuote = &quote
					if quote.SourceOrderID > 0 {
						var srcOrder model.Order
						sErr := domain.Lock(tx.Live("order").Where("id = ? AND buyer_id = ? AND status = 1", quote.SourceOrderID, dp.BuyerID)).Take(&srcOrder).Error
						if errors.Is(sErr, gorm.ErrRecordNotFound) {
							fallbackReason = model.FallbackReasonSaleChanged
						} else if sErr != nil {
							return sErr
						} else if srcOrder.UpgradeCreditLocked {
							fallbackReason = model.FallbackReasonVPNConflict
						} else {
							refunded, refErr := isOrderRefunded(tx, srcOrder.ID)
							if refErr != nil {
								return refErr
							}
							if refunded {
								fallbackReason = model.FallbackReasonSaleChanged
							} else {
								lockedSourceOrder = &srcOrder
							}
						}
					}
				}
			}
		}

		var account *model.AssetAccount
		switch credit.CreditState {
		case "PENDING":
			entry, acc, err := asset.CreditDirectPay(sysCtx, tx, credit.ID, credit.AccountID, credit.BuyerID, credit.Points, dp.ProductName)
			if err != nil {
				return err
			}
			if err := tx.Live("recharge_order").Where("id = ?", credit.ID).Updates(tx.Updates(map[string]any{
				"credit_state":        "CREDITED",
				"credit_entry_id":     entry.ID,
				"next_credit_at":      nil,
				"credit_failure_code": "",
			})).Error; err != nil {
				return err
			}
			account = acc
		case "CREDITED":
			acc, err := asset.LockAccountByID(tx, credit.AccountID, credit.BuyerID)
			if err != nil {
				return err
			}
			if acc.Status != model.AccountActive {
				return domain.Fail(xerr.CommerceAccountFrozen)
			}
			account = acc
		default:
			outcome = directOutcomeFromModel(dp)
			return nil
		}

		if fallbackReason == "" {
			if product == nil || sku == nil {
				fallbackReason = model.FallbackReasonNotSaleable
			} else if err := catalog.Saleable(sysCtx, tx, product, sku); err != nil {
				if isOrderCode(err, xerr.CommerceNotSaleable) {
					fallbackReason = model.FallbackReasonNotSaleable
				} else {
					return err
				}
			} else if product.DeliveryType != dp.DeliveryType {
				fallbackReason = model.FallbackReasonNotSaleable
			} else if sku.SaleRevision != dp.SaleRevision || sku.PointsPrice != dp.UnitPoints {
				fallbackReason = model.FallbackReasonSaleChanged
			} else if product.DeliveryType == model.DeliveryService {
				if err := catalog.CheckPurchase(sysCtx, tx, sku, checked); err != nil {
					switch {
					case isOrderCode(err, xerr.CommerceSaleChanged):
						fallbackReason = model.FallbackReasonSaleChanged
					case isOrderCode(err, xerr.CommerceNotSaleable):
						fallbackReason = model.FallbackReasonVPNConflict
					default:
						return err
					}
				}
			}
		}

		if fallbackReason == "" && lockedQuote != nil {
			conflict, err := hasActiveUpgradeOrder(tx, dp.BuyerID, lockedQuote.SourceSubscriptionID)
			if err != nil {
				return err
			}
			if conflict {
				fallbackReason = model.FallbackReasonVPNConflict
			}
		}

		if fallbackReason == "" && account.Available < dp.TotalPoints {
			fallbackReason = model.FallbackReasonInsufficientBalance
		}

		var (
			cards     []model.Card
			fileAsset model.ProductAsset
		)
		if fallbackReason == "" {
			switch product.DeliveryType {
			case model.DeliveryCard:
				selected, err := o.Inventory.Select(sysCtx, tx, product, sku, dp.Quantity)
				if err != nil {
					if isOrderCode(err, xerr.CommerceStockInsufficient) {
						fallbackReason = model.FallbackReasonOutOfStock
					} else {
						return err
					}
				} else {
					cards = selected
				}
			case model.DeliveryFile:
				if err := tx.Table("product_asset").Where("sku_id = ?", sku.ID).Order("version DESC").Take(&fileAsset).Error; err != nil {
					if errors.Is(err, gorm.ErrRecordNotFound) {
						fallbackReason = model.FallbackReasonFileUnavailable
					} else {
						return err
					}
				}
			case model.DeliveryService:
				if checked == nil || checked.VPN == nil {
					fallbackReason = model.FallbackReasonVPNConflict
				}
			default:
				fallbackReason = model.FallbackReasonNotSaleable
			}
		}

		if fallbackReason != "" {
			if err := tx.Live("direct_purchase").
				Where("id = ? AND intent_state = ?", dp.ID, model.DirectPurchaseStatePaidPendingFulfill).
				Updates(tx.Updates(map[string]any{
					"intent_state":     model.DirectPurchaseStateFallbackCredited,
					"fallback_reason":  fallbackReason,
					"fulfill_attempts": dp.FulfillAttempts + 1,
					"fulfilled_at":     now,
				})).Error; err != nil {
				return err
			}
			domain.InvokeDirectPurchaseEventHook(ctx, tx, events.PaymentUpdatedEvent{
				TenantID:    tx.Tenant,
				BuyerID:     events.ID(dp.BuyerID),
				BizType:     "DIRECT_PURCHASE",
				BizID:       events.ID(dp.ID),
				State:       model.DirectPurchaseStateFallbackCredited,
				CreditState: "CREDITED",
				UpdatedAt:   now.UTC().Format(time.RFC3339Nano),
			})
			outcome = DirectFulfillOutcome{
				Handled:        true,
				Transitioned:   true,
				Fallback:       true,
				DirectID:       dp.ID,
				BuyerID:        dp.BuyerID,
				ProductName:    dp.ProductName,
				SKUName:        dp.SKUName,
				CashAmountFen:  dp.CashAmountFen,
				FallbackReason: fallbackReason,
			}
			return nil
		}

		buyerClaims := &jwt.BladeClaims{
			TenantID: tx.Tenant,
			UserID:   dp.BuyerID.Int64(),
			DeptID:   dp.BuyerDeptID.Int64(),
		}
		buyerCtx := jwt.WithClaims(
			database.WithDataScope(tenant.WithTenant(ctx, tx.Tenant), database.DataScope{Type: database.DataScopeAll}),
			buyerClaims,
		)
		buyerTx := *tx
		buyerTx.Actor = *buyerClaims

		orderID := snowflake.NextID()
		balancePoints := dp.TotalPoints - dp.CashPoints
		settlementMethod := model.SettlementDirectPay
		if balancePoints > 0 {
			settlementMethod = model.SettlementMixed
		}
		originalPoints := dp.OriginalPoints
		if originalPoints == 0 {
			originalPoints = dp.TotalPoints
		}
		ord := model.Order{
			ID:                         orderID,
			OrderNo:                    "P" + orderID.String(),
			BuyerID:                    dp.BuyerID,
			BuyerDeptID:                dp.BuyerDeptID,
			SettlementMethod:           settlementMethod,
			Unit:                       model.UnitPoint,
			TotalPoints:                dp.TotalPoints,
			BalancePoints:              balancePoints,
			CashPoints:                 dp.CashPoints,
			CashAmountFen:              dp.CashAmountFen,
			CashMethod:                 dp.CashMethod,
			DirectPurchaseID:           &dp.ID,
			OriginalPoints:             originalPoints,
			CreditPoints:               dp.CreditPoints,
			CreditSourceOrderID:        dp.CreditSourceOrderID,
			CreditSourceSubscriptionID: dp.CreditSourceSubscriptionID,
			CreditDetailJSON:           dp.CreditDetailJSON,
			VPNChangeAction:            dp.VPNChangeAction,
			CompletedTime:              now,
		}
		if err := buyerTx.Insert(buyerCtx, &ord); err != nil {
			return err
		}
		if lockedQuote != nil {
			res := buyerTx.Live("upgrade_quote").
				Where("id = ? AND consumed_order_id IS NULL", lockedQuote.ID).
				Updates(buyerTx.Updates(map[string]any{"consumed_order_id": orderID}))
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected != 1 {
				return domain.Fail(xerr.CommerceVPNPlanConflict)
			}
		}
		if lockedSourceOrder != nil {
			res := buyerTx.Live("order").
				Where("id = ? AND upgrade_credit_locked = false", lockedSourceOrder.ID).
				Updates(buyerTx.Updates(map[string]any{"upgrade_credit_locked": true}))
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected != 1 {
				return domain.Fail(xerr.CommerceVPNPlanConflict)
			}
		}
		resolved, err := catalog.ResolveSKUDeliveryWithSession(buyerCtx, &buyerTx, *product, *sku)
		if err != nil {
			return err
		}
		item := model.OrderItem{
			OrderID:        orderID,
			ProductID:      product.ID,
			SKUID:          sku.ID,
			ProductName:    product.Name,
			SKUName:        sku.Name,
			SKUCode:        sku.Code,
			SaleRevision:   sku.SaleRevision,
			DeliveryType:   product.DeliveryType,
			PointsPrice:    sku.PointsPrice,
			Quantity:       dp.Quantity,
			TotalPoints:    sku.PointsPrice * int64(dp.Quantity),
			UsageGuide:     resolved.UsageGuide,
			ExchangeNotice: resolved.ExchangeNotice,
			Refundable:     resolved.Refundable,
			CoverAttachID:  catalog.ResolveEffectiveCoverID(product.CoverAttachID, sku.CoverAttachID),
		}
		if product.DeliveryType == model.DeliveryCard {
			item.UsageButtonText = resolved.UsageButtonText
			item.RedeemURL = resolved.RedeemURL
			item.CardFormatJSON = resolved.CardFormatJSON
		} else if product.DeliveryType == model.DeliveryFile {
			item.ProductAssetID = &fileAsset.ID
			item.AssetDisplayName = &fileAsset.DisplayName
		}
		if err := buyerTx.Insert(buyerCtx, &item); err != nil {
			return err
		}
		redemptionReason := formatDirectRedemptionReason(product.Name, settlementMethod, balancePoints, dp.CashAmountFen, dp.CashMethod)
		redemptionEntry, err := asset.Change(buyerCtx, &buyerTx, account, snowflake.NextID(), -dp.TotalPoints, "REDEMPTION", orderID, redemptionReason, nil)
		if err != nil {
			return err
		}
		if _, err := settlement.Record(buyerCtx, &buyerTx, ord, redemptionEntry); err != nil {
			return err
		}
		if product.DeliveryType == model.DeliveryService {
			if err := servicefulfillment.Enqueue(buyerCtx, &buyerTx, ord, checked.Binding, item, checked.VPN.GetTerms()); err != nil {
				return err
			}
		} else {
			if err := fulfillment.Complete(buyerCtx, &buyerTx, ord, item, cards); err != nil {
				return err
			}
		}
		if err := tx.Live("direct_purchase").
			Where("id = ? AND intent_state = ?", dp.ID, model.DirectPurchaseStatePaidPendingFulfill).
			Updates(tx.Updates(map[string]any{
				"intent_state":     model.DirectPurchaseStateCompleted,
				"order_id":         orderID,
				"fallback_reason":  "",
				"fulfill_attempts": dp.FulfillAttempts + 1,
				"fulfilled_at":     now,
			})).Error; err != nil {
			return err
		}
		domain.InvokeDirectPurchaseEventHook(ctx, tx, events.PaymentUpdatedEvent{
			TenantID:    tx.Tenant,
			BuyerID:     events.ID(dp.BuyerID),
			BizType:     "DIRECT_PURCHASE",
			BizID:       events.ID(dp.ID),
			State:       model.DirectPurchaseStateCompleted,
			CreditState: "CREDITED",
			OrderID:     events.ID(orderID),
			UpdatedAt:   now.UTC().Format(time.RFC3339Nano),
		})
		outcome = DirectFulfillOutcome{
			Handled:       true,
			Transitioned:  true,
			Completed:     true,
			DirectID:      dp.ID,
			BuyerID:       dp.BuyerID,
			OrderID:       orderID,
			ProductName:   product.Name,
			SKUName:       sku.Name,
			CashAmountFen: dp.CashAmountFen,
		}
		return nil
	})
	return outcome, err
}

func directOutcomeFromModel(dp model.DirectPurchase) DirectFulfillOutcome {
	out := DirectFulfillOutcome{
		Handled:        true,
		Completed:      dp.IntentState == model.DirectPurchaseStateCompleted,
		Fallback:       dp.IntentState == model.DirectPurchaseStateFallbackCredited,
		DirectID:       dp.ID,
		BuyerID:        dp.BuyerID,
		ProductName:    dp.ProductName,
		SKUName:        dp.SKUName,
		CashAmountFen:  dp.CashAmountFen,
		FallbackReason: dp.FallbackReason,
	}
	if dp.OrderID != nil {
		out.OrderID = *dp.OrderID
	}
	return out
}

func classifyServicePrecheckError(err error) (reason string, retryable bool) {
	if err == nil {
		return "", false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return "", true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return "", true
	}
	if st, ok := status.FromError(err); ok {
		switch st.Code() {
		case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted, codes.Aborted:
			return "", true
		}
	}
	switch {
	case errors.Is(err, gorm.ErrRecordNotFound), isOrderCode(err, xerr.CommerceNotFound):
		return model.FallbackReasonNotSaleable, false
	case isOrderCode(err, xerr.CommerceSaleChanged):
		return model.FallbackReasonSaleChanged, false
	case isOrderCode(err, xerr.CommerceVPNPlanConflict),
		isOrderCode(err, xerr.CommerceNotSaleable),
		isOrderCode(err, xerr.CommerceVPNPendingRenewalsRequired),
		isOrderCode(err, xerr.CommerceVPNDowngradePending),
		isOrderCode(err, xerr.CommerceVPNAccountFrozen):
		return model.FallbackReasonVPNConflict, false
	case isOrderCode(err, xerr.CommerceUnavailable):
		return "", true
	default:
		return "", true
	}
}

func isOrderCode(err error, code int) bool {
	var ce *xerr.CodeError
	return errors.As(err, &ce) && ce.Code == code
}

func formatDirectRedemptionReason(productName, settlementMethod string, balancePoints, cashAmountFen int64, cashMethod string) string {
	name := strings.TrimSpace(productName)
	if !utf8.ValidString(name) || name == "" {
		name = "直付商品"
	}
	runes := []rune(name)
	if len(runes) > 60 {
		name = strings.TrimSpace(string(runes[:60]))
	}
	if settlementMethod == model.SettlementMixed {
		methodName := "在线支付"
		switch cashMethod {
		case "ALIPAY":
			methodName = "支付宝"
		case "WECHAT":
			methodName = "微信"
		}
		return fmt.Sprintf("组合支付购买（%s：余额抵扣 ¥%s + %s实付 ¥%s）",
			name, formatDirectFen(balancePoints), methodName, formatDirectFen(cashAmountFen))
	}
	return fmt.Sprintf("商品直付购买（%s）", name)
}

func formatDirectFen(fen int64) string {
	return fmt.Sprintf("%d.%02d", fen/100, fen%100)
}
