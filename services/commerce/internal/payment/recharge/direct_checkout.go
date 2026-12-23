package recharge

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	pkgfulfillment "github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/asset"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/go-blade/services/commerce/internal/payment/configuration"
	"gorm.io/gorm"
)

const (
	// PricingModeDirect 表示按商品直付 SKU 实付金额计价。
	PricingModeDirect = "DIRECT"

	directPayMaxQuantity  = 100
	directPayPackageRunes = 100
	directPaySubjectBytes = 100
)

var directConfirmationPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

// DirectPurchaseVerification 保存服务型商品直付在写事务外的履约资格预检快照。
type DirectPurchaseVerification struct {
	ProviderCode            string
	HasVPN                  bool
	VPNReason               string
	VPNAction               string
	VPNVersionID            string
	VPNSourceSubscriptionID snowflake.ID
	VPNRequiresDigest       bool
	VPNExpectedDigest       string
	Payload                 any
}

// DirectPurchaseCatalog 为商品直付下单提供目录锁、可售性及服务履约资格核验接口。
type DirectPurchaseCatalog interface {
	VerifyDirectPurchase(ctx context.Context, s *domain.Session, skuID snowflake.ID, revision int64, quantity int32) (*DirectPurchaseVerification, error)
	RequireDirectSales(ctx context.Context, providerCode string) error
	LockSaleableSKU(ctx context.Context, tx *domain.Session, skuID snowflake.ID, checked *DirectPurchaseVerification) (*model.Product, *model.SKU, error)
}

type localDirectCatalog struct{}

func (localDirectCatalog) VerifyDirectPurchase(context.Context, *domain.Session, snowflake.ID, int64, int32) (*DirectPurchaseVerification, error) {
	return &DirectPurchaseVerification{}, nil
}

func (localDirectCatalog) RequireDirectSales(context.Context, string) error {
	return nil
}

func (localDirectCatalog) LockSaleableSKU(_ context.Context, tx *domain.Session, skuID snowflake.ID, _ *DirectPurchaseVerification) (*model.Product, *model.SKU, error) {
	var sku model.SKU
	if err := tx.Live("sku").Where("id = ?", skuID).Take(&sku).Error; err != nil {
		return nil, nil, err
	}
	var product model.Product
	if err := domain.LockShare(tx.Live("product").Where("id = ?", sku.ProductID)).Take(&product).Error; err != nil {
		return nil, nil, err
	}
	if err := domain.LockShare(tx.Live("sku").Where("id = ? AND product_id = ?", skuID, product.ID)).Take(&sku).Error; err != nil {
		return nil, nil, err
	}
	if product.Status != model.ProductPublished || sku.Status != model.SKUEnabled || sku.PointsPrice <= 0 {
		return nil, nil, domain.Fail(xerr.CommerceNotSaleable)
	}
	var cat model.Category
	if err := tx.Live("category").Where("id = ? AND status = 1", product.CategoryID).Take(&cat).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, nil, domain.Fail(xerr.CommerceNotSaleable)
		}
		return nil, nil, err
	}
	if product.DeliveryType == model.DeliveryService {
		return nil, nil, domain.Fail(xerr.CommerceUnavailable)
	}
	return &product, &sku, nil
}

// CheckoutDirectPurchase 创建或幂等重放一笔商品在线直付/余额组合支付意图单。
func (s Service) CheckoutDirectPurchase(ctx context.Context, req *v1.CheckoutDirectPurchaseRequest) (*v1.DirectPurchaseCheckout, error) {
	return s.CheckoutDirectPurchaseWithCatalog(ctx, nil, req)
}

// CheckoutDirectPurchaseWithCatalog 创建或幂等重放商品在线直付意图单，并结合目录与交付方服务校验购买资格。
func (s Service) CheckoutDirectPurchaseWithCatalog(
	ctx context.Context,
	cat DirectPurchaseCatalog,
	req *v1.CheckoutDirectPurchaseRequest,
) (*v1.DirectPurchaseCheckout, error) {
	parsed, err := parseDirectCheckoutRequest(req)
	if err != nil {
		return nil, err
	}
	session, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	if cat == nil {
		cat = localDirectCatalog{}
	}

	if out, replayed, err := s.replayDirectPurchase(session, parsed.requestID, parsed.requestHash); err != nil || replayed {
		return out, err
	}

	enabled, err := s.Configuration.DirectPayEnabled(ctx)
	if err != nil {
		return nil, err
	}
	if !enabled {
		return nil, domain.Fail(xerr.CommerceDirectPayUnavailable)
	}
	if parsed.useBalance {
		policy, err := s.Configuration.PlatformPolicy(ctx, session)
		if err != nil {
			return nil, err
		}
		if !policy.GetComboPayEnabled() {
			return nil, domain.Fail(xerr.CommerceComboPayDisabled)
		}
	}

	addresses, err := s.Configuration.Addresses(ctx, session)
	if err != nil {
		return nil, err
	}
	route, err := s.Configuration.ResolveRoute(ctx, session, parsed.method, parsed.terminal)
	if err != nil {
		if isCommerceCode(err, xerr.CommerceUnavailable) {
			return nil, domain.Fail(xerr.CommerceDirectPayUnavailable)
		}
		return nil, err
	}
	notifyURL := configuration.ResolveMerchantNotifyURL(addresses.GetNotifyOrigin(), route.NotifyURL, route.Channel, route.MerchantID.String())
	if notifyURL == "" {
		clear(route.Fields)
		return nil, domain.Fail(xerr.CommerceDirectPayUnavailable)
	}
	adapter, err := s.adapter(route)
	clear(route.Fields)
	if err != nil {
		return nil, err
	}

	checked, err := cat.VerifyDirectPurchase(ctx, session, parsed.skuID, parsed.saleRevision, parsed.quantity)
	if err != nil {
		return nil, err
	}
	if err := checkDirectVPNConfirmation(checked, parsed.confirmation); err != nil {
		return nil, err
	}
	if checked != nil && checked.HasVPN {
		if err := cat.RequireDirectSales(ctx, checked.ProviderCode); err != nil {
			return nil, err
		}
	}

	now := domain.Now()
	baseExpiresAt := now.Add(checkoutTTL)
	expiresAt := baseExpiresAt
	var (
		replayed         bool
		directPurchaseID snowflake.ID
		rechargeID       snowflake.ID
		paymentID        snowflake.ID
		productName      string
		cashAmountFen    int64
	)

	err = session.Transaction(ctx, func(tx *domain.Session) error {
		txNow := domain.Now()
		txExpiresAt := baseExpiresAt
		// 严格锁序：product -> sku -> upgrade_quote -> source_order -> asset_account；直付下单期不锁卡密表。
		product, sku, err := cat.LockSaleableSKU(ctx, tx, parsed.skuID, checked)
		if err != nil {
			return err
		}
		if sku.SaleRevision != parsed.saleRevision {
			return domain.Fail(xerr.CommerceSaleChanged)
		}
		if (product.DeliveryType == model.DeliveryFile || product.DeliveryType == model.DeliveryService) && parsed.quantity != 1 {
			return domain.Invalid()
		}
		if sku.PointsPrice <= 0 {
			return domain.Fail(xerr.CommerceNotSaleable)
		}
		qty := int64(parsed.quantity)
		if sku.PointsPrice > math.MaxInt64/qty {
			return domain.Fail(xerr.CommerceArithmeticInvalid)
		}
		originalPoints := sku.PointsPrice * qty
		totalPoints := originalPoints
		var (
			creditPoints        int64
			creditSourceOrderID *snowflake.ID
			creditSourceSubID   *snowflake.ID
			creditDetailJSON    string
			quoteExpiresAt      *time.Time
			vpnChangeAction     string
		)
		if checked != nil && checked.HasVPN {
			vpnChangeAction = checked.VPNAction
		}
		isUpgrade := product.DeliveryType == model.DeliveryService && checked != nil && checked.HasVPN && checked.VPNAction == "upgrade"
		if isUpgrade {
			var quote model.UpgradeQuote
			if err := domain.Lock(tx.Live("upgrade_quote").Where("quote_token = ? AND buyer_id = ?", parsed.confirmation, session.Actor.UserID)).Take(&quote).Error; err != nil {
				if errors.Is(err, gorm.ErrRecordNotFound) {
					return domain.Fail(xerr.CommerceSaleChanged)
				}
				return err
			}
			if quote.SKUID != sku.ID || quote.SaleRevision != sku.SaleRevision || quote.VersionID != checked.VPNVersionID ||
				quote.SourceSubscriptionID != checked.VPNSourceSubscriptionID || quote.OriginalPoints != originalPoints {
				return domain.Fail(xerr.CommerceSaleChanged)
			}
			if quote.ConsumedOrderID != nil {
				return domain.Fail(xerr.CommerceVPNPlanConflict)
			}
			if !quote.ExpiresAt.After(txNow) {
				return domain.Fail(xerr.CommerceUpgradeQuoteExpired)
			}
			if quote.SourceOrderID > 0 {
				var srcOrder model.Order
				if err := domain.Lock(tx.Live("order").Where("id = ? AND buyer_id = ? AND status = 1", quote.SourceOrderID, session.Actor.UserID)).Take(&srcOrder).Error; err != nil {
					if errors.Is(err, gorm.ErrRecordNotFound) {
						return domain.Fail(xerr.CommerceSaleChanged)
					}
					return err
				}
				if srcOrder.UpgradeCreditLocked {
					return domain.Fail(xerr.CommerceVPNPlanConflict)
				}
				srcOID := quote.SourceOrderID
				creditSourceOrderID = &srcOID
			}
			if quote.PayablePoints == 0 {
				return domain.Fail(xerr.CommerceBalanceSufficient)
			}
			totalPoints = quote.PayablePoints
			creditPoints = quote.CreditPoints
			subID := quote.SourceSubscriptionID
			creditSourceSubID = &subID
			creditDetailJSON = quote.DetailJSON
			qExp := quote.ExpiresAt
			quoteExpiresAt = &qExp
			if qExp.Before(txExpiresAt) {
				txExpiresAt = qExp
			}
		}

		switch product.DeliveryType {
		case model.DeliveryCard:
			var availableCards int64
			if err := tx.Live("card").
				Where("sku_id = ? AND status = ?", sku.ID, model.CardAvailable).
				Count(&availableCards).Error; err != nil {
				return err
			}
			if availableCards < qty {
				return domain.Fail(xerr.CommerceStockInsufficient)
			}
		case model.DeliveryFile:
			var assetRow model.ProductAsset
			if err := tx.Table("product_asset").
				Where("sku_id = ?", sku.ID).
				Order("version DESC").
				Take(&assetRow).Error; err != nil {
				return domain.Fail(xerr.CommerceFileUnavailable)
			}
		case model.DeliveryService:
			// 已在 LockSaleableSKU 内通过目录服务校验 binding 与版本。
		default:
			return domain.Fail(xerr.CommerceNotSaleable)
		}

		account, err := asset.LockAccount(ctx, tx, snowflake.ID(session.Actor.UserID), snowflake.ID(session.Actor.DeptID), true)
		if err != nil {
			return err
		}
		if account.Status != model.AccountActive {
			return domain.Fail(xerr.CommerceAccountFrozen)
		}
		if isUpgrade && creditSourceSubID != nil {
			var activeCount int64
			if err := tx.Live("order").
				Where("buyer_id = ? AND status = 1 AND vpn_change_action = 'upgrade' AND credit_source_subscription_id = ?", session.Actor.UserID, *creditSourceSubID).
				Where("NOT EXISTS (SELECT 1 FROM blade_commerce_fulfillment_task t WHERE t.tenant_id = blade_commerce_order.tenant_id AND t.order_id = blade_commerce_order.id AND t.state = ?)", int32(pkgfulfillment.NotDelivered)).
				Count(&activeCount).Error; err != nil {
				return err
			}
			if activeCount > 0 {
				return domain.Fail(xerr.CommerceVPNPlanConflict)
			}
		}

		// 锁定买家账户后二次幂等核验，收敛并发重放。
		existing, found, err := loadDirectOrderByRequestID(tx, session.Actor.UserID, parsed.requestID)
		if err != nil {
			return err
		}
		if found {
			if existing.OrderScene != model.OrderSceneDirectPurchase || !bytes.Equal(existing.RequestHash, parsed.requestHash) {
				return domain.Fail(xerr.CommerceRequestConflict)
			}
			replayed = true
			rechargeID = existing.ID
			directPurchaseID = existing.DirectPurchaseID
			return nil
		}

		var usedBalancePoints int64
		if parsed.useBalance {
			if account.Available >= totalPoints {
				return domain.Fail(xerr.CommerceBalanceSufficient)
			}
			if account.Available != parsed.expectedBalancePoints {
				return domain.Fail(xerr.CommerceSaleChanged)
			}
			usedBalancePoints = account.Available
		} else {
			usedBalancePoints = 0
		}

		cashPoints := totalPoints - usedBalancePoints
		cashAmountFen = cashPoints
		if cashAmountFen != parsed.expectedCashAmountFen ||
			cashAmountFen < model.DirectPayMinCashAmountFen ||
			cashAmountFen > model.DirectPayMaxCashAmountFen {
			return domain.Fail(xerr.CommerceDirectPayAmountInvalid)
		}

		var unpaidCount int64
		if err := tx.DB.Table("blade_commerce_direct_purchase AS dp").
			Joins("JOIN blade_commerce_payment_order AS p ON p.tenant_id = dp.tenant_id AND p.recharge_id = dp.recharge_id").
			Where("dp.tenant_id = ? AND dp.is_deleted = 0 AND dp.buyer_id = ? AND dp.intent_state = ? AND p.state IN ? AND p.expires_at > ?",
				session.Tenant, session.Actor.UserID, model.DirectPurchaseStateUnpaid,
				[]string{"CREATED", "UNKNOWN", "PENDING"}, now).
			Count(&unpaidCount).Error; err != nil {
			return err
		}
		if unpaidCount >= model.DirectPayMaxUnpaidPerBuyer {
			return domain.Fail(xerr.CommerceConflict)
		}

		rechargeID = snowflake.NextID()
		directPurchaseID = snowflake.NextID()
		paymentID = snowflake.NextID()
		productName = product.Name
		packageName := truncateRunes(product.Name, directPayPackageRunes)

		rechargeRow := map[string]any{
			"id":                     rechargeID,
			"buyer_id":               session.Actor.UserID,
			"buyer_dept_id":          session.Actor.DeptID,
			"account_id":             account.ID,
			"request_id":             parsed.requestID,
			"request_hash":           parsed.requestHash,
			"package_id":             nil,
			"package_revision":       int64(0),
			"package_name":           packageName,
			"pricing_mode":           PricingModeDirect,
			"custom_policy_revision": int64(0),
			"bonus_points":           int64(0),
			"original_amount_fen":    cashAmountFen,
			"discount_amount_fen":    int64(0),
			"promo_bonus_points":     int64(0),
			"promo_usage_id":         nil,
			"promo_code_snapshot":    "",
			"amount_fen":             cashAmountFen,
			"currency":               channel.CNY,
			"points":                 cashPoints,
			"credit_state":           "UNPAID",
			"credit_entry_id":        nil,
			"credit_failure_code":    "",
			"next_credit_at":         nil,
			"order_scene":            model.OrderSceneDirectPurchase,
			"tenant_id":              session.Tenant,
			"create_user":            session.Actor.UserID,
			"create_dept":            session.Actor.DeptID,
			"create_time":            now,
			"update_user":            session.Actor.UserID,
			"update_time":            now,
			"status":                 int16(1),
			"is_deleted":             int16(0),
		}
		if err := tx.Table("recharge_order").Create(rechargeRow).Error; err != nil {
			return err
		}

		dp := model.DirectPurchase{
			ID:                         directPurchaseID,
			RechargeID:                 rechargeID,
			BuyerID:                    snowflake.ID(session.Actor.UserID),
			BuyerDeptID:                snowflake.ID(session.Actor.DeptID),
			ProductID:                  product.ID,
			SKUID:                      sku.ID,
			SaleRevision:               sku.SaleRevision,
			DeliveryType:               product.DeliveryType,
			ProductName:                product.Name,
			SKUName:                    sku.Name,
			Quantity:                   parsed.quantity,
			UnitPoints:                 sku.PointsPrice,
			TotalPoints:                totalPoints,
			UseBalance:                 parsed.useBalance,
			ExpectedBalancePoints:      usedBalancePoints,
			CashPoints:                 cashPoints,
			CashAmountFen:              cashAmountFen,
			CashMethod:                 parsed.method,
			VPNConfirmation:            parsed.confirmation,
			OriginalPoints:             originalPoints,
			CreditPoints:               creditPoints,
			CreditSourceOrderID:        creditSourceOrderID,
			CreditSourceSubscriptionID: creditSourceSubID,
			CreditDetailJSON:           creditDetailJSON,
			QuoteExpiresAt:             quoteExpiresAt,
			VPNChangeAction:            vpnChangeAction,
			IntentState:                model.DirectPurchaseStateUnpaid,
			TenantID:                   session.Tenant,
			CreateUser:                 snowflake.ID(session.Actor.UserID),
			CreateDept:                 snowflake.ID(session.Actor.DeptID),
			CreateTime:                 now,
			UpdateUser:                 snowflake.ID(session.Actor.UserID),
			UpdateTime:                 now,
			Status:                     1,
			IsDeleted:                  0,
		}
		if err := tx.Live("direct_purchase").Create(&dp).Error; err != nil {
			return err
		}

		expiresAt = txExpiresAt
		paymentRow := map[string]any{
			"id":                 paymentID,
			"recharge_id":        rechargeID,
			"merchant_id":        route.MerchantID,
			"channel":            route.Channel,
			"merchant_revision":  route.MerchantRevision,
			"credential_version": route.CredentialVersion,
			"method":             parsed.method,
			"terminal":           parsed.terminal,
			"merchant_order_no":  paymentID.String(),
			"state":              "CREATED",
			"expires_at":         txExpiresAt,
			"next_check_at":      now.Add(firstCheckDelay),
			"tenant_id":          session.Tenant,
			"create_time":        now,
			"update_time":        now,
		}
		return tx.Table("payment_order").Create(paymentRow).Error
	})
	if err != nil {
		if domain.Duplicate(err) {
			if out, ok, replayErr := s.replayDirectPurchase(session, parsed.requestID, parsed.requestHash); replayErr != nil || ok {
				return out, replayErr
			}
		}
		return nil, err
	}
	if replayed {
		return loadDirectPurchaseCheckout(session, directPurchaseID)
	}

	channelReq := channel.CheckoutRequest{
		OrderNo:   paymentID.String(),
		Method:    parsed.method,
		Terminal:  parsed.terminal,
		Subject:   directPurchaseSubject(productName),
		AmountFen: cashAmountFen,
		ExpiresAt: expiresAt,
		NotifyURL: notifyURL,
		ReturnURL: returnTo(addresses.GetReturnUrl(), rechargeID),
		ClientIP:  parsed.clientIP,
	}
	if err := submit(ctx, session, adapter, paymentID, channelReq); err != nil {
		return nil, err
	}
	return loadDirectPurchaseCheckout(session, directPurchaseID)
}

type parsedDirectCheckout struct {
	skuID                 snowflake.ID
	quantity              int32
	saleRevision          int64
	useBalance            bool
	expectedBalancePoints int64
	expectedCashAmountFen int64
	method                string
	terminal              string
	requestID             string
	requestHash           []byte
	confirmation          string
	clientIP              string
}

func parseDirectCheckoutRequest(req *v1.CheckoutDirectPurchaseRequest) (parsedDirectCheckout, error) {
	if req == nil {
		return parsedDirectCheckout{}, domain.Invalid()
	}
	if !requestIDPattern.MatchString(req.GetRequestId()) {
		return parsedDirectCheckout{}, domain.Invalid()
	}
	skuID, err := domain.ID(req.GetSkuId())
	if err != nil {
		return parsedDirectCheckout{}, domain.Invalid()
	}
	saleRevision, err := domain.ParsePositive(req.GetSaleRevision())
	if err != nil {
		return parsedDirectCheckout{}, domain.Invalid()
	}
	if req.GetQuantity() < 1 || req.GetQuantity() > directPayMaxQuantity {
		return parsedDirectCheckout{}, domain.Invalid()
	}
	if req.GetConfirmation() != "" && !directConfirmationPattern.MatchString(req.GetConfirmation()) {
		return parsedDirectCheckout{}, domain.Invalid()
	}
	method := req.GetMethod()
	if method != channel.Alipay && method != channel.WeChat {
		return parsedDirectCheckout{}, domain.Invalid()
	}
	terminal := req.GetTerminal()
	if terminal != channel.Desktop && terminal != channel.Mobile {
		return parsedDirectCheckout{}, domain.Invalid()
	}

	var expectedBalancePoints int64
	rawBalance := req.GetExpectedBalancePoints()
	if !req.GetUseBalance() {
		if rawBalance != "" && rawBalance != "0" {
			return parsedDirectCheckout{}, domain.Invalid()
		}
		expectedBalancePoints = 0
	} else {
		if rawBalance == "0" {
			expectedBalancePoints = 0
		} else {
			v, parseErr := domain.ParsePositive(rawBalance)
			if parseErr != nil {
				return parsedDirectCheckout{}, domain.Invalid()
			}
			expectedBalancePoints = v
		}
	}

	expectedCashAmountFen, err := parseStrictInt64(req.GetExpectedCashAmountFen())
	if err != nil {
		return parsedDirectCheckout{}, domain.Invalid()
	}
	if expectedCashAmountFen < model.DirectPayMinCashAmountFen || expectedCashAmountFen > model.DirectPayMaxCashAmountFen {
		return parsedDirectCheckout{}, domain.Fail(xerr.CommerceDirectPayAmountInvalid)
	}

	return parsedDirectCheckout{
		skuID:                 skuID,
		quantity:              req.GetQuantity(),
		saleRevision:          saleRevision,
		useBalance:            req.GetUseBalance(),
		expectedBalancePoints: expectedBalancePoints,
		expectedCashAmountFen: expectedCashAmountFen,
		method:                method,
		terminal:              terminal,
		requestID:             req.GetRequestId(),
		requestHash: directPurchaseRequestHash(
			skuID,
			req.GetQuantity(),
			saleRevision,
			req.GetUseBalance(),
			expectedBalancePoints,
			expectedCashAmountFen,
			method,
			terminal,
			req.GetConfirmation(),
		),
		confirmation: req.GetConfirmation(),
		clientIP:     strings.TrimSpace(req.GetClientIp()),
	}, nil
}

func parseStrictInt64(raw string) (int64, error) {
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || strconv.FormatInt(v, 10) != raw {
		return 0, domain.Invalid()
	}
	return v, nil
}

func directPurchaseRequestHash(
	skuID snowflake.ID,
	quantity int32,
	saleRevision int64,
	useBalance bool,
	expectedBalancePoints int64,
	expectedCashAmountFen int64,
	method string,
	terminal string,
	confirmation string,
) []byte {
	payload, _ := json.Marshal([]any{
		"DIRECT_PURCHASE_V1",
		skuID.String(),
		quantity,
		saleRevision,
		useBalance,
		expectedBalancePoints,
		expectedCashAmountFen,
		method,
		terminal,
		confirmation,
	})
	sum := sha256.Sum256(payload)
	return sum[:]
}

func checkDirectVPNConfirmation(checked *DirectPurchaseVerification, raw string) error {
	if checked == nil || !checked.HasVPN {
		if raw != "" {
			return domain.Invalid()
		}
		return nil
	}
	switch checked.VPNReason {
	case "":
		if checked.VPNAction == "upgrade" {
			if !directConfirmationPattern.MatchString(raw) {
				return domain.Fail(xerr.CommerceSaleChanged)
			}
			return nil
		}
		if (raw != "" || checked.VPNRequiresDigest) && raw != checked.VPNExpectedDigest {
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

type directOrderRequestRow struct {
	ID               snowflake.ID `gorm:"column:id"`
	OrderScene       string       `gorm:"column:order_scene"`
	RequestHash      []byte       `gorm:"column:request_hash"`
	DirectPurchaseID snowflake.ID `gorm:"column:direct_purchase_id"`
}

func loadDirectOrderByRequestID(session *domain.Session, buyerID int64, requestID string) (directOrderRequestRow, bool, error) {
	var row directOrderRequestRow
	err := session.Live("recharge_order").
		Select("id, order_scene, request_hash").
		Where("buyer_id = ? AND request_id = ?", buyerID, requestID).
		Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return directOrderRequestRow{}, false, nil
	}
	if err != nil {
		return directOrderRequestRow{}, false, err
	}
	if row.OrderScene == model.OrderSceneDirectPurchase {
		var dpRow struct {
			ID snowflake.ID `gorm:"column:id"`
		}
		if err := session.Live("direct_purchase").
			Select("id").
			Where("recharge_id = ? AND buyer_id = ?", row.ID, buyerID).
			Take(&dpRow).Error; err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return directOrderRequestRow{}, false, err
		} else if err == nil {
			row.DirectPurchaseID = dpRow.ID
		}
	}
	return row, true, nil
}

func (s Service) replayDirectPurchase(session *domain.Session, requestID string, requestHash []byte) (*v1.DirectPurchaseCheckout, bool, error) {
	existing, found, err := loadDirectOrderByRequestID(session, session.Actor.UserID, requestID)
	if err != nil || !found {
		return nil, false, err
	}
	if existing.OrderScene != model.OrderSceneDirectPurchase || !bytes.Equal(existing.RequestHash, requestHash) || existing.DirectPurchaseID <= 0 {
		return nil, false, domain.Fail(xerr.CommerceRequestConflict)
	}
	out, err := loadDirectPurchaseCheckout(session, existing.DirectPurchaseID)
	if err != nil {
		return nil, false, err
	}
	return out, true, nil
}

type directPurchasePaymentRow struct {
	PaymentID     snowflake.ID `gorm:"column:payment_id"`
	PaymentState  string       `gorm:"column:payment_state"`
	ExpiresAt     time.Time    `gorm:"column:expires_at"`
	CheckoutKind  *string      `gorm:"column:checkout_kind"`
	CheckoutValue *string      `gorm:"column:checkout_value"`
}

func loadDirectPurchaseCheckout(session *domain.Session, directPurchaseID snowflake.ID) (*v1.DirectPurchaseCheckout, error) {
	var dp model.DirectPurchase
	if err := session.Live("direct_purchase").
		Where("id = ? AND buyer_id = ?", directPurchaseID, session.Actor.UserID).
		Take(&dp).Error; err != nil {
		return nil, err
	}
	var pay directPurchasePaymentRow
	if err := session.Table("payment_order").
		Select("id AS payment_id, state AS payment_state, expires_at, checkout_kind, checkout_value").
		Where("recharge_id = ?", dp.RechargeID).
		Take(&pay).Error; err != nil {
		return nil, err
	}

	now := domain.Now()
	intent := directPurchaseVO(dp, pay.ExpiresAt)
	out := &v1.DirectPurchaseCheckout{Intent: intent}
	if pay.PaymentState == "PENDING" && pay.ExpiresAt.After(now) && pay.CheckoutKind != nil && pay.CheckoutValue != nil {
		out.Instruction = &v1.PaymentInstruction{
			Kind:  *pay.CheckoutKind,
			Value: *pay.CheckoutValue,
		}
	}
	return out, nil
}

func directPurchaseVO(dp model.DirectPurchase, expiresAt time.Time) *v1.DirectPurchase {
	originalPoints := dp.OriginalPoints
	if originalPoints == 0 && dp.TotalPoints > 0 {
		originalPoints = dp.TotalPoints
	}
	out := &v1.DirectPurchase{
		Id:                    dp.ID.String(),
		RechargeId:            dp.RechargeID.String(),
		ProductId:             dp.ProductID.String(),
		SkuId:                 dp.SKUID.String(),
		ProductName:           dp.ProductName,
		SkuName:               dp.SKUName,
		DeliveryType:          dp.DeliveryType,
		Quantity:              dp.Quantity,
		TotalPoints:           strconv.FormatInt(dp.TotalPoints, 10),
		UseBalance:            dp.UseBalance,
		ExpectedBalancePoints: strconv.FormatInt(dp.ExpectedBalancePoints, 10),
		CashPoints:            strconv.FormatInt(dp.CashPoints, 10),
		CashAmountFen:         strconv.FormatInt(dp.CashAmountFen, 10),
		CashMethod:            dp.CashMethod,
		IntentState:           dp.IntentState,
		FallbackReason:        dp.FallbackReason,
		ExpiresAt:             expiresAt.UTC().Format(time.RFC3339Nano),
		CreatedAt:             dp.CreateTime.UTC().Format(time.RFC3339Nano),
		UpdatedAt:             dp.UpdateTime.UTC().Format(time.RFC3339Nano),
		OriginalPoints:        strconv.FormatInt(originalPoints, 10),
		CreditPoints:          strconv.FormatInt(dp.CreditPoints, 10),
		VpnChangeAction:       dp.VPNChangeAction,
	}
	if dp.QuoteExpiresAt != nil {
		out.QuoteExpiresAt = dp.QuoteExpiresAt.UTC().Format(time.RFC3339Nano)
	}
	if dp.OrderID != nil {
		out.OrderId = dp.OrderID.String()
	}
	switch dp.IntentState {
	case model.DirectPurchaseStateCompleted:
		out.UserRefundable = false
		out.UserRefundDisabledReason = "DIRECT_ORDER_COMPLETED"
	case model.DirectPurchaseStateFallbackCredited:
		out.UserRefundable = false
		out.UserRefundDisabledReason = "NOT_PAID"
	default:
		out.UserRefundable = false
		out.UserRefundDisabledReason = "NOT_PAID"
	}
	return out
}

func truncateRunes(s string, maxRunes int) string {
	s = strings.TrimSpace(s)
	if maxRunes <= 0 {
		return ""
	}
	runes := []rune(s)
	if len(runes) > maxRunes {
		s = strings.TrimSpace(string(runes[:maxRunes]))
	}
	if s == "" {
		return "商品直付"
	}
	return s
}

func directPurchaseSubject(productName string) string {
	raw := strings.TrimSpace(productName)
	if raw == "" {
		return "商品直付"
	}
	full := "商品购买：" + raw
	if len(full) <= directPaySubjectBytes {
		return full
	}
	end := 0
	for i, r := range full {
		rl := utf8.RuneLen(r)
		if rl <= 0 {
			rl = 1
		}
		if i+rl > directPaySubjectBytes {
			break
		}
		end = i + rl
	}
	out := strings.TrimSpace(full[:end])
	if out == "" || len(out) > directPaySubjectBytes {
		return "商品直付"
	}
	return out
}

func isCommerceCode(err error, code int) bool {
	var codeErr *xerr.CodeError
	return errors.As(err, &codeErr) && codeErr.Code == code
}
