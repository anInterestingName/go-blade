// Package recharge 管理充值成交快照、收银台和支付订单查询。
package recharge

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/asset"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/go-blade/services/commerce/internal/payment/configuration"
	"github.com/go-blade/services/commerce/internal/payment/promo"
	"google.golang.org/grpc"
	"gorm.io/gorm"
)

const checkoutTTL = 15 * time.Minute
const firstCheckDelay = 30 * time.Second
const maxActiveUnpaidPerBuyer = 10

var requestIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{16,128}$`)

// RefundNotifier 定义退款审核与人工核实状态变更后的跨服务定向通知与消红点回调契约。
type RefundNotifier interface {
	// NotifyRefundPending 在买家提交充值退款申请进入待审核后通知租户运营。
	NotifyRefundPending(ctx context.Context, refundID snowflake.ID, order *v1.AdminRechargeOrder, refund *v1.RechargeRefund)
	// NotifyRefundResolved 在运营审批闭环或买家撤销后归档运营待办，并在审批结果时通知买家本人。
	NotifyRefundResolved(ctx context.Context, refundID, rechargeID, buyerID snowflake.ID, amountFen, points int64, handleResult string, handledBy int64, handledByName, reviewNote string)
	// NotifyManualConfirmRequired 在易支付 V1 退款结果未确认进入 MANUAL_CONFIRM 后向租户运营投递待人工核实通知。
	NotifyManualConfirmRequired(ctx context.Context, refundID snowflake.ID, order *v1.AdminRechargeOrder, refund *v1.RechargeRefund)
	// NotifyManualRefundResolved 在运营人工核实结案后消除全员待核实红点，并向买家投递最终退款结果通知。
	NotifyManualRefundResolved(ctx context.Context, refundID, rechargeID, buyerID snowflake.ID, amountFen, points int64, outcome string, handledBy int64, handledByName string)
}

// BuyerLabelClient 定义 System 的业务引用买家名称读取契约。
type BuyerLabelClient interface {
	ResolveReferencedUserLabels(context.Context, *systemv1.ResolveReferencedUserLabelsRequest, ...grpc.CallOption) (*systemv1.ResolveReferencedUserLabelsResponse, error)
}

// Service 使用已授权的商城会话和原商户处理充值。
type Service struct {
	// Configuration 提供经营租户、数据库和支付路由。
	Configuration configuration.Service
	// NewAdapter 为模拟渠道测试提供替换入口，运行时默认使用实际适配器。
	NewAdapter func(channel.Merchant) (channel.Adapter, error)
	// RefundNotifier 为可选的跨服务定向通知回调（由 Wave 3 接入 System/Desk）。
	RefundNotifier RefundNotifier
	// DirectFulfiller 为直付实收后的同库原子成交与兜底转余额编排器。
	DirectFulfiller DirectFulfiller
	// DirectPurchaseNotifier 为直付兜底转余额后的买家定向通知器。
	DirectPurchaseNotifier DirectPurchaseNotifier
	// DirectFulfillPool 为可选的有界直付异步成交工作池；未注入时使用进程内有界默认池。
	DirectFulfillPool *DirectFulfillDispatcher
	// EventPublisher 为可选的支付与直购状态变更实时事件发布器；未注入或 MQ 关闭时安全跳过。
	EventPublisher *PaymentEventPublisher
	// BuyerClient 提供已授权收款记录关联的买家显示名称与账号摘要。
	BuyerClient BuyerLabelClient
}

// ValidateURLs 检查部署端配置的回调源站和可选回跳地址。
func ValidateURLs(notifyOrigin, returnURL string) error {
	return configuration.ValidateAddresses(notifyOrigin, returnURL)
}

func parseHTTPS(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Opaque != "" || strings.Contains(raw, "#") {
		return nil, errors.New("invalid HTTPS URL")
	}
	if _, err := url.ParseQuery(u.RawQuery); err != nil {
		return nil, err
	}
	return u, nil
}

func (s Service) open(ctx context.Context) (*domain.Session, error) {
	return domain.Open(ctx, s.Configuration.DB, s.Configuration.Tenant)
}

func (s Service) requirePromoEnabled(ctx context.Context) error {
	if s.Configuration.Settings == nil {
		return domain.Fail(xerr.SettingsUnavailable)
	}
	res, err := s.Configuration.Settings.GetBool(ctx, v1.PromoRechargeEnabled, settings.ReadAuthoritative)
	if err != nil {
		switch {
		case errors.Is(err, settings.ErrPermissionDenied):
			return domain.Fail(xerr.Forbidden)
		case errors.Is(err, settings.ErrUnauthenticated):
			return domain.Fail(xerr.Unauthorized)
		default:
			return domain.Fail(xerr.SettingsUnavailable)
		}
	}
	if !res.Value {
		return domain.Fail(xerr.CommercePromoUnavailable)
	}
	return nil
}

// Checkout 先保存成交快照，再以稳定商户单号提交原渠道。
func (s Service) Checkout(ctx context.Context, req *v1.CheckoutRechargeRequest) (*v1.RechargeCheckout, error) {
	session, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	method, terminal, requestID := req.GetMethod(), req.GetTerminal(), req.GetRequestId()
	if !requestIDPattern.MatchString(requestID) ||
		(method != channel.Alipay && method != channel.WeChat) || (terminal != channel.Desktop && terminal != channel.Mobile) {
		return nil, domain.Invalid()
	}

	pricingMode := req.GetPricingMode()
	if pricingMode == "" {
		pricingMode = PricingModePackage
	}
	rawPromoCode := strings.TrimSpace(req.GetPromoCode())
	hasPromo := rawPromoCode != ""
	var (
		packageID         snowflake.ID
		packageRevision   int64
		customAmountFen   int64
		policyRevision    int64
		expectedPoints    int64
		expectedAmountFen int64
		normalizedPromo   string
		promoNormErr      error
		hash              []byte
	)

	if hasPromo {
		var amtErr, ptsErr error
		expectedAmountFen, amtErr = domain.ParsePositive(req.GetExpectedAmountFen())
		expectedPoints, ptsErr = domain.ParsePositive(req.GetExpectedPoints())
		if amtErr != nil || ptsErr != nil {
			return nil, domain.Invalid()
		}
		normalizedPromo, promoNormErr = promo.NormalizeCode(rawPromoCode)
	} else if req.GetExpectedAmountFen() != "" {
		return nil, domain.Invalid()
	}

	switch pricingMode {
	case PricingModePackage:
		if req.GetAmountFen() != "" || req.GetPolicyRevision() != "" || (!hasPromo && req.GetExpectedPoints() != "") {
			return nil, domain.Invalid()
		}
		var idErr, revErr error
		packageID, idErr = domain.ID(req.GetPackageId())
		packageRevision, revErr = domain.ParsePositive(req.GetPackageRevision())
		if idErr != nil || revErr != nil {
			return nil, domain.Invalid()
		}
		if hasPromo {
			hashKeyPromo := normalizedPromo
			if promoNormErr != nil {
				hashKeyPromo = rawPromoCode
			}
			hash, _ = hex.DecodeString(domain.Digest(
				packageID.String(), strconv.FormatInt(packageRevision, 10), method, terminal,
				hashKeyPromo, strconv.FormatInt(expectedAmountFen, 10), strconv.FormatInt(expectedPoints, 10),
			))
		} else {
			hash, _ = hex.DecodeString(domain.Digest(packageID.String(), strconv.FormatInt(packageRevision, 10), method, terminal))
		}
	case PricingModeCustom:
		if req.GetPackageId() != "" || req.GetPackageRevision() != "" {
			return nil, domain.Invalid()
		}
		var amtErr, revErr, ptsErr error
		customAmountFen, amtErr = domain.ParsePositive(req.GetAmountFen())
		policyRevision, revErr = domain.ParsePositive(req.GetPolicyRevision())
		if !hasPromo {
			expectedPoints, ptsErr = domain.ParsePositive(req.GetExpectedPoints())
		}
		if amtErr != nil || revErr != nil || ptsErr != nil {
			return nil, domain.Invalid()
		}
		if hasPromo {
			hashKeyPromo := normalizedPromo
			if promoNormErr != nil {
				hashKeyPromo = rawPromoCode
			}
			hash, _ = hex.DecodeString(domain.Digest(
				PricingModeCustom, strconv.FormatInt(customAmountFen, 10),
				strconv.FormatInt(policyRevision, 10), strconv.FormatInt(expectedPoints, 10), method, terminal,
				hashKeyPromo, strconv.FormatInt(expectedAmountFen, 10),
			))
		} else {
			hash, _ = hex.DecodeString(domain.Digest(PricingModeCustom, strconv.FormatInt(customAmountFen, 10),
				strconv.FormatInt(policyRevision, 10), strconv.FormatInt(expectedPoints, 10), method, terminal))
		}
	default:
		return nil, domain.Invalid()
	}

	if row, err := replay(session, requestID, hash); row != nil || err != nil {
		if err != nil {
			return nil, err
		}
		return row.checkout(domain.Now()), nil
	}

	enabled, err := s.Configuration.CheckoutEnabled(ctx)
	if err != nil {
		return nil, err
	}
	if !enabled {
		return nil, domain.Fail(xerr.CommerceRechargeUnavailable)
	}
	if hasPromo {
		if err := s.requirePromoEnabled(ctx); err != nil {
			return nil, err
		}
		if promoNormErr != nil {
			return nil, domain.Fail(xerr.CommercePromoInvalid)
		}
	}

	addresses, err := s.Configuration.Addresses(ctx, session)
	if err != nil {
		return nil, err
	}
	preRoute, err := s.Configuration.ResolveRoute(ctx, session, method, terminal)
	if err != nil {
		var code *xerr.CodeError
		if errors.As(err, &code) && code.Code == xerr.CommerceUnavailable {
			return nil, domain.Fail(xerr.CommerceRechargeUnavailable)
		}
		return nil, err
	}
	notifyURL := configuration.ResolveMerchantNotifyURL(addresses.NotifyOrigin, preRoute.NotifyURL, preRoute.Channel, preRoute.MerchantID.String())
	if notifyURL == "" {
		clear(preRoute.Fields)
		return nil, domain.Fail(xerr.CommerceRechargeUnavailable)
	}
	// 在开启事务与加锁前完成 AES-GCM 解密、RSA/凭据解析与适配器构造，防止适配器报错造成孤儿单或优惠码占坑泄漏。
	adapter, err := s.adapter(preRoute)
	clear(preRoute.Fields)
	if err != nil {
		return nil, domain.Fail(xerr.CommerceUnavailable)
	}

	var (
		rechargeID snowflake.ID
		paymentID  snowflake.ID
		request    channel.CheckoutRequest
		created    bool
	)
	err = session.Transaction(ctx, func(tx *domain.Session) error {
		created = false
		owner, dept := snowflake.ID(tx.Actor.UserID), snowflake.ID(tx.Actor.DeptID)
		// 严格固定锁序 1：blade_commerce_asset_account。
		account, err := asset.LockAccount(ctx, tx, owner, dept, true)
		if err != nil {
			return err
		}
		// 在账户锁内重读，覆盖并发请求在首次查询时尚未提交的窗口。
		if row, err := replay(tx, requestID, hash); row != nil || err != nil {
			if row != nil {
				rechargeID = row.ID
			}
			return err
		}
		if account.Status != model.AccountActive {
			return domain.Fail(xerr.CommerceAccountFrozen)
		}
		var activeUnpaid int64
		if err := tx.DB.Table("blade_commerce_recharge_order AS r").
			Joins("JOIN blade_commerce_payment_order AS p ON p.tenant_id = r.tenant_id AND p.recharge_id = r.id").
			Where("r.tenant_id = ? AND r.is_deleted = 0 AND r.buyer_id = ? AND p.state IN ('CREATED','UNKNOWN','PENDING') AND p.expires_at > ?",
				tx.Tenant, owner, domain.Now()).
			Count(&activeUnpaid).Error; err != nil {
			return err
		}
		if activeUnpaid >= maxActiveUnpaidPerBuyer {
			return domain.Fail(xerr.CommerceConflict)
		}

		// 严格固定锁序 2：blade_commerce_recharge_package / blade_commerce_custom_recharge_policy (FOR SHARE)。
		var (
			originalAmount  int64
			basePoints      int64
			tierBonusPoints int64
			packageName     string
			orderPackageID  any
			orderPackageRev int64
			orderPolicyRev  int64
		)
		if pricingMode == PricingModePackage {
			pkg, err := s.Configuration.LockPackage(ctx, tx, packageID, packageRevision)
			if err != nil {
				var code *xerr.CodeError
				if errors.As(err, &code) && code.Code == xerr.CommerceConflict {
					return domain.Fail(xerr.CommerceSaleChanged)
				}
				return err
			}
			originalAmount, err = domain.ParsePositive(pkg.AmountFen)
			if err != nil {
				return err
			}
			basePoints, err = domain.ParsePositive(pkg.Points)
			if err != nil {
				return err
			}
			packageName = pkg.Name
			orderPackageID = packageID
			orderPackageRev = packageRevision
		} else {
			policy, err := s.Configuration.LockCustomPolicy(ctx, tx, policyRevision)
			if err != nil {
				var code *xerr.CodeError
				if errors.As(err, &code) && code.Code == xerr.CommerceConflict {
					return domain.Fail(xerr.CommerceSaleChanged)
				}
				return err
			}
			var enabledPackages []*v1.RechargePackage
			if policy.ApplyTierBonus {
				enabledPackages, err = s.Configuration.LockEnabledPackages(ctx, tx)
				if err != nil {
					return err
				}
			}
			quote, err := CalculateCustomQuote(customAmountFen, policy, enabledPackages)
			if err != nil {
				return err
			}
			if !hasPromo && quote.TotalPoints != expectedPoints {
				return domain.Fail(xerr.CommerceSaleChanged)
			}
			originalAmount = customAmountFen
			basePoints = quote.BasePoints
			tierBonusPoints = quote.BonusPoints
			packageName = customPackageDisplayName
			orderPackageID = nil
			orderPackageRev = 0
			orderPolicyRev = policyRevision
		}

		// 保持配置路由 FOR SHARE 串行契约并跳过 AES-GCM 解密，同时核对事务前预读快照未发生商户或凭据漂移。
		routeMeta, err := s.Configuration.LockActiveRouteMeta(ctx, tx, method, terminal)
		if err != nil {
			var code *xerr.CodeError
			if errors.As(err, &code) && code.Code == xerr.CommerceUnavailable {
				return domain.Fail(xerr.CommerceRechargeUnavailable)
			}
			return err
		}
		if routeMeta.MerchantID != preRoute.MerchantID ||
			routeMeta.Channel != preRoute.Channel ||
			routeMeta.MerchantRevision != preRoute.MerchantRevision ||
			routeMeta.CredentialVersion != preRoute.CredentialVersion ||
			routeMeta.NotifyURL != preRoute.NotifyURL {
			return domain.Fail(xerr.CommerceConflict)
		}

		now := domain.Now()
		rechargeID, paymentID = snowflake.NextID(), snowflake.NextID()

		payableAmount := originalAmount
		discountAmount := int64(0)
		finalPoints := basePoints + tierBonusPoints
		orderBonusPoints := tierBonusPoints
		promoBonusPoints := int64(0)
		var promoUsageID any = nil
		promoCodeSnapshot := ""

		if hasPromo {
			// 先只读加载优惠快照并统计买家用量、核算价格与防漂移校验，延后到事务末期再通过 lock_version 条件更新预留配额。
			promoSnap, snapErr := promo.LoadForCheckout(tx, normalizedPromo)
			if snapErr != nil {
				return snapErr
			}
			campUsed, codeUsed, hasActiveReserve, countErr := promo.CountBuyerUsage(tx, promoSnap.Campaign.ID, promoSnap.Code.ID, owner)
			if countErr != nil {
				return countErr
			}
			pricingRes, evalErr := promo.EvaluatePricing(promo.PricingInput{
				Campaign:             promoSnap.Campaign,
				Code:                 promoSnap.Code,
				BatchState:           promoSnap.BatchState,
				Now:                  now,
				PricingMode:          pricingMode,
				Channel:              routeMeta.Channel,
				OriginalAmountFen:    originalAmount,
				BasePoints:           basePoints,
				TierBonusPoints:      tierBonusPoints,
				UserCampaignUsed:     campUsed,
				UserCodeUsed:         codeUsed,
				HasActiveReservation: hasActiveReserve,
			})
			if evalErr != nil {
				return evalErr
			}
			// 报价防漂移校验：实付或总积分与买家确认值不一致时绝不静默按原价建单，立即返回 48206。
			if pricingRes.PayableAmountFen != expectedAmountFen || pricingRes.FinalPoints != expectedPoints {
				return domain.Fail(xerr.CommerceSaleChanged)
			}

			usageID, reserveErr := promo.ReserveUsage(tx, promoSnap, owner, rechargeID, pricingRes, now)
			if reserveErr != nil {
				return reserveErr
			}
			payableAmount = pricingRes.PayableAmountFen
			discountAmount = pricingRes.DiscountAmountFen
			finalPoints = pricingRes.FinalPoints
			orderBonusPoints = pricingRes.TierBonusPoints
			promoBonusPoints = pricingRes.PromoBonusPoints
			promoUsageID = usageID
			promoCodeSnapshot = promoSnap.Code.DisplayCode
		}

		request = channel.CheckoutRequest{
			OrderNo: paymentID.String(), Method: method, Terminal: terminal,
			Subject: "积分充值", AmountFen: payableAmount, ExpiresAt: now.Add(checkoutTTL),
			NotifyURL: notifyURL,
			ReturnURL: returnTo(addresses.ReturnUrl, rechargeID),
			ClientIP:  req.GetClientIp(),
		}
		order := map[string]any{
			"id": rechargeID, "buyer_id": owner, "buyer_dept_id": dept, "account_id": account.ID,
			"request_id": requestID, "request_hash": hash, "pricing_mode": pricingMode,
			"package_id": orderPackageID, "package_revision": orderPackageRev,
			"custom_policy_revision": orderPolicyRev, "package_name": packageName,
			"amount_fen": payableAmount, "original_amount_fen": originalAmount, "discount_amount_fen": discountAmount,
			"currency": channel.CNY, "points": finalPoints, "bonus_points": orderBonusPoints, "promo_bonus_points": promoBonusPoints,
			"promo_usage_id": promoUsageID, "promo_code_snapshot": promoCodeSnapshot,
			"credit_state": "UNPAID", "tenant_id": tx.Tenant,
			"create_user": owner, "create_dept": dept, "create_time": now, "update_user": owner, "update_time": now,
		}
		if err := tx.DB.Table("blade_commerce_recharge_order").Create(order).Error; err != nil {
			return err
		}
		if err := tx.DB.Table("blade_commerce_payment_order").Create(map[string]any{
			"id": paymentID, "recharge_id": rechargeID, "merchant_id": routeMeta.MerchantID, "channel": routeMeta.Channel,
			"merchant_revision": routeMeta.MerchantRevision, "credential_version": routeMeta.CredentialVersion,
			"method": method, "terminal": terminal, "merchant_order_no": request.OrderNo, "state": "CREATED",
			"tenant_id": tx.Tenant, "expires_at": request.ExpiresAt, "next_check_at": now.Add(firstCheckDelay),
			"create_time": now, "update_time": now,
		}).Error; err != nil {
			return err
		}
		created = true
		return nil
	})
	if err != nil {
		return nil, err
	}
	if created {
		if adapter != nil {
			if err := submit(ctx, session, adapter, paymentID, request); err != nil {
				return nil, err
			}
		}
	}
	return s.GetMine(ctx, rechargeID.String())
}

func submit(ctx context.Context, session *domain.Session, adapter channel.Adapter, paymentID snowflake.ID, request channel.CheckoutRequest) error {
	result, err := adapter.Checkout(ctx, request)
	now := domain.Now()
	values := map[string]any{"state": "UNKNOWN", "next_check_at": now, "update_time": now}
	if err == nil && result.State == channel.PaymentPending && (result.Kind == "QR" || result.Kind == "REDIRECT") &&
		len(result.Value) > 0 && len(result.Value) <= 4096 {
		values["state"], values["next_check_at"] = "PENDING", now.Add(firstCheckDelay)
		values["checkout_kind"], values["checkout_value"] = result.Kind, result.Value
	}
	// 断开买家请求后仍给状态落库一个有限窗口。已确认收款时保持收款事实。
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	writeCtx = database.WithSensitiveSQL(writeCtx)
	return session.Table("payment_order").WithContext(writeCtx).
		Where("id = ? AND state = 'CREATED'", paymentID).Updates(values).Error
}

func returnTo(target string, id snowflake.ID) string {
	if target == "" {
		return ""
	}
	u, err := parseHTTPS(target)
	if err != nil {
		return ""
	}
	values := u.Query()
	values.Set("recharge_id", id.String())
	u.RawQuery = values.Encode()
	return u.String()
}

func replay(s *domain.Session, requestID string, hash []byte) (*orderRow, error) {
	var row orderRow
	err := orderQuery(s).Where("r.buyer_id = ? AND r.request_id = ?", s.Actor.UserID, requestID).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(row.RequestHash, hash) {
		return nil, domain.Fail(xerr.CommerceRequestConflict)
	}
	return &row, nil
}
