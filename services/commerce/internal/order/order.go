// Package order 隐藏兑换原子事务、持久幂等、历史快照和本人取货。
package order

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/database"
	pkgfulfillment "github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/asset"
	"github.com/go-blade/services/commerce/internal/catalog"
	"github.com/go-blade/services/commerce/internal/config"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/fulfillment"
	"github.com/go-blade/services/commerce/internal/inventory"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/servicefulfillment"
	"github.com/go-blade/services/commerce/internal/settlement"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"gorm.io/gorm"
)

// BalancePayChecker 查询当前租户统一支付平台是否允许使用站内余额购买商品。
type BalancePayChecker interface {
	BalancePayAllowed(context.Context) (bool, error)
}

// Service 编排一个同库兑换事务，无Redis或MQ结算依赖。
type Service struct {
	// DB 是商城数据库。
	DB *gorm.DB
	// Tenant 是唯一经营租户。
	Tenant string
	// Inventory 提供同事务库存锁定和密文认证。
	Inventory inventory.Service
	// Catalog 核对业务服务权益和销售状态。
	Catalog catalog.Service
	// Directory 提供已授权订单关联的兑换人名称。
	Directory BuyerDirectory
	// BalancePay 校验统一支付平台是否允许使用站内余额购买；未注入时向后兼容默认允许。
	BalancePay BalancePayChecker
}

// Redeem 先回放永久成功请求，再按商品、SKU、账户、卡密锁序原子兑换。
func (o Service) Redeem(ctx context.Context, r *v1.RedeemRequest) (*v1.OrderDetail, error) {
	if r == nil {
		return nil, domain.Invalid()
	}
	if r.SettlementMethod != model.AssetPoints {
		return nil, domain.Fail(xerr.CommerceMethodUnsupported)
	}
	skuID, err := domain.ID(r.SkuId)
	if err != nil {
		return nil, err
	}
	rev, err := domain.ParsePositive(r.SaleRevision)
	if err != nil {
		return nil, err
	}
	if r.Quantity < 1 || r.Quantity > 100 || (r.Confirmation != "" && !purchaseConfirmationPattern.MatchString(r.Confirmation)) {
		return nil, domain.Invalid()
	}
	s, err := domain.Open(ctx, o.DB, o.Tenant)
	if err != nil {
		return nil, err
	}
	if err := domain.RequestID(r.RequestId); err != nil {
		return nil, err
	}
	digest := domain.Digest(r.SkuId, r.Quantity, r.SaleRevision, r.SettlementMethod)
	if r.Confirmation != "" {
		digest = domain.Digest(r.SkuId, r.Quantity, r.SaleRevision, r.SettlementMethod, r.Confirmation)
	}
	if replay, err := s.Replay(ctx, "REDEEM", r.RequestId, digest); replay != nil || err != nil {
		if err != nil {
			return nil, err
		}
		return o.Get(ctx, replay.ResultID.String(), true)
	}
	balancePayAllowed := true
	if o.BalancePay != nil {
		allowed, err := o.BalancePay.BalancePayAllowed(ctx)
		if err != nil {
			return nil, err
		}
		balancePayAllowed = allowed
	}
	checked, err := o.Catalog.VerifyPurchase(ctx, s, skuID, rev, r.Quantity)
	if !balancePayAllowed && (err != nil || checked == nil || checked.VPN == nil || checked.VPN.GetTerms().GetAction() != "upgrade") {
		if err != nil {
			replay, replayErr := s.Replay(ctx, "REDEEM", r.RequestId, digest)
			if replayErr != nil {
				return nil, replayErr
			}
			if replay != nil {
				return o.Get(ctx, replay.ResultID.String(), true)
			}
		}
		return nil, domain.Fail(xerr.CommerceBalancePayDisabled)
	}
	if err == nil {
		err = checkVPNConfirmation(s, checked, r.Confirmation)
	}
	if err == nil && checked != nil && checked.VPN != nil {
		// 预检期间销售开关可能改变，在积分写事务外再次读取。
		readCtx, cancel := context.WithTimeout(rpc.WithRetryDisabled(ctx), 500*time.Millisecond)
		err = o.Catalog.Providers.RequireSales(readCtx, checked.Binding.ProviderCode)
		cancel()
	}
	if err != nil {
		replay, replayErr := s.Replay(ctx, "REDEEM", r.RequestId, digest)
		if replayErr != nil {
			return nil, replayErr
		}
		if replay != nil {
			return o.Get(ctx, replay.ResultID.String(), true)
		}
		return nil, err
	}
	// 买家仅能写本单；目录关联存在性允许检查本租户可售目录。
	writeCtx := database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})
	id, err := s.Command(writeCtx, "REDEEM", r.RequestId, digest, "ORDER", func(tx *domain.Session, id snowflake.ID) error {
		p, sku, err := catalog.Parent(ctx, tx, skuID, false)
		if err != nil {
			return err
		}
		if err := catalog.Saleable(ctx, tx, p, sku); err != nil {
			return err
		}
		if sku.SaleRevision != rev {
			return domain.Fail(xerr.CommerceSaleChanged)
		}
		if p.DeliveryType == model.DeliveryFile && r.Quantity != 1 {
			return domain.Invalid()
		}
		if p.DeliveryType == model.DeliveryService {
			if err := catalog.CheckPurchase(writeCtx, tx, sku, checked); err != nil {
				return err
			}
		}
		if sku.PointsPrice > math.MaxInt64/int64(r.Quantity) {
			return domain.Fail(xerr.CommerceArithmeticInvalid)
		}
		originalTotal := sku.PointsPrice * int64(r.Quantity)
		totalPayable := originalTotal
		var (
			creditPoints        int64
			creditSourceOrderID *snowflake.ID
			creditSourceSubID   *snowflake.ID
			creditDetailJSON    string
			vpnChangeAction     string
			lockedQuote         *model.UpgradeQuote
			lockedSourceOrder   *model.Order
		)
		if p.DeliveryType == model.DeliveryService && checked != nil && checked.VPN != nil {
			terms := checked.VPN.GetTerms()
			vpnChangeAction = terms.GetAction()
			if vpnChangeAction == "upgrade" {
				up := terms.GetUpgrade()
				if up == nil {
					return domain.Fail(xerr.CommerceSaleChanged)
				}
				subID, parseErr := domain.ID(up.GetSourceSubscriptionId())
				if parseErr != nil {
					return domain.Fail(xerr.CommerceSaleChanged)
				}
				// 严格锁序：product -> sku -> upgrade_quote -> source_order -> asset_account
				var quote model.UpgradeQuote
				if err := domain.Lock(tx.Live("upgrade_quote").Where("quote_token = ? AND buyer_id = ?", r.Confirmation, s.Actor.UserID)).Take(&quote).Error; err != nil {
					if errors.Is(err, gorm.ErrRecordNotFound) {
						return domain.Fail(xerr.CommerceSaleChanged)
					}
					return err
				}
				if quote.SKUID != sku.ID || quote.SaleRevision != sku.SaleRevision || quote.VersionID != checked.Binding.VersionID ||
					quote.SourceSubscriptionID != subID || quote.OriginalPoints != originalTotal {
					return domain.Fail(xerr.CommerceSaleChanged)
				}
				if quote.ConsumedOrderID != nil {
					return domain.Fail(xerr.CommerceVPNPlanConflict)
				}
				now := domain.Now()
				if !quote.ExpiresAt.After(now) {
					return domain.Fail(xerr.CommerceUpgradeQuoteExpired)
				}
				if quote.SourceOrderID > 0 {
					var srcOrder model.Order
					if err := domain.Lock(tx.Live("order").Where("id = ? AND buyer_id = ? AND status = 1", quote.SourceOrderID, s.Actor.UserID)).Take(&srcOrder).Error; err != nil {
						if errors.Is(err, gorm.ErrRecordNotFound) {
							return domain.Fail(xerr.CommerceSaleChanged)
						}
						return err
					}
					if srcOrder.UpgradeCreditLocked {
						return domain.Fail(xerr.CommerceVPNPlanConflict)
					}
					refunded, refErr := isOrderRefunded(tx, srcOrder.ID)
					if refErr != nil {
						return refErr
					}
					if refunded {
						return domain.Fail(xerr.CommerceSaleChanged)
					}
					lockedSourceOrder = &srcOrder
					srcOID := quote.SourceOrderID
					creditSourceOrderID = &srcOID
				}
				lockedQuote = &quote
				totalPayable = quote.PayablePoints
				if !balancePayAllowed && totalPayable > 0 {
					return domain.Fail(xerr.CommerceBalancePayDisabled)
				}
				creditPoints = quote.CreditPoints
				creditSourceSubID = &subID
				creditDetailJSON = quote.DetailJSON
			}
		}

		var account *model.AssetAccount
		if lockedQuote != nil {
			// 升档场景创建或锁定买家账户行，保证同买家同订阅并发双升档在 PG 严格串行化。
			account, err = asset.LockAccount(writeCtx, tx, snowflake.ID(s.Actor.UserID), snowflake.ID(s.Actor.DeptID), totalPayable == 0)
			if err != nil {
				return err
			}
			if account.Status != model.AccountActive {
				return domain.Fail(xerr.CommerceAccountFrozen)
			}
			if totalPayable > 0 && account.Available < totalPayable {
				return domain.Fail(xerr.CommercePointsInsufficient)
			}
			conflict, err := hasActiveUpgradeOrder(tx, snowflake.ID(s.Actor.UserID), *creditSourceSubID)
			if err != nil {
				return err
			}
			if conflict {
				return domain.Fail(xerr.CommerceVPNPlanConflict)
			}
		} else {
			account, err = asset.LockAccount(writeCtx, tx, snowflake.ID(s.Actor.UserID), snowflake.ID(s.Actor.DeptID), false)
			if err != nil {
				return err
			}
			if account.Status != model.AccountActive {
				return domain.Fail(xerr.CommerceAccountFrozen)
			}
			if account.Available < totalPayable {
				return domain.Fail(xerr.CommercePointsInsufficient)
			}
		}
		var cards []model.Card
		var binding model.ProductAsset
		if p.DeliveryType == model.DeliveryCard {
			cards, err = o.Inventory.Select(ctx, tx, p, sku, r.Quantity)
			if err != nil {
				return err
			}
		} else if p.DeliveryType == model.DeliveryFile {
			if err := tx.Table("product_asset").Where("sku_id = ?", sku.ID).Order("version DESC").Take(&binding).Error; err != nil {
				return domain.Fail(xerr.CommerceFileUnavailable)
			}
		}
		ord := model.Order{
			ID:                         id,
			OrderNo:                    "P" + id.String(),
			BuyerID:                    snowflake.ID(s.Actor.UserID),
			BuyerDeptID:                snowflake.ID(s.Actor.DeptID),
			SettlementMethod:           model.AssetPoints,
			Unit:                       model.UnitPoint,
			TotalPoints:                totalPayable,
			BalancePoints:              totalPayable,
			OriginalPoints:             originalTotal,
			CreditPoints:               creditPoints,
			CreditSourceOrderID:        creditSourceOrderID,
			CreditSourceSubscriptionID: creditSourceSubID,
			CreditDetailJSON:           creditDetailJSON,
			VPNChangeAction:            vpnChangeAction,
			CompletedTime:              domain.Now(),
		}
		if err := tx.Insert(writeCtx, &ord); err != nil {
			return err
		}
		if lockedQuote != nil {
			res := tx.Live("upgrade_quote").
				Where("id = ? AND consumed_order_id IS NULL", lockedQuote.ID).
				Updates(tx.Updates(map[string]any{"consumed_order_id": id}))
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected != 1 {
				return domain.Fail(xerr.CommerceVPNPlanConflict)
			}
		}
		if lockedSourceOrder != nil {
			res := tx.Live("order").
				Where("id = ? AND upgrade_credit_locked = false", lockedSourceOrder.ID).
				Updates(tx.Updates(map[string]any{"upgrade_credit_locked": true}))
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected != 1 {
				return domain.Fail(xerr.CommerceVPNPlanConflict)
			}
		}
		resolved, err := catalog.ResolveSKUDeliveryWithSession(writeCtx, tx, *p, *sku)
		if err != nil {
			return err
		}
		item := model.OrderItem{OrderID: id, ProductID: p.ID, SKUID: sku.ID, ProductName: p.Name, SKUName: sku.Name, SKUCode: sku.Code, SaleRevision: sku.SaleRevision, DeliveryType: p.DeliveryType, PointsPrice: sku.PointsPrice, Quantity: r.Quantity, TotalPoints: originalTotal, UsageGuide: resolved.UsageGuide, ExchangeNotice: resolved.ExchangeNotice, Refundable: resolved.Refundable, CoverAttachID: catalog.ResolveEffectiveCoverID(p.CoverAttachID, sku.CoverAttachID)}
		if p.DeliveryType == model.DeliveryCard {
			item.UsageButtonText = resolved.UsageButtonText
			item.RedeemURL = resolved.RedeemURL
			item.CardFormatJSON = resolved.CardFormatJSON
		} else if p.DeliveryType == model.DeliveryFile {
			item.ProductAssetID = &binding.ID
			item.AssetDisplayName = &binding.DisplayName
		}
		if err := tx.Insert(writeCtx, &item); err != nil {
			return err
		}
		var entry *model.AssetEntry
		if totalPayable > 0 {
			entry, err = asset.Change(writeCtx, tx, account, snowflake.NextID(), -totalPayable, "REDEMPTION", id, "积分兑换", nil)
			if err != nil {
				return err
			}
		}
		if _, err := settlement.Record(writeCtx, tx, ord, entry); err != nil {
			return err
		}
		if p.DeliveryType == model.DeliveryService {
			return servicefulfillment.Enqueue(writeCtx, tx, ord, checked.Binding, item, checked.VPN.GetTerms())
		}
		return fulfillment.Complete(writeCtx, tx, ord, item, cards)
	})
	if err != nil {
		return nil, err
	}
	return o.Get(ctx, id.String(), true)
}

func orderVO(r model.Order) *v1.Order {
	balancePoints := r.BalancePoints
	if (r.SettlementMethod == model.AssetPoints || r.SettlementMethod == model.SettlementBalance) &&
		balancePoints == 0 && r.CashPoints == 0 && r.DirectPurchaseID == nil && r.TotalPoints > 0 {
		balancePoints = r.TotalPoints
	}
	originalPoints := r.OriginalPoints
	if originalPoints == 0 && r.CreditPoints == 0 && r.VPNChangeAction != "upgrade" {
		originalPoints = r.TotalPoints
	}
	out := &v1.Order{
		Id:                  r.ID.String(),
		OrderNo:             r.OrderNo,
		BuyerId:             r.BuyerID.String(),
		TotalPoints:         strconv.FormatInt(r.TotalPoints, 10),
		SettlementMethod:    r.SettlementMethod,
		Unit:                r.Unit,
		Status:              int32(r.Status),
		CompletedTime:       r.CompletedTime.UTC().Format(time.RFC3339Nano),
		SettlementStatus:    "SETTLED",
		FulfillmentStatus:   "DELIVERED",
		BalancePoints:       strconv.FormatInt(balancePoints, 10),
		CashPoints:          strconv.FormatInt(r.CashPoints, 10),
		CashAmountFen:       strconv.FormatInt(r.CashAmountFen, 10),
		CashMethod:          r.CashMethod,
		OriginalPoints:      strconv.FormatInt(originalPoints, 10),
		CreditPoints:        strconv.FormatInt(r.CreditPoints, 10),
		VpnChangeAction:     r.VPNChangeAction,
		UpgradeCreditLocked: r.UpgradeCreditLocked,
	}
	if r.DirectPurchaseID != nil && *r.DirectPurchaseID > 0 {
		out.DirectPurchaseId = r.DirectPurchaseID.String()
	}
	if r.CreditSourceOrderID != nil && *r.CreditSourceOrderID > 0 {
		out.CreditSourceOrderId = r.CreditSourceOrderID.String()
	}
	if r.CreditDetailJSON != "" {
		out.UpgradeCredit = parseUpgradeCreditDetail(r.CreditDetailJSON)
	}
	return out
}

func parseUpgradeCreditDetail(raw string) *v1.UpgradeCreditBreakdown {
	var parsed UpgradeCreditResult
	if err := json.Unmarshal([]byte(raw), &parsed); err == nil && parsed.LimitingFactor != "" {
		return parsed.ToProto()
	}
	var pb v1.UpgradeCreditBreakdown
	if err := protojson.Unmarshal([]byte(raw), &pb); err == nil {
		return &pb
	}
	return nil
}

func hasActiveUpgradeOrder(tx *domain.Session, buyerID, sourceSubID snowflake.ID) (bool, error) {
	var count int64
	err := tx.Live("order").
		Where("buyer_id = ? AND status = 1 AND vpn_change_action = 'upgrade' AND credit_source_subscription_id = ?", buyerID, sourceSubID).
		Where("NOT EXISTS (SELECT 1 FROM blade_commerce_fulfillment_task t WHERE t.tenant_id = blade_commerce_order.tenant_id AND t.order_id = blade_commerce_order.id AND t.state = ?)", int32(pkgfulfillment.NotDelivered)).
		Count(&count).Error
	return count > 0, err
}

func attachOrderRechargeIDs(s *domain.Session, rows []model.Order, views []*v1.Order) error {
	dpIDs := make([]snowflake.ID, 0)
	seen := make(map[snowflake.ID]bool)
	for _, row := range rows {
		if row.DirectPurchaseID != nil && *row.DirectPurchaseID > 0 && !seen[*row.DirectPurchaseID] {
			seen[*row.DirectPurchaseID] = true
			dpIDs = append(dpIDs, *row.DirectPurchaseID)
		}
	}
	if len(dpIDs) == 0 {
		return nil
	}
	var dpRows []struct {
		ID         snowflake.ID `gorm:"column:id"`
		RechargeID snowflake.ID `gorm:"column:recharge_id"`
	}
	if err := s.Live("direct_purchase").
		Select("id, recharge_id").
		Where("id IN ?", dpIDs).
		Find(&dpRows).Error; err != nil {
		return err
	}
	byDP := make(map[snowflake.ID]string, len(dpRows))
	for _, dp := range dpRows {
		if dp.RechargeID > 0 {
			byDP[dp.ID] = dp.RechargeID.String()
		}
	}
	for i, row := range rows {
		if i >= len(views) || views[i] == nil || row.DirectPurchaseID == nil {
			continue
		}
		views[i].RechargeId = byDP[*row.DirectPurchaseID]
	}
	return nil
}

func applyOrderItemSummary(dst *v1.Order, item model.OrderItem) {
	if dst == nil {
		return
	}
	if item.ProductID > 0 {
		dst.ProductId = item.ProductID.String()
	}
	if item.SKUID > 0 {
		dst.SkuId = item.SKUID.String()
	}
	dst.ProductName = item.ProductName
	dst.SkuName = item.SKUName
	dst.Quantity = item.Quantity
	dst.DeliveryType = item.DeliveryType
	dst.Refundable = item.Refundable
	if item.CoverAttachID != nil && *item.CoverAttachID > 0 {
		dst.CoverUrl = catalog.CoverURL(*item.CoverAttachID)
	}
}

// VisibleOrders 只允许本人或同一授权买家范围读取完成订单。
func VisibleOrders(ctx context.Context, s *domain.Session, buyer bool) *gorm.DB {
	q := s.Live("order").Where("status = 1")
	if buyer {
		return q.Where("buyer_id = ?", s.Actor.UserID)
	}
	return domain.Scope(ctx, q, "buyer_dept_id", "buyer_id")
}

// Get 仅按不可变成交快照组装详情，不回读现商品名称或价格。
func (o Service) Get(ctx context.Context, rawID string, buyer bool) (*v1.OrderDetail, error) {
	id, err := domain.ID(rawID)
	if err != nil {
		return nil, err
	}
	s, err := domain.Open(ctx, o.DB, o.Tenant)
	if err != nil {
		return nil, err
	}
	var ord model.Order
	if err := VisibleOrders(ctx, s, buyer).Where("id = ?", id).Take(&ord).Error; err != nil {
		return nil, err
	}
	var item model.OrderItem
	if err := s.Table("order_item").
		Select("id,order_id,product_id,sku_id,product_name,sku_name,sku_code,sale_revision,delivery_type,points_price,quantity,total_points,product_asset_id,asset_display_name,usage_button_text,redeem_url,usage_guide,exchange_notice,refundable,card_format_json,cover_attach_id").
		Where("order_id = ?", id).Take(&item).Error; err != nil {
		return nil, err
	}
	var settled model.Settlement
	if err := s.Table("settlement").Where("order_id = ?", id).Take(&settled).Error; err != nil {
		return nil, err
	}
	v := &v1.OrderItem{Id: item.ID.String(), ProductName: item.ProductName, SkuName: item.SKUName, SkuCode: item.SKUCode, PointsPrice: strconv.FormatInt(item.PointsPrice, 10), Quantity: item.Quantity, DeliveryType: item.DeliveryType, UsageButtonText: item.UsageButtonText, RedeemUrl: item.RedeemURL, UsageGuide: item.UsageGuide, ExchangeNotice: item.ExchangeNotice, Refundable: item.Refundable}
	if item.DeliveryType == model.DeliveryCard || item.CardFormatJSON != "" {
		spec, err := catalog.ParseCardFormatJSON(item.CardFormatJSON)
		if err != nil {
			spec = catalog.CardFormatSpec{Mode: model.CardFormatPlain}
		}
		v.CardFormat = spec.ToProto()
	}
	if item.ProductAssetID != nil {
		v.ProductAssetId = item.ProductAssetID.String()
	}
	if item.AssetDisplayName != nil {
		v.AssetDisplayName = *item.AssetDisplayName
	}
	if item.CoverAttachID != nil && *item.CoverAttachID > 0 {
		v.CoverUrl = catalog.CoverURL(*item.CoverAttachID)
	}
	assetEntryID := ""
	if settled.AssetEntryID != nil && *settled.AssetEntryID > 0 {
		assetEntryID = settled.AssetEntryID.String()
	}
	out := &v1.OrderDetail{Order: orderVO(ord), Item: v, SettlementId: settled.ID.String(), AssetEntryId: assetEntryID}
	if err := attachOrderRechargeIDs(s, []model.Order{ord}, []*v1.Order{out.Order}); err != nil {
		return nil, err
	}
	applyOrderItemSummary(out.Order, item)
	if item.DeliveryType == model.DeliveryCard {
		var cardDeliveries []struct {
			BuyerUsedTime *time.Time `gorm:"column:buyer_used_time"`
			FirstViewedAt *time.Time `gorm:"column:first_viewed_at"`
		}
		if err := s.Table("delivery").
			Select("buyer_used_time, first_viewed_at").
			Where("order_item_id = ? AND delivery_type = ?", item.ID, model.DeliveryCard).
			Find(&cardDeliveries).Error; err != nil {
			return nil, err
		}
		var usedCount int32
		var firstViewed *time.Time
		for _, row := range cardDeliveries {
			if row.BuyerUsedTime != nil {
				usedCount++
			}
			if row.FirstViewedAt != nil && (firstViewed == nil || row.FirstViewedAt.Before(*firstViewed)) {
				t := row.FirstViewedAt.UTC()
				firstViewed = &t
			}
		}
		out.Order.CardUsedCount = usedCount
		if firstViewed != nil {
			out.FirstViewedAt = firstViewed.UTC().Format(time.RFC3339Nano)
		}
	} else if item.DeliveryType == model.DeliveryFile {
		var ent model.Entitlement
		if err := s.Live("entitlement").
			Select("first_downloaded_at, download_count").
			Where("order_item_id = ?", item.ID).
			Take(&ent).Error; err == nil {
			out.DownloadCount = ent.DownloadCount
			if ent.FirstDownloadedAt != nil {
				out.FirstDownloadedAt = ent.FirstDownloadedAt.UTC().Format(time.RFC3339Nano)
			}
		}
	}
	if item.DeliveryType == model.DeliveryService {
		var task model.FulfillmentTask
		if err := s.Table("fulfillment_task").Where("order_id = ? AND buyer_id = ?", id, ord.BuyerID).Take(&task).Error; err != nil {
			return nil, err
		}
		var version fv1.EntitlementVersion
		if err := json.Unmarshal([]byte(task.DisplayJSON), &version); err != nil {
			return nil, err
		}
		out.Order.FulfillmentStatus = servicefulfillment.TaskStatus(task.State)
		if buyer {
			out.Order.RenewalStatus, out.Order.Reservation, out.Order.RenewedExpiresAt = servicefulfillment.RenewalProgress(task)
		}
		if task.State == int32(pkgfulfillment.NotDelivered) {
			refunded, err := refundedOrders(s, []snowflake.ID{id})
			if err != nil {
				return nil, err
			}
			out.Order.SettlementStatus = refundStatus(refunded[id])
		}
		if !buyer {
			out.Order.FailureCode = task.FailureCode
		}
		out.Fulfillment = &v1.ServiceFulfillment{Id: task.ID.String(), Status: out.Order.FulfillmentStatus, EntitlementVersion: &version, FailureCode: task.FailureCode}
		if buyer && task.ProviderCode == config.VPNProviderCode {
			o.attachBuyerVPNFulfillmentActions(ctx, ord.BuyerID.String(), []model.FulfillmentTask{task}, []model.Order{ord}, []*v1.Order{out.Order})
		}
	}
	if !buyer && settled.AssetEntryID != nil && *settled.AssetEntryID > 0 {
		var entry model.AssetEntry
		if err := s.Table("asset_entry").Select("account_id").Where("id = ?", *settled.AssetEntryID).Take(&entry).Error; err == nil && entry.AccountID != 0 {
			out.AccountId = entry.AccountID.String()
		}
	}
	if !buyer {
		o.Directory.attach(ctx, []*v1.Order{out.Order}, nil)
	}
	return out, nil
}

// Times 校验UTC半开区间，可选字段为空时不加对应条件。
func Times(from, to string) (time.Time, time.Time, error) {
	var f, t time.Time
	var err error
	if from != "" {
		f, err = time.Parse(time.RFC3339Nano, from)
		_, offset := f.Zone()
		if err != nil || offset != 0 {
			return f, t, domain.Invalid()
		}
		f = f.UTC()
	}
	if to != "" {
		t, err = time.Parse(time.RFC3339Nano, to)
		_, offset := t.Zone()
		if err != nil || offset != 0 {
			return f, t, domain.Invalid()
		}
		t = t.UTC()
	}
	if !f.IsZero() && !t.IsZero() && !t.After(f) {
		return f, t, domain.Invalid()
	}
	return f, t, nil
}

// List 返回稳定完成时间与ID降序分页，本人入口拒绝指定其他买家。
func (o Service) List(ctx context.Context, r *v1.OrderListRequest, buyer bool) (*v1.OrderList, error) {
	if r == nil || (buyer && (r.BuyerId != "" || r.BuyerKeyword != "")) || len(r.OrderNo) > 32 || utf8.RuneCountInString(r.BuyerKeyword) > 254 {
		return nil, domain.Invalid()
	}
	if r.FulfillmentStatus != "" && r.FulfillmentStatus != "IN_PROGRESS" && !servicefulfillment.IsValidTaskStatus(r.FulfillmentStatus) {
		return nil, domain.Invalid()
	}
	switch r.SettlementMethod {
	case "", model.SettlementBalance, model.SettlementDirectPay, model.SettlementMixed:
	default:
		return nil, domain.Invalid()
	}
	page, size, err := domain.Page(r.Current, r.Size)
	if err != nil {
		return nil, err
	}
	from, to, err := Times(r.FromTime, r.ToTime)
	if err != nil {
		return nil, err
	}
	s, err := domain.Open(ctx, o.DB, o.Tenant)
	if err != nil {
		return nil, err
	}
	q := VisibleOrders(ctx, s, buyer)
	if r.BuyerId != "" {
		id, e := domain.ID(r.BuyerId)
		if e != nil {
			return nil, e
		}
		q = q.Where("buyer_id = ?", id)
	}
	if r.OrderNo != "" {
		q = q.Where("order_no = ?", r.OrderNo)
	}
	if !from.IsZero() {
		q = q.Where("completed_time >= ?", from)
	}
	if !to.IsZero() {
		q = q.Where("completed_time < ?", to)
	}
	switch r.SettlementMethod {
	case model.SettlementBalance:
		q = q.Where("settlement_method IN ?", []string{model.AssetPoints, model.SettlementBalance})
	case model.SettlementDirectPay, model.SettlementMixed:
		q = q.Where("settlement_method = ?", r.SettlementMethod)
	}
	var prefetched []*systemv1.ReferencedUserLabel
	if kw := strings.TrimSpace(r.BuyerKeyword); kw != "" {
		exactID, idErr := domain.ID(kw)
		var buyerIDs []int64
		seenIDs := make(map[int64]struct{})
		if idErr == nil {
			seenIDs[exactID.Int64()] = struct{}{}
			buyerIDs = append(buyerIDs, exactID.Int64())
		}
		if idErr != nil || o.Directory.Client != nil {
			found, findErr := o.findBuyers(ctx, q, kw, 500)
			if findErr != nil {
				if idErr == nil && status.Code(findErr) == codes.Unavailable {
					orderLogger.Warn(ctx, "订单纯数字买家关键词匹配降级为精确ID",
						logger.Event("commerce.order.buyer_search.degraded"),
						logger.String(logger.FieldGRPCCode, status.Code(findErr).String()),
					)
				} else {
					return nil, findErr
				}
			} else {
				prefetched = found
				for _, user := range prefetched {
					if id, err := domain.ID(user.GetId()); err == nil {
						if _, ok := seenIDs[id.Int64()]; !ok {
							seenIDs[id.Int64()] = struct{}{}
							buyerIDs = append(buyerIDs, id.Int64())
						}
					}
				}
			}
		}
		q = q.Where("buyer_id IN ?", buyerIDs)
	}
	ftJoin := "LEFT JOIN (SELECT order_id, state FROM blade_commerce_fulfillment_task WHERE tenant_id = ?) AS ft ON ft.order_id = blade_commerce_order.id"
	type statusCountRow struct {
		Total           int64 `gorm:"column:total"`
		DispatchPending int64 `gorm:"column:dispatch_pending"`
		Processing      int64 `gorm:"column:processing"`
		Uncertain       int64 `gorm:"column:uncertain"`
		NotDelivered    int64 `gorm:"column:not_delivered"`
	}
	var counts statusCountRow
	countExpr := "COUNT(*) AS total, " +
		"COALESCE(SUM(CASE WHEN ft.order_id IS NOT NULL AND ft.state = 0 THEN 1 ELSE 0 END), 0) AS dispatch_pending, " +
		"COALESCE(SUM(CASE WHEN ft.order_id IS NOT NULL AND ft.state = ? THEN 1 ELSE 0 END), 0) AS processing, " +
		"COALESCE(SUM(CASE WHEN ft.order_id IS NOT NULL AND ft.state NOT IN ? THEN 1 ELSE 0 END), 0) AS uncertain, " +
		"COALESCE(SUM(CASE WHEN ft.order_id IS NOT NULL AND ft.state = ? THEN 1 ELSE 0 END), 0) AS not_delivered"
	if err := q.Session(&gorm.Session{}).
		Joins(ftJoin, s.Tenant).
		Select(
			countExpr,
			int32(pkgfulfillment.Processing),
			servicefulfillment.KnownTaskStates(),
			int32(pkgfulfillment.NotDelivered),
		).Scan(&counts).Error; err != nil {
		return nil, err
	}
	deliveredCount := counts.Total - counts.DispatchPending - counts.Processing - counts.Uncertain - counts.NotDelivered
	if deliveredCount < 0 {
		deliveredCount = 0
	}
	statusCounts := &v1.OrderStatusCounts{
		All:             counts.Total,
		Delivered:       deliveredCount,
		Processing:      counts.Processing,
		DispatchPending: counts.DispatchPending,
		Uncertain:       counts.Uncertain,
		NotDelivered:    counts.NotDelivered,
	}
	out := &v1.OrderList{Current: page, Size: size, Records: []*v1.Order{}, StatusCounts: statusCounts}
	if r.FulfillmentStatus != "" {
		q = q.Joins(ftJoin, s.Tenant)
		switch r.FulfillmentStatus {
		case "DELIVERED":
			deliveredState, _ := servicefulfillment.ParseTaskStatus("DELIVERED")
			q = q.Where("(ft.order_id IS NULL OR ft.state = ?)", deliveredState)
		case "UNCERTAIN":
			q = q.Where("ft.order_id IS NOT NULL AND ft.state NOT IN ?", servicefulfillment.KnownTaskStates())
		case "IN_PROGRESS":
			q = q.Where("ft.order_id IS NOT NULL AND ft.state NOT IN ?", []int32{int32(pkgfulfillment.Delivered), int32(pkgfulfillment.NotDelivered)})
		default:
			targetState, _ := servicefulfillment.ParseTaskStatus(r.FulfillmentStatus)
			q = q.Where("ft.order_id IS NOT NULL AND ft.state = ?", targetState)
		}
		if err := q.Count(&out.Total).Error; err != nil {
			return nil, err
		}
	} else {
		out.Total = counts.Total
	}
	if out.Total == 0 {
		return out, nil
	}
	var rows []model.Order
	if err := q.Order("completed_time DESC,id DESC").Offset(int(page-1) * int(size)).Limit(int(size)).Find(&rows).Error; err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return out, nil
	}
	ids := make([]snowflake.ID, 0, len(rows))
	for _, r := range rows {
		ids = append(ids, r.ID)
	}
	var tasks []model.FulfillmentTask
	taskQuery := s.Table("fulfillment_task").Where("order_id IN ?", ids)
	if buyer {
		taskQuery = taskQuery.Where("buyer_id = ?", s.Actor.UserID)
	}
	if err := taskQuery.Select("id", "order_id", "state", "failure_code", "provider_code", "display_json").Find(&tasks).Error; err != nil {
		return nil, err
	}
	taskByOrder := make(map[snowflake.ID]model.FulfillmentTask, len(tasks))
	var failed []snowflake.ID
	for _, task := range tasks {
		taskByOrder[task.OrderID] = task
		if task.State == int32(pkgfulfillment.NotDelivered) {
			failed = append(failed, task.OrderID)
		}
	}
	refunded, err := refundedOrders(s, failed)
	if err != nil {
		return nil, err
	}
	var items []model.OrderItem
	if err := s.Table("order_item").Select("id", "order_id", "product_id", "sku_id", "product_name", "sku_name", "quantity", "delivery_type", "refundable", "cover_attach_id").Where("order_id IN ?", ids).Find(&items).Error; err != nil {
		return nil, err
	}
	itemByOrder := make(map[snowflake.ID]model.OrderItem, len(items))
	cardItemIDs := make([]snowflake.ID, 0, len(items))
	for _, item := range items {
		itemByOrder[item.OrderID] = item
		if item.DeliveryType == model.DeliveryCard {
			cardItemIDs = append(cardItemIDs, item.ID)
		}
	}
	usedByItem := make(map[snowflake.ID]int32, len(cardItemIDs))
	if len(cardItemIDs) > 0 {
		var usedRows []struct {
			OrderItemID snowflake.ID `gorm:"column:order_item_id"`
			UsedCount   int64        `gorm:"column:used_count"`
		}
		if err := s.Table("delivery").
			Select("order_item_id, COUNT(*) AS used_count").
			Where("order_item_id IN ? AND delivery_type = ? AND buyer_used_time IS NOT NULL", cardItemIDs, model.DeliveryCard).
			Group("order_item_id").
			Scan(&usedRows).Error; err != nil {
			return nil, err
		}
		for _, row := range usedRows {
			usedByItem[row.OrderItemID] = int32(row.UsedCount)
		}
	}
	for _, r := range rows {
		order := orderVO(r)
		if task, ok := taskByOrder[r.ID]; ok {
			order.FulfillmentStatus = servicefulfillment.TaskStatus(task.State)
			if buyer {
				order.RenewalStatus, order.Reservation, order.RenewedExpiresAt = servicefulfillment.RenewalProgress(task)
			}
			if task.State == int32(pkgfulfillment.NotDelivered) {
				order.SettlementStatus = refundStatus(refunded[r.ID])
			}
			if !buyer {
				order.FailureCode = task.FailureCode
			}
		}
		if item, ok := itemByOrder[r.ID]; ok {
			applyOrderItemSummary(order, item)
			if item.DeliveryType == model.DeliveryCard {
				order.CardUsedCount = usedByItem[item.ID]
			}
		}
		out.Records = append(out.Records, order)
	}
	if err := attachOrderRechargeIDs(s, rows, out.Records); err != nil {
		return nil, err
	}
	if buyer {
		vpnTasks := make([]model.FulfillmentTask, 0, len(rows))
		vpnOrders := make([]model.Order, 0, len(rows))
		vpnViews := make([]*v1.Order, 0, len(rows))
		for i, row := range rows {
			if task, ok := taskByOrder[row.ID]; ok && task.ProviderCode == config.VPNProviderCode {
				vpnTasks = append(vpnTasks, task)
				vpnOrders = append(vpnOrders, row)
				vpnViews = append(vpnViews, out.Records[i])
			}
		}
		if len(vpnTasks) > 0 {
			o.attachBuyerVPNFulfillmentActions(ctx, strconv.FormatInt(s.Actor.UserID, 10), vpnTasks, vpnOrders, vpnViews)
		}
	} else {
		o.Directory.attach(ctx, out.Records, prefetched)
	}
	return out, nil
}

func (o Service) attachBuyerVPNFulfillmentActions(
	ctx context.Context,
	buyerID string,
	tasks []model.FulfillmentTask,
	orders []model.Order,
	views []*v1.Order,
) {
	actionByTask := make(map[string]*fv1.BuyerFulfillmentAction)
	fids := make([]string, 0, len(tasks))
	seen := make(map[string]struct{}, len(tasks))
	for _, task := range tasks {
		if task.ProviderCode != config.VPNProviderCode || task.ID <= 0 || task.State == int32(pkgfulfillment.NotDelivered) {
			continue
		}
		fid := task.ID.String()
		if _, exists := seen[fid]; !exists {
			seen[fid] = struct{}{}
			fids = append(fids, fid)
		}
	}
	if len(fids) > 0 {
		queryCtx, cancel := context.WithTimeout(rpc.WithRetryDisabled(ctx), 2*time.Second)
		resp, err := o.Catalog.Providers.GetBuyerVPNFulfillmentActions(queryCtx, buyerID, fids)
		cancel()
		if err != nil {
			orderLogger.Warn(ctx, "批量查询买家 VPN 履约可取消状态失败，优雅降级为空状态",
				logger.Event("commerce.order.vpn_actions.degraded"),
				logger.String(logger.FieldGRPCCode, status.Code(err).String()),
			)
		} else if resp != nil {
			for _, act := range resp.GetActions() {
				actionByTask[act.GetFulfillmentId()] = act
			}
		}
	}
	for i, task := range tasks {
		if i >= len(views) || i >= len(orders) || views[i] == nil {
			continue
		}
		if act, ok := actionByTask[task.ID.String()]; ok {
			views[i].Cancelable = act.GetCancelable()
			views[i].CancelAction = act.GetCancelAction()
			views[i].CancelBlockedReason = act.GetCancelBlockedReason()
			if views[i].VpnChangeAction == "" && act.GetChangeType() != "" {
				views[i].VpnChangeAction = act.GetChangeType()
			}
		}
		if task.State == int32(pkgfulfillment.NotDelivered) {
			views[i].Cancelable = false
		}
		if orders[i].UpgradeCreditLocked {
			views[i].Cancelable = false
			views[i].CancelBlockedReason = "UPGRADE_CREDIT_LOCKED"
		}
	}
}

// Delivery 主动取货再次校验本人完成订单及每份交付，重复读取不会记账或分配库存。
func (o Service) Delivery(ctx context.Context, rawID string) (*v1.MyDelivery, error) {
	id, err := domain.ID(rawID)
	if err != nil {
		return nil, err
	}
	s, err := domain.Open(ctx, o.DB, o.Tenant)
	if err != nil {
		return nil, err
	}
	var ord model.Order
	if err := VisibleOrders(ctx, s, true).Where("id = ?", id).Take(&ord).Error; err != nil {
		return nil, err
	}
	var item model.OrderItem
	if err := s.Table("order_item").
		Select("id,order_id,product_id,sku_id,product_name,sku_name,sku_code,sale_revision,delivery_type,points_price,quantity,total_points,product_asset_id,asset_display_name").
		Where("order_id = ?", id).Take(&item).Error; err != nil {
		return nil, err
	}
	if item.DeliveryType == model.DeliveryService {
		return &v1.MyDelivery{OrderId: id.String(), Records: []*v1.DeliveryUnit{}}, nil
	}
	var deliveries []model.Delivery
	if err := s.Table("delivery").Where("order_item_id = ?", item.ID).Order("unit_no").Find(&deliveries).Error; err != nil {
		return nil, err
	}
	if len(deliveries) != int(item.Quantity) {
		return nil, domain.Fail(xerr.CommerceKeyUnavailable)
	}
	out := &v1.MyDelivery{OrderId: id.String(), Records: make([]*v1.DeliveryUnit, 0, len(deliveries))}
	needsFirstView := false
	cardIDs := make([]snowflake.ID, 0, len(deliveries))
	entIDs := make([]snowflake.ID, 0, len(deliveries))
	for j, d := range deliveries {
		if d.UnitNo != int32(j+1) || d.DeliveryType != item.DeliveryType {
			return nil, domain.Fail(xerr.CommerceKeyUnavailable)
		}
		if d.DeliveryType == model.DeliveryCard {
			if d.CardID == nil {
				return nil, domain.Fail(xerr.CommerceKeyUnavailable)
			}
			cardIDs = append(cardIDs, *d.CardID)
		} else {
			if d.EntitlementID == nil || item.ProductAssetID == nil {
				return nil, domain.Fail(xerr.CommerceFileUnavailable)
			}
			entIDs = append(entIDs, *d.EntitlementID)
		}
	}
	cardsByID := make(map[snowflake.ID]model.Card, len(cardIDs))
	if len(cardIDs) > 0 {
		var cards []model.Card
		if err := s.Live("card").Where("id IN ? AND sku_id = ? AND order_item_id = ? AND status = 2", cardIDs, item.SKUID, item.ID).Find(&cards).Error; err != nil {
			return nil, domain.Fail(xerr.CommerceKeyUnavailable)
		}
		for _, card := range cards {
			cardsByID[card.ID] = card
		}
	}
	entsByID := make(map[snowflake.ID]model.Entitlement, len(entIDs))
	if len(entIDs) > 0 {
		var ents []model.Entitlement
		if err := s.Live("entitlement").Where("id IN ? AND buyer_id = ? AND order_item_id = ? AND product_asset_id = ? AND status = 1", entIDs, s.Actor.UserID, item.ID, *item.ProductAssetID).Find(&ents).Error; err != nil {
			return nil, domain.Fail(xerr.CommerceFileUnavailable)
		}
		for _, ent := range ents {
			entsByID[ent.ID] = ent
		}
	}
	for _, d := range deliveries {
		v := &v1.DeliveryUnit{UnitNo: d.UnitNo, DeliveryType: d.DeliveryType}
		if d.DeliveryType == model.DeliveryCard {
			card, ok := cardsByID[*d.CardID]
			if !ok {
				return nil, domain.Fail(xerr.CommerceKeyUnavailable)
			}
			content, e := o.Inventory.Keys.Decrypt(s.Tenant, item.ProductID, card)
			if e != nil {
				return nil, e
			}
			v.CardContent = content
			if d.BuyerUsedTime != nil {
				v.BuyerUsedTime = d.BuyerUsedTime.UTC().Format(time.RFC3339Nano)
			}
			if d.FirstViewedAt != nil {
				v.FirstViewedAt = d.FirstViewedAt.UTC().Format(time.RFC3339Nano)
			} else {
				needsFirstView = true
			}
		} else {
			e, ok := entsByID[*d.EntitlementID]
			if !ok {
				return nil, domain.Fail(xerr.CommerceFileUnavailable)
			}
			v.EntitlementId = e.ID.String()
		}
		out.Records = append(out.Records, v)
	}
	if item.DeliveryType == model.DeliveryCard && needsFirstView {
		now := domain.Now()
		res := s.Table("delivery").
			Where("order_item_id = ? AND delivery_type = ? AND first_viewed_at IS NULL", item.ID, model.DeliveryCard).
			Update("first_viewed_at", now)
		if res.Error != nil {
			return nil, res.Error
		}
		firstViewed := now
		if res.RowsAffected == 0 {
			var persisted model.Delivery
			if err := s.Table("delivery").
				Select("first_viewed_at").
				Where("order_item_id = ? AND delivery_type = ? AND first_viewed_at IS NOT NULL", item.ID, model.DeliveryCard).
				Order("unit_no ASC").
				Take(&persisted).Error; err == nil && persisted.FirstViewedAt != nil {
				firstViewed = *persisted.FirstViewedAt
			}
		}
		formatted := firstViewed.UTC().Format(time.RFC3339Nano)
		for _, rec := range out.Records {
			if rec.DeliveryType == model.DeliveryCard && rec.FirstViewedAt == "" {
				rec.FirstViewedAt = formatted
			}
		}
	}
	return out, nil
}

// MarkDeliveryUsed 仅允许本人订单的 CARD 交付份标记或撤销买家已使用状态，不改变库存及不可变交付事实。
func (o Service) MarkDeliveryUsed(ctx context.Context, r *v1.MarkDeliveryUsedRequest) (*v1.DeliveryUsageResult, error) {
	if r == nil || r.UnitNo < 1 || r.UnitNo > 100 {
		return nil, domain.Invalid()
	}
	orderID, err := domain.ID(r.OrderId)
	if err != nil {
		return nil, err
	}
	s, err := domain.Open(ctx, o.DB, o.Tenant)
	if err != nil {
		return nil, err
	}
	var usedAt *time.Time
	var usedCount int64
	err = s.Transaction(ctx, func(tx *domain.Session) error {
		var ord model.Order
		if e := VisibleOrders(ctx, tx, true).Where("id = ?", orderID).Take(&ord).Error; e != nil {
			return e
		}
		var item model.OrderItem
		if e := tx.Table("order_item").Where("order_id = ?", orderID).Take(&item).Error; e != nil {
			return e
		}
		if item.DeliveryType != model.DeliveryCard || r.UnitNo > item.Quantity {
			return domain.Invalid()
		}
		var d model.Delivery
		if e := domain.Lock(tx.Table("delivery").Where("order_item_id = ? AND unit_no = ? AND delivery_type = ?", item.ID, r.UnitNo, model.DeliveryCard)).Take(&d).Error; e != nil {
			return e
		}
		if r.Used {
			if d.BuyerUsedTime != nil {
				t := d.BuyerUsedTime.UTC()
				usedAt = &t
			} else {
				now := domain.Now()
				usedAt = &now
			}
		} else {
			usedAt = nil
		}
		q := tx.Table("delivery").Where("id = ? AND order_item_id = ? AND unit_no = ? AND delivery_type = ?", d.ID, item.ID, r.UnitNo, model.DeliveryCard).Update("buyer_used_time", usedAt)
		if q.Error != nil {
			return q.Error
		}
		if q.RowsAffected != 1 {
			return domain.Fail(xerr.CommerceConflict)
		}
		return tx.Table("delivery").Where("order_item_id = ? AND delivery_type = ? AND buyer_used_time IS NOT NULL", item.ID, model.DeliveryCard).Count(&usedCount).Error
	})
	if err != nil {
		return nil, err
	}
	out := &v1.DeliveryUsageResult{OrderId: orderID.String(), UnitNo: r.UnitNo, CardUsedCount: int32(usedCount)}
	if usedAt != nil {
		out.BuyerUsedTime = usedAt.UTC().Format(time.RFC3339Nano)
	}
	return out, nil
}
