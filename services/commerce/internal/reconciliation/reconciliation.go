// Package reconciliation 在只读一致性快照内有界核对账本、结算与交付，不自动修复。
package reconciliation

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/order"
	"gorm.io/gorm"
)

// Service 只拥有数据库读取能力，不发消息、不记账。
type Service struct {
	// DB 是商城连接池。
	DB *gorm.DB
	// Tenant 是经营租户。
	Tenant string
}

func finding(out *v1.ReconcileResult, kind string, id snowflake.ID) {
	if len(out.Records) >= 1000 {
		out.Truncated = true
		return
	}
	out.Records = append(out.Records, &v1.ReconcileFinding{Kind: kind, SubjectId: id.String(), Message: "一致性核对发现差异，请按业务引用人工核实"})
}

func restricted(ctx context.Context) bool {
	scope, ok := database.FromDataScope(ctx)
	return !ok || scope.Type != database.DataScopeAll
}

// Check 在REPEATABLE READ只读快照核对至多10000根对象和10000窗口账本；超限要求缩小范围。
func (r Service) Check(ctx context.Context, req *v1.ReconcileRequest, unpostedAuthorized bool) (*v1.ReconcileResult, error) {
	if req == nil || req.FromTime == "" || req.ToTime == "" {
		return nil, domain.Invalid()
	}
	limit := int(req.PageSize)
	if limit == 0 {
		limit = 10000
	}
	if limit < 1 || limit > 10000 {
		return nil, domain.Invalid()
	}
	from, to, err := order.Times(req.FromTime, req.ToTime)
	if err != nil || to.Sub(from) > 31*24*time.Hour {
		return nil, domain.Invalid()
	}
	if to.After(domain.Now().Add(time.Second)) {
		return nil, domain.Invalid()
	}
	s, err := domain.Open(ctx, r.DB, r.Tenant)
	if err != nil {
		return nil, err
	}
	accountID, err := domain.OptionalID(req.AccountId)
	if err != nil {
		return nil, err
	}
	binding := domain.Digest(req.FromTime, req.ToTime, req.AccountId, s.Tenant, s.Actor.UserID)
	phase, after, err := decodeCursor(req.Cursor, binding)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	out := &v1.ReconcileResult{CheckedAt: domain.Now().Format(time.RFC3339Nano), Records: []*v1.ReconcileFinding{}}
	err = s.DB.WithContext(database.WithDataScope(database.WithSensitiveSQL(ctx), database.DataScope{Type: database.DataScopeAll})).Transaction(func(db *gorm.DB) error {
		tx := *s
		tx.DB = db
		roots, entriesBudget := 0, 10000
		accountsInScope := func() *gorm.DB {
			scoped := domain.Scope(ctx, tx.Live("asset_account"), "owner_dept_id", "owner_id")
			if unpostedAuthorized && accountID != nil {
				return tx.Live("asset_account").Where("((lock_version = 0 AND id = ?) OR id IN (?))", *accountID, scoped.Select("id"))
			}
			return scoped
		}
		q := accountsInScope().Where("create_time < ? AND id > ?", to, after)
		if accountID != nil {
			q = q.Where("id = ?", *accountID)
		}
		var accounts []model.AssetAccount
		if phase == "o" {
			q = q.Where("1 = 0")
		}
		if err := q.Order("id").Limit(limit + 1).Find(&accounts).Error; err != nil {
			return err
		}
		moreAccounts := len(accounts) > limit
		if moreAccounts {
			out.Truncated = true
			accounts = accounts[:limit]
			out.NextCursor = encodeCursor("a", accounts[len(accounts)-1].ID.Int64(), binding)
		}
		for _, a := range accounts {
			roots++
			var baseline model.AssetEntry
			err := tx.Table("asset_entry").Where("account_id = ? AND create_time < ?", a.ID, from).Order("account_revision DESC").Take(&baseline).Error
			if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
				return err
			}
			value, revision := baseline.AfterValue, baseline.AccountRevision
			var entries []model.AssetEntry
			if err := tx.Table("asset_entry").Where("account_id = ? AND create_time >= ? AND create_time < ?", a.ID, from, to).Order("account_revision").Limit(entriesBudget + 1).Find(&entries).Error; err != nil {
				return err
			}
			if len(entries) > entriesBudget {
				out.Truncated = true
				continue
			}
			entriesBudget -= len(entries)
			bad := false
			for _, e := range entries {
				if revision == math.MaxInt64 || e.AccountRevision != revision+1 || e.BeforeValue != value || e.Delta == math.MinInt64 || (e.Delta > 0 && value > math.MaxInt64-e.Delta) || (e.Delta < 0 && value < -e.Delta) || e.AfterValue != value+e.Delta {
					bad = true
				}
				value, revision = e.AfterValue, e.AccountRevision
			}
			// 当前快照账户减去to_time之后的事实，得到同一快照中的历史余额与修订。
			var later struct {
				Net   string
				Count int64
			}
			if err := tx.Table("asset_entry").Where("account_id = ? AND create_time >= ?", a.ID, to).Select("COALESCE(SUM(delta), 0) AS net, COUNT(*) AS count").Scan(&later).Error; err != nil {
				return err
			}
			// 将数据库的精确求和结果读为字符串，使用大整数处理可能超出 int64 的差额。
			if !historicalEqual(a.Available, later.Net, value) || a.LockVersion-later.Count != revision {
				bad = true
			}
			if bad {
				finding(out, "ACCOUNT_CHAIN", a.ID)
			}
		}
		out.ScannedRoots = int32(roots)
		if moreAccounts {
			return nil
		}
		orders := order.VisibleOrders(ctx, &tx, false).Where("completed_time >= ? AND completed_time < ?", from, to)
		if phase == "o" {
			orders = orders.Where("id > ?", after)
		}
		if accountID != nil {
			owners := accountsInScope().Select("owner_id").Where("id = ?", *accountID)
			orders = orders.Where("buyer_id IN (?)", owners)
		}
		var os []model.Order
		remaining := limit - roots
		if err := orders.Order("id").Limit(remaining + 1).Find(&os).Error; err != nil {
			return err
		}
		if len(os) > remaining {
			out.Truncated = true
			os = os[:remaining]
			last := int64(0)
			if phase == "o" {
				last = after
			}
			if len(os) > 0 {
				last = os[len(os)-1].ID.Int64()
			}
			out.NextCursor = encodeCursor("o", last, binding)
		}
		for _, o := range os {
			if err := checkOrder(ctx, &tx, out, o); err != nil {
				return err
			}
		}
		out.ScannedRoots += int32(len(os))
		return nil
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func checkOrder(ctx context.Context, s *domain.Session, out *v1.ReconcileResult, o model.Order) error {
	var item model.OrderItem
	err := s.Table("order_item").Where("order_id = ?", o.ID).Take(&item).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			finding(out, "ORDER_SETTLEMENT", o.ID)
			return nil
		}
		return err
	}
	var st model.Settlement
	err = s.Table("settlement").Where("order_id = ?", o.ID).Take(&st).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			finding(out, "ORDER_SETTLEMENT", o.ID)
			return nil
		}
		return err
	}
	entryBad := false
	entryLoaded := false
	var entry model.AssetEntry
	if o.TotalPoints == 0 {
		// 0 实付升档单无 REDEMPTION 账本流水，仅核对结算金额与空条目。
		entryBad = st.AssetEntryID != nil || st.Amount != 0
		if !entryBad {
			var redemptionCount int64
			if err := s.Table("asset_entry").Where("source_type = 'REDEMPTION' AND source_id = ?", o.ID).Count(&redemptionCount).Error; err != nil {
				return err
			}
			if redemptionCount != 0 {
				entryBad = true
			}
		}
	} else if st.AssetEntryID == nil || *st.AssetEntryID <= 0 {
		entryBad = true
	} else {
		err = s.Table("asset_entry").Where("id = ? AND account_id IN (?)", *st.AssetEntryID, domain.Scope(ctx, s.Live("asset_account"), "owner_dept_id", "owner_id").Select("id").Where("owner_id = ?", o.BuyerID)).Take(&entry).Error
		if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		entryLoaded = err == nil
		if err != nil {
			if restricted(ctx) {
				out.Truncated = true
			} else {
				entryBad = true
			}
		} else {
			entryBad = entry.Delta != -o.TotalPoints || entry.SourceType != "REDEMPTION" || entry.SourceID != o.ID
		}
	}
	methodValid := validOrderSettlementFields(o)
	directBad := false
	if o.SettlementMethod == model.SettlementDirectPay || o.SettlementMethod == model.SettlementMixed {
		var dpErr error
		directBad, dpErr = checkDirectOrderSettlement(ctx, s, out, o, entry, entryLoaded)
		if dpErr != nil {
			return dpErr
		}
	}
	expectedOriginal := o.OriginalPoints
	if expectedOriginal == 0 && o.CreditPoints == 0 && o.VPNChangeAction != "upgrade" {
		expectedOriginal = o.TotalPoints
	}
	creditValid := o.OriginalPoints >= 0 && o.CreditPoints >= 0 && o.CreditPoints <= expectedOriginal && expectedOriginal-o.CreditPoints == o.TotalPoints
	if !methodValid || !creditValid || entryBad || directBad || st.Method != "POINTS" || st.Unit != "POINT" || st.Amount != o.TotalPoints || item.TotalPoints != expectedOriginal || item.PointsPrice <= 0 || item.Quantity < 1 || item.PointsPrice > math.MaxInt64/int64(item.Quantity) || item.TotalPoints != item.PointsPrice*int64(item.Quantity) {
		finding(out, "ORDER_SETTLEMENT", o.ID)
	}
	if item.DeliveryType == model.DeliveryService {
		var count int64
		err := s.Table("fulfillment_task").Where("order_id = ? AND buyer_id = ? AND quantity = ?", o.ID, o.BuyerID, item.Quantity).Count(&count).Error
		if err == nil && count != 1 {
			finding(out, "SERVICE_FULFILLMENT", o.ID)
		}
		return err
	}
	var ds []model.Delivery
	if err := s.Table("delivery").Where("order_item_id = ?", item.ID).Order("unit_no").Limit(101).Find(&ds).Error; err != nil {
		return err
	}
	bad := len(ds) != int(item.Quantity)
	cardsComplete := true
	for j, d := range ds {
		if d.UnitNo != int32(j+1) || d.DeliveryType != item.DeliveryType {
			bad = true
		}
		if item.DeliveryType == model.DeliveryCard {
			if d.CardID == nil {
				bad = true
				continue
			}
			var card model.Card
			err := domain.CatalogScope(ctx, s.Live("card")).Where("id = ?", *d.CardID).Select("id,sku_id,status,order_item_id").Take(&card).Error
			if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
				return err
			}
			if errors.Is(err, gorm.ErrRecordNotFound) && restricted(ctx) {
				out.Truncated = true
				cardsComplete = false
				continue
			}
			if err != nil || card.Status != model.CardSold || card.SKUID != item.SKUID || card.OrderItemID == nil || *card.OrderItemID != item.ID {
				bad = true
			}
		} else {
			if d.EntitlementID == nil || item.ProductAssetID == nil {
				bad = true
				continue
			}
			var e model.Entitlement
			err := domain.Scope(ctx, s.Live("entitlement"), "buyer_dept_id", "buyer_id").Where("id = ? AND buyer_id = ?", *d.EntitlementID, o.BuyerID).Take(&e).Error
			if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
				return err
			}
			if err != nil || e.OrderItemID != item.ID || e.ProductAssetID != *item.ProductAssetID || e.Status != 1 {
				bad = true
			}
		}
	}
	// 反向核对已售卡，检测有占卡无交付及重复关系，不读取密文。
	if item.DeliveryType == model.DeliveryCard && cardsComplete {
		var sold int64
		if err := domain.CatalogScope(ctx, s.Live("card")).Where("order_item_id = ? AND status = 2", item.ID).Count(&sold).Error; err != nil {
			return err
		}
		if sold != int64(item.Quantity) {
			bad = true
		}
	}
	if bad {
		finding(out, "CARD_DELIVERY", o.ID)
	}
	return nil
}

func validOrderSettlementFields(o model.Order) bool {
	if o.TotalPoints < 0 || o.BalancePoints < 0 || o.CashPoints < 0 || o.CashAmountFen < 0 {
		return false
	}
	if o.TotalPoints == 0 {
		if !(o.VPNChangeAction == "upgrade" && o.OriginalPoints > 0 && o.CreditPoints == o.OriginalPoints) {
			return false
		}
		return (o.SettlementMethod == model.AssetPoints || o.SettlementMethod == model.SettlementBalance) &&
			o.BalancePoints == 0 && o.CashPoints == 0 && o.CashAmountFen == 0 && o.CashMethod == "" && o.DirectPurchaseID == nil
	}
	if o.BalancePoints > o.TotalPoints || o.TotalPoints-o.BalancePoints != o.CashPoints || o.CashPoints != o.CashAmountFen {
		return false
	}
	switch o.SettlementMethod {
	case model.AssetPoints, model.SettlementBalance:
		return o.CashPoints == 0 && o.CashMethod == "" && o.DirectPurchaseID == nil
	case model.SettlementDirectPay:
		return o.BalancePoints == 0 &&
			o.CashPoints > 0 &&
			(o.CashMethod == "ALIPAY" || o.CashMethod == "WECHAT") &&
			o.DirectPurchaseID != nil && *o.DirectPurchaseID > 0
	case model.SettlementMixed:
		return o.BalancePoints > 0 &&
			o.CashPoints > 0 &&
			(o.CashMethod == "ALIPAY" || o.CashMethod == "WECHAT") &&
			o.DirectPurchaseID != nil && *o.DirectPurchaseID > 0
	default:
		return false
	}
}

func checkDirectOrderSettlement(
	ctx context.Context,
	s *domain.Session,
	out *v1.ReconcileResult,
	o model.Order,
	redemptionEntry model.AssetEntry,
	redemptionLoaded bool,
) (bool, error) {
	if o.DirectPurchaseID == nil || *o.DirectPurchaseID <= 0 {
		return true, nil
	}
	var dp model.DirectPurchase
	err := s.Live("direct_purchase").Where("id = ?", *o.DirectPurchaseID).Take(&dp).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return true, nil
		}
		return false, err
	}
	if dp.BuyerID != o.BuyerID ||
		dp.IntentState != model.DirectPurchaseStateCompleted ||
		dp.OrderID == nil || *dp.OrderID != o.ID ||
		dp.TotalPoints != o.TotalPoints ||
		(dp.OriginalPoints > 0 && o.OriginalPoints > 0 && dp.OriginalPoints != o.OriginalPoints) ||
		dp.CreditPoints != o.CreditPoints ||
		dp.ExpectedBalancePoints != o.BalancePoints ||
		dp.CashPoints != o.CashPoints ||
		dp.CashAmountFen != o.CashAmountFen ||
		dp.CashMethod != o.CashMethod {
		return true, nil
	}
	var rec struct {
		ID            snowflake.ID  `gorm:"column:id"`
		BuyerID       snowflake.ID  `gorm:"column:buyer_id"`
		AccountID     snowflake.ID  `gorm:"column:account_id"`
		Points        int64         `gorm:"column:points"`
		AmountFen     int64         `gorm:"column:amount_fen"`
		CreditState   string        `gorm:"column:credit_state"`
		CreditEntryID *snowflake.ID `gorm:"column:credit_entry_id"`
		OrderScene    string        `gorm:"column:order_scene"`
	}
	err = s.Live("recharge_order").
		Select("id, buyer_id, account_id, points, amount_fen, credit_state, credit_entry_id, order_scene").
		Where("id = ?", dp.RechargeID).
		Take(&rec).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return true, nil
		}
		return false, err
	}
	if rec.BuyerID != o.BuyerID ||
		rec.OrderScene != model.OrderSceneDirectPurchase ||
		rec.Points != o.CashPoints ||
		rec.AmountFen != o.CashAmountFen ||
		rec.CreditState != "CREDITED" ||
		rec.CreditEntryID == nil || *rec.CreditEntryID <= 0 {
		return true, nil
	}
	var dpEntry model.AssetEntry
	err = s.Table("asset_entry").
		Where("id = ? AND account_id IN (?)", *rec.CreditEntryID, domain.Scope(ctx, s.Live("asset_account"), "owner_dept_id", "owner_id").Select("id").Where("owner_id = ?", o.BuyerID)).
		Take(&dpEntry).Error
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return false, err
	}
	if errors.Is(err, gorm.ErrRecordNotFound) {
		if restricted(ctx) {
			out.Truncated = true
			return false, nil
		}
		return true, nil
	}
	if dpEntry.AccountID != rec.AccountID ||
		dpEntry.SourceType != model.SourceDirectPay ||
		dpEntry.SourceID != rec.ID ||
		dpEntry.Delta != o.CashPoints ||
		(redemptionLoaded && dpEntry.AccountID != redemptionEntry.AccountID) {
		return true, nil
	}
	return false, nil
}
