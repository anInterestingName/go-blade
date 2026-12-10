// Package reconciliation 在只读一致性快照内有界核对账本、结算与交付，不自动修复。
package reconciliation

import (
	"context"
	"database/sql"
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

const (
	reconcileAccountBatchSize = 500
	reconcileOrderBatchSize   = 200
	reconcileIDChunkSize      = 500
)

type reconcileLaterRow struct {
	AccountID snowflake.ID `gorm:"column:account_id"`
	Net       string       `gorm:"column:net"`
	Count     int64        `gorm:"column:count"`
}

type reconcileBaselineRow struct {
	AccountID       snowflake.ID `gorm:"column:account_id"`
	AccountRevision int64        `gorm:"column:account_revision"`
	AfterValue      int64        `gorm:"column:after_value"`
}

func checkAccountSlice(
	tx *domain.Session,
	out *v1.ReconcileResult,
	accounts []model.AssetAccount,
	from, to time.Time,
	entriesBudget *int,
) error {
	for start := 0; start < len(accounts); start += reconcileAccountBatchSize {
		chunk := accounts[start:min(start+reconcileAccountBatchSize, len(accounts))]
		acctIDs := make([]snowflake.ID, 0, len(chunk))
		for _, a := range chunk {
			acctIDs = append(acctIDs, a.ID)
		}

		var baselineRows []reconcileBaselineRow
		if err := tx.DB.Raw(`
			SELECT account_id, account_revision, after_value
			FROM (
				SELECT account_id, account_revision, after_value,
				       ROW_NUMBER() OVER (PARTITION BY account_id ORDER BY account_revision DESC) AS rn
				FROM blade_commerce_asset_entry
				WHERE tenant_id = ? AND account_id IN ? AND create_time < ?
			) sub
			WHERE rn = 1`, tx.Tenant, acctIDs, from).Scan(&baselineRows).Error; err != nil {
			return err
		}
		baselineByAcct := make(map[snowflake.ID]reconcileBaselineRow, len(baselineRows))
		for _, b := range baselineRows {
			baselineByAcct[b.AccountID] = b
		}

		var laterRows []reconcileLaterRow
		if err := tx.Table("asset_entry").
			Where("account_id IN ? AND create_time >= ?", acctIDs, to).
			Select("account_id, COALESCE(SUM(delta), 0) AS net, COUNT(*) AS count").
			Group("account_id").
			Scan(&laterRows).Error; err != nil {
			return err
		}
		laterByAcct := make(map[snowflake.ID]reconcileLaterRow, len(laterRows))
		for _, l := range laterRows {
			laterByAcct[l.AccountID] = l
		}

		var chunkEntries []model.AssetEntry
		if err := tx.Table("asset_entry").
			Where("account_id IN ? AND create_time >= ? AND create_time < ?", acctIDs, from, to).
			Order("account_id ASC, account_revision ASC").
			Limit(*entriesBudget + 1).
			Find(&chunkEntries).Error; err != nil {
			return err
		}

		budgetOverflow := len(chunkEntries) > *entriesBudget
		var entriesByAcct map[snowflake.ID][]model.AssetEntry
		if !budgetOverflow {
			*entriesBudget -= len(chunkEntries)
			entriesByAcct = make(map[snowflake.ID][]model.AssetEntry, len(chunk))
			for _, e := range chunkEntries {
				entriesByAcct[e.AccountID] = append(entriesByAcct[e.AccountID], e)
			}
		}

		for _, a := range chunk {
			var entries []model.AssetEntry
			if !budgetOverflow {
				entries = entriesByAcct[a.ID]
			} else {
				if err := tx.Table("asset_entry").
					Where("account_id = ? AND create_time >= ? AND create_time < ?", a.ID, from, to).
					Order("account_revision").
					Limit(*entriesBudget + 1).
					Find(&entries).Error; err != nil {
					return err
				}
				if len(entries) > *entriesBudget {
					out.Truncated = true
					continue
				}
				*entriesBudget -= len(entries)
			}

			base := baselineByAcct[a.ID]
			value, revision := base.AfterValue, base.AccountRevision
			bad := false
			for _, e := range entries {
				if revision == math.MaxInt64 || e.AccountRevision != revision+1 || e.BeforeValue != value || e.Delta == math.MinInt64 || (e.Delta > 0 && value > math.MaxInt64-e.Delta) || (e.Delta < 0 && value < -e.Delta) || e.AfterValue != value+e.Delta {
					bad = true
				}
				value, revision = e.AfterValue, e.AccountRevision
			}
			later, hasLater := laterByAcct[a.ID]
			if !hasLater {
				later.Net = "0"
			}
			// 将数据库的精确求和结果读为字符串，使用大整数处理可能超出 int64 的差额。
			if !historicalEqual(a.Available, later.Net, value) || a.LockVersion-later.Count != revision {
				bad = true
			}
			if bad {
				finding(out, "ACCOUNT_CHAIN", a.ID)
			}
		}
	}
	return nil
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
		roots = len(accounts)
		if err := checkAccountSlice(&tx, out, accounts, from, to, &entriesBudget); err != nil {
			return err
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
		if err := checkOrderSlice(ctx, &tx, out, os); err != nil {
			return err
		}
		out.ScannedRoots += int32(len(os))
		return nil
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, err
	}
	return out, nil
}

type rechargeCreditSnapshot struct {
	ID            snowflake.ID  `gorm:"column:id"`
	BuyerID       snowflake.ID  `gorm:"column:buyer_id"`
	AccountID     snowflake.ID  `gorm:"column:account_id"`
	Points        int64         `gorm:"column:points"`
	AmountFen     int64         `gorm:"column:amount_fen"`
	CreditState   string        `gorm:"column:credit_state"`
	CreditEntryID *snowflake.ID `gorm:"column:credit_entry_id"`
	OrderScene    string        `gorm:"column:order_scene"`
}

type orderCheckBatch struct {
	itemsByOrder            map[snowflake.ID]model.OrderItem
	settlementsByOrder      map[snowflake.ID]model.Settlement
	zeroPointRedemptionCnt  map[snowflake.ID]int64
	scopedAccountOwner      map[snowflake.ID]snowflake.ID
	entriesByID             map[snowflake.ID]model.AssetEntry
	dpsByID                 map[snowflake.ID]model.DirectPurchase
	rechargesByID           map[snowflake.ID]rechargeCreditSnapshot
	tasksByOrder            map[snowflake.ID][]model.FulfillmentTask
	deliveriesByItem        map[snowflake.ID][]model.Delivery
	cardsByID               map[snowflake.ID]model.Card
	entitlementsByID        map[snowflake.ID]model.Entitlement
	soldCardCountByOrderItm map[snowflake.ID]int64
}

func uniqueSnowflakeIDs(ids []snowflake.ID) []snowflake.ID {
	if len(ids) <= 1 {
		return ids
	}
	seen := make(map[snowflake.ID]struct{}, len(ids))
	out := make([]snowflake.ID, 0, len(ids))
	for _, id := range ids {
		if id <= 0 {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}

func checkOrderSlice(ctx context.Context, s *domain.Session, out *v1.ReconcileResult, orders []model.Order) error {
	for start := 0; start < len(orders); start += reconcileOrderBatchSize {
		chunk := orders[start:min(start+reconcileOrderBatchSize, len(orders))]
		batch, err := loadOrderCheckBatch(ctx, s, chunk)
		if err != nil {
			return err
		}
		for _, o := range chunk {
			evaluateOrderFromBatch(ctx, out, o, batch)
		}
	}
	return nil
}

func loadOrderCheckBatch(ctx context.Context, s *domain.Session, orders []model.Order) (*orderCheckBatch, error) {
	b := &orderCheckBatch{
		itemsByOrder:            make(map[snowflake.ID]model.OrderItem, len(orders)),
		settlementsByOrder:      make(map[snowflake.ID]model.Settlement, len(orders)),
		zeroPointRedemptionCnt:  make(map[snowflake.ID]int64),
		scopedAccountOwner:      make(map[snowflake.ID]snowflake.ID),
		entriesByID:             make(map[snowflake.ID]model.AssetEntry),
		dpsByID:                 make(map[snowflake.ID]model.DirectPurchase),
		rechargesByID:           make(map[snowflake.ID]rechargeCreditSnapshot),
		tasksByOrder:            make(map[snowflake.ID][]model.FulfillmentTask),
		deliveriesByItem:        make(map[snowflake.ID][]model.Delivery),
		cardsByID:               make(map[snowflake.ID]model.Card),
		entitlementsByID:        make(map[snowflake.ID]model.Entitlement),
		soldCardCountByOrderItm: make(map[snowflake.ID]int64),
	}
	if len(orders) == 0 {
		return b, nil
	}

	orderIDs := make([]snowflake.ID, 0, len(orders))
	ownerIDs := make([]snowflake.ID, 0, len(orders))
	dpIDs := make([]snowflake.ID, 0)
	for _, o := range orders {
		orderIDs = append(orderIDs, o.ID)
		ownerIDs = append(ownerIDs, o.BuyerID)
		if (o.SettlementMethod == model.SettlementDirectPay || o.SettlementMethod == model.SettlementMixed) &&
			o.DirectPurchaseID != nil && *o.DirectPurchaseID > 0 {
			dpIDs = append(dpIDs, *o.DirectPurchaseID)
		}
	}

	var items []model.OrderItem
	if err := s.Table("order_item").Where("order_id IN ?", orderIDs).Find(&items).Error; err != nil {
		return nil, err
	}
	for _, item := range items {
		b.itemsByOrder[item.OrderID] = item
	}

	var settlements []model.Settlement
	if err := s.Table("settlement").Where("order_id IN ?", orderIDs).Find(&settlements).Error; err != nil {
		return nil, err
	}
	for _, st := range settlements {
		b.settlementsByOrder[st.OrderID] = st
	}

	var zeroPointOrderIDs []snowflake.ID
	var entryIDs []snowflake.ID
	for _, o := range orders {
		if _, hasItem := b.itemsByOrder[o.ID]; !hasItem {
			continue
		}
		st, hasSt := b.settlementsByOrder[o.ID]
		if !hasSt {
			continue
		}
		if o.TotalPoints == 0 {
			if st.AssetEntryID == nil && st.Amount == 0 {
				zeroPointOrderIDs = append(zeroPointOrderIDs, o.ID)
			}
		} else if st.AssetEntryID != nil && *st.AssetEntryID > 0 {
			entryIDs = append(entryIDs, *st.AssetEntryID)
		}
	}
	if len(zeroPointOrderIDs) > 0 {
		var redCounts []struct {
			SourceID snowflake.ID `gorm:"column:source_id"`
			Count    int64        `gorm:"column:count"`
		}
		if err := s.Table("asset_entry").
			Where("source_type = 'REDEMPTION' AND source_id IN ?", zeroPointOrderIDs).
			Select("source_id, COUNT(*) AS count").
			Group("source_id").
			Scan(&redCounts).Error; err != nil {
			return nil, err
		}
		for _, rc := range redCounts {
			b.zeroPointRedemptionCnt[rc.SourceID] = rc.Count
		}
	}

	if dpIDs = uniqueSnowflakeIDs(dpIDs); len(dpIDs) > 0 {
		var dps []model.DirectPurchase
		if err := s.Live("direct_purchase").Where("id IN ?", dpIDs).Find(&dps).Error; err != nil {
			return nil, err
		}
		var recIDs []snowflake.ID
		for _, dp := range dps {
			b.dpsByID[dp.ID] = dp
			if dp.RechargeID > 0 {
				recIDs = append(recIDs, dp.RechargeID)
			}
		}
		if recIDs = uniqueSnowflakeIDs(recIDs); len(recIDs) > 0 {
			var recs []rechargeCreditSnapshot
			if err := s.Live("recharge_order").
				Select("id, buyer_id, account_id, points, amount_fen, credit_state, credit_entry_id, order_scene").
				Where("id IN ?", recIDs).
				Find(&recs).Error; err != nil {
				return nil, err
			}
			for _, rec := range recs {
				b.rechargesByID[rec.ID] = rec
				if rec.CreditEntryID != nil && *rec.CreditEntryID > 0 {
					entryIDs = append(entryIDs, *rec.CreditEntryID)
				}
			}
		}
	}

	if entryIDs = uniqueSnowflakeIDs(entryIDs); len(entryIDs) > 0 {
		for sIdx := 0; sIdx < len(entryIDs); sIdx += reconcileIDChunkSize {
			eChunk := entryIDs[sIdx:min(sIdx+reconcileIDChunkSize, len(entryIDs))]
			var entries []model.AssetEntry
			if err := s.Table("asset_entry").Where("id IN ?", eChunk).Find(&entries).Error; err != nil {
				return nil, err
			}
			for _, e := range entries {
				b.entriesByID[e.ID] = e
			}
		}
		ownerIDs = uniqueSnowflakeIDs(ownerIDs)
		if len(ownerIDs) > 0 {
			var scopedAccounts []struct {
				ID      snowflake.ID `gorm:"column:id"`
				OwnerID snowflake.ID `gorm:"column:owner_id"`
			}
			if err := domain.Scope(ctx, s.Live("asset_account"), "owner_dept_id", "owner_id").
				Select("id, owner_id").
				Where("owner_id IN ?", ownerIDs).
				Find(&scopedAccounts).Error; err != nil {
				return nil, err
			}
			for _, acc := range scopedAccounts {
				b.scopedAccountOwner[acc.ID] = acc.OwnerID
			}
		}
	}

	var serviceOrderIDs []snowflake.ID
	var nonServiceItemIDs []snowflake.ID
	var cardItemIDs []snowflake.ID
	for _, o := range orders {
		item, hasItem := b.itemsByOrder[o.ID]
		if !hasItem {
			continue
		}
		if _, hasSt := b.settlementsByOrder[o.ID]; !hasSt {
			continue
		}
		if item.DeliveryType == model.DeliveryService {
			serviceOrderIDs = append(serviceOrderIDs, o.ID)
		} else {
			nonServiceItemIDs = append(nonServiceItemIDs, item.ID)
			if item.DeliveryType == model.DeliveryCard {
				cardItemIDs = append(cardItemIDs, item.ID)
			}
		}
	}

	if len(serviceOrderIDs) > 0 {
		var tasks []model.FulfillmentTask
		if err := s.Table("fulfillment_task").
			Select("order_id, buyer_id, quantity").
			Where("order_id IN ?", serviceOrderIDs).
			Find(&tasks).Error; err != nil {
			return nil, err
		}
		for _, t := range tasks {
			b.tasksByOrder[t.OrderID] = append(b.tasksByOrder[t.OrderID], t)
		}
	}

	if len(nonServiceItemIDs) > 0 {
		var ds []model.Delivery
		if err := s.Table("delivery").
			Where("order_item_id IN ?", nonServiceItemIDs).
			Order("order_item_id ASC, unit_no ASC").
			Find(&ds).Error; err != nil {
			return nil, err
		}
		var cardIDs []snowflake.ID
		var entIDs []snowflake.ID
		for _, d := range ds {
			cur := b.deliveriesByItem[d.OrderItemID]
			if len(cur) < 101 {
				b.deliveriesByItem[d.OrderItemID] = append(cur, d)
			}
			if d.DeliveryType == model.DeliveryCard && d.CardID != nil {
				cardIDs = append(cardIDs, *d.CardID)
			} else if d.DeliveryType != model.DeliveryCard && d.EntitlementID != nil {
				entIDs = append(entIDs, *d.EntitlementID)
			}
		}
		if cardIDs = uniqueSnowflakeIDs(cardIDs); len(cardIDs) > 0 {
			for sIdx := 0; sIdx < len(cardIDs); sIdx += reconcileIDChunkSize {
				cChunk := cardIDs[sIdx:min(sIdx+reconcileIDChunkSize, len(cardIDs))]
				var cards []model.Card
				if err := domain.CatalogScope(ctx, s.Live("card")).
					Where("id IN ?", cChunk).
					Select("id, sku_id, status, order_item_id").
					Find(&cards).Error; err != nil {
					return nil, err
				}
				for _, card := range cards {
					b.cardsByID[card.ID] = card
				}
			}
		}
		if entIDs = uniqueSnowflakeIDs(entIDs); len(entIDs) > 0 {
			for sIdx := 0; sIdx < len(entIDs); sIdx += reconcileIDChunkSize {
				eChunk := entIDs[sIdx:min(sIdx+reconcileIDChunkSize, len(entIDs))]
				var ents []model.Entitlement
				if err := domain.Scope(ctx, s.Live("entitlement"), "buyer_dept_id", "buyer_id").
					Where("id IN ?", eChunk).
					Find(&ents).Error; err != nil {
					return nil, err
				}
				for _, ent := range ents {
					b.entitlementsByID[ent.ID] = ent
				}
			}
		}
	}

	if len(cardItemIDs) > 0 {
		var soldCounts []struct {
			OrderItemID snowflake.ID `gorm:"column:order_item_id"`
			Count       int64        `gorm:"column:count"`
		}
		if err := domain.CatalogScope(ctx, s.Live("card")).
			Where("order_item_id IN ? AND status = 2", cardItemIDs).
			Select("order_item_id, COUNT(*) AS count").
			Group("order_item_id").
			Scan(&soldCounts).Error; err != nil {
			return nil, err
		}
		for _, sc := range soldCounts {
			b.soldCardCountByOrderItm[sc.OrderItemID] = sc.Count
		}
	}

	return b, nil
}

func evaluateOrderFromBatch(ctx context.Context, out *v1.ReconcileResult, o model.Order, b *orderCheckBatch) {
	item, hasItem := b.itemsByOrder[o.ID]
	if !hasItem {
		finding(out, "ORDER_SETTLEMENT", o.ID)
		return
	}
	st, hasSt := b.settlementsByOrder[o.ID]
	if !hasSt {
		finding(out, "ORDER_SETTLEMENT", o.ID)
		return
	}
	entryBad := false
	entryLoaded := false
	var entry model.AssetEntry
	if o.TotalPoints == 0 {
		// 0 实付升档单无 REDEMPTION 账本流水，仅核对结算金额与空条目。
		entryBad = st.AssetEntryID != nil || st.Amount != 0
		if !entryBad && b.zeroPointRedemptionCnt[o.ID] != 0 {
			entryBad = true
		}
	} else if st.AssetEntryID == nil || *st.AssetEntryID <= 0 {
		entryBad = true
	} else {
		loaded, ok := b.entriesByID[*st.AssetEntryID]
		if ok {
			ownerID, allowed := b.scopedAccountOwner[loaded.AccountID]
			ok = allowed && ownerID == o.BuyerID
		}
		if !ok {
			if restricted(ctx) {
				out.Truncated = true
			} else {
				entryBad = true
			}
		} else {
			entry = loaded
			entryLoaded = true
			entryBad = entry.Delta != -o.TotalPoints || entry.SourceType != "REDEMPTION" || entry.SourceID != o.ID
		}
	}
	methodValid := validOrderSettlementFields(o)
	directBad := false
	if o.SettlementMethod == model.SettlementDirectPay || o.SettlementMethod == model.SettlementMixed {
		directBad = checkDirectOrderSettlementFromBatch(ctx, out, o, entry, entryLoaded, b)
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
		for _, t := range b.tasksByOrder[o.ID] {
			if t.BuyerID == o.BuyerID && t.Quantity == item.Quantity {
				count++
			}
		}
		if count != 1 {
			finding(out, "SERVICE_FULFILLMENT", o.ID)
		}
		return
	}
	ds := b.deliveriesByItem[item.ID]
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
			card, ok := b.cardsByID[*d.CardID]
			if !ok {
				if restricted(ctx) {
					out.Truncated = true
					cardsComplete = false
					continue
				}
				bad = true
				continue
			}
			if card.Status != model.CardSold || card.SKUID != item.SKUID || card.OrderItemID == nil || *card.OrderItemID != item.ID {
				bad = true
			}
		} else {
			if d.EntitlementID == nil || item.ProductAssetID == nil {
				bad = true
				continue
			}
			e, ok := b.entitlementsByID[*d.EntitlementID]
			if !ok || e.BuyerID != o.BuyerID || e.OrderItemID != item.ID || e.ProductAssetID != *item.ProductAssetID || e.Status != 1 {
				bad = true
			}
		}
	}
	// 反向核对已售卡，检测有占卡无交付及重复关系，不读取密文。
	if item.DeliveryType == model.DeliveryCard && cardsComplete {
		if b.soldCardCountByOrderItm[item.ID] != int64(item.Quantity) {
			bad = true
		}
	}
	if bad {
		finding(out, "CARD_DELIVERY", o.ID)
	}
}

func checkDirectOrderSettlementFromBatch(
	ctx context.Context,
	out *v1.ReconcileResult,
	o model.Order,
	redemptionEntry model.AssetEntry,
	redemptionLoaded bool,
	b *orderCheckBatch,
) bool {
	if o.DirectPurchaseID == nil || *o.DirectPurchaseID <= 0 {
		return true
	}
	dp, ok := b.dpsByID[*o.DirectPurchaseID]
	if !ok {
		return true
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
		return true
	}
	rec, ok := b.rechargesByID[dp.RechargeID]
	if !ok {
		return true
	}
	if rec.BuyerID != o.BuyerID ||
		rec.OrderScene != model.OrderSceneDirectPurchase ||
		rec.Points != o.CashPoints ||
		rec.AmountFen != o.CashAmountFen ||
		rec.CreditState != "CREDITED" ||
		rec.CreditEntryID == nil || *rec.CreditEntryID <= 0 {
		return true
	}
	dpEntry, ok := b.entriesByID[*rec.CreditEntryID]
	if ok {
		ownerID, allowed := b.scopedAccountOwner[dpEntry.AccountID]
		ok = allowed && ownerID == o.BuyerID
	}
	if !ok {
		if restricted(ctx) {
			out.Truncated = true
			return false
		}
		return true
	}
	if dpEntry.AccountID != rec.AccountID ||
		dpEntry.SourceType != model.SourceDirectPay ||
		dpEntry.SourceID != rec.ID ||
		dpEntry.Delta != o.CashPoints ||
		(redemptionLoaded && dpEntry.AccountID != redemptionEntry.AccountID) {
		return true
	}
	return false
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
