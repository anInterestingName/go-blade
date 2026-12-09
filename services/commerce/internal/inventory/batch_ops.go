package inventory

import (
	"context"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/catalog"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
)

const (
	maxBatchCardIDs = 200

	scopeActionDisableAvailable = "disable_available"
	scopeActionEnableDisabled   = "enable_disabled"
	scopeActionDeleteUnsold     = "delete_unsold"
	scopeActionDeleteDisabled   = "delete_disabled"

	failureCodeNotFound        = "NOT_FOUND"
	failureCodeSoldProtected   = "SOLD_PROTECTED"
	failureCodeAlreadyInStatus = "ALREADY_IN_STATUS"
)

func parseCardIDList(rawIDs []string, maxCount int) ([]snowflake.ID, []string, error) {
	if len(rawIDs) < 1 || len(rawIDs) > maxCount {
		return nil, nil, domain.Invalid()
	}
	ids := make([]snowflake.ID, 0, len(rawIDs))
	strIDs := make([]string, 0, len(rawIDs))
	seen := make(map[snowflake.ID]bool, len(rawIDs))
	for _, raw := range rawIDs {
		id, err := domain.ID(raw)
		if err != nil {
			return nil, nil, err
		}
		if seen[id] {
			return nil, nil, domain.Invalid()
		}
		seen[id] = true
		ids = append(ids, id)
		strIDs = append(strIDs, id.String())
	}
	return ids, strIDs, nil
}

func isCardSold(c model.Card) bool {
	return c.Status == model.CardSold || c.OrderItemID != nil
}

func sortedUniqueIDs(m map[snowflake.ID]bool) []snowflake.ID {
	out := make([]snowflake.ID, 0, len(m))
	for id := range m {
		out = append(out, id)
	}
	slices.Sort(out)
	return out
}

// lockCatalogForCards 按确定性顺序（product ID 升序 -> sku ID 升序）加锁相关商品与规格，防止并发死锁。
func lockCatalogForCards(ctx context.Context, tx *domain.Session, initCards []model.Card, extraSKUs ...snowflake.ID) (map[snowflake.ID]model.Product, map[snowflake.ID]model.SKU, error) {
	skuSet := make(map[snowflake.ID]bool, len(initCards)+len(extraSKUs))
	for _, c := range initCards {
		skuSet[c.SKUID] = true
	}
	for _, sid := range extraSKUs {
		if sid > 0 {
			skuSet[sid] = true
		}
	}
	if len(skuSet) == 0 {
		return map[snowflake.ID]model.Product{}, map[snowflake.ID]model.SKU{}, nil
	}
	skuIDs := sortedUniqueIDs(skuSet)

	var initSKUs []model.SKU
	if err := tx.Live("sku").Select("id, product_id").Where("id IN ?", skuIDs).Find(&initSKUs).Error; err != nil {
		return nil, nil, err
	}
	prodSet := make(map[snowflake.ID]bool, len(initSKUs))
	for _, s := range initSKUs {
		prodSet[s.ProductID] = true
	}
	prodIDs := sortedUniqueIDs(prodSet)
	prodMap := make(map[snowflake.ID]model.Product, len(prodIDs))
	if len(prodIDs) > 0 {
		var products []model.Product
		if err := domain.LockShare(domain.CatalogScope(ctx, tx.Live("product")).Where("id IN ?", prodIDs).Order("id ASC")).Find(&products).Error; err != nil {
			return nil, nil, err
		}
		for _, p := range products {
			if p.DeliveryType == model.DeliveryCard {
				prodMap[p.ID] = p
			}
		}
	}

	skuMap := make(map[snowflake.ID]model.SKU, len(skuIDs))
	var lockedSKUs []model.SKU
	if err := domain.LockShare(tx.Live("sku").Where("id IN ?", skuIDs).Order("id ASC")).Find(&lockedSKUs).Error; err != nil {
		return nil, nil, err
	}
	for _, sku := range lockedSKUs {
		if _, ok := prodMap[sku.ProductID]; ok {
			skuMap[sku.ID] = sku
		}
	}
	return prodMap, skuMap, nil
}

// BatchSetStatus 勾选批量停用或启用未售卡密（1~200条），自动跳过并汇报已售受保护记录。
func (i Service) BatchSetStatus(ctx context.Context, r *v1.BatchSetCardStatusRequest) (*v1.BatchCardOperationResult, error) {
	if r == nil || (r.Status != int32(model.CardAvailable) && r.Status != int32(model.CardDisabled)) {
		return nil, domain.Invalid()
	}
	ids, strIDs, err := parseCardIDList(r.Ids, maxBatchCardIDs)
	if err != nil {
		return nil, err
	}
	s, err := domain.Open(ctx, i.DB, i.Tenant)
	if err != nil {
		return nil, err
	}

	var res *v1.BatchCardOperationResult
	err = s.Transaction(ctx, func(tx *domain.Session) error {
		res = &v1.BatchCardOperationResult{
			SucceededIds: make([]string, 0, len(ids)),
			SkippedIds:   make([]string, 0),
			Failures:     make([]*v1.BatchCardFailure, 0),
		}
		var initCards []model.Card
		if e := domain.CatalogScope(ctx, tx.Live("card")).Select("id, sku_id").Where("id IN ?", ids).Find(&initCards).Error; e != nil {
			return e
		}
		_, skuMap, e := lockCatalogForCards(ctx, tx, initCards)
		if e != nil {
			return e
		}

		var lockedCards []model.Card
		if len(initCards) > 0 {
			if e := domain.Lock(domain.CatalogScope(ctx, tx.Live("card")).Where("id IN ?", ids).Order("id ASC")).Find(&lockedCards).Error; e != nil {
				return e
			}
		}
		cardByID := make(map[snowflake.ID]model.Card, len(lockedCards))
		for _, c := range lockedCards {
			cardByID[c.ID] = c
		}

		toUpdate := make([]snowflake.ID, 0, len(ids))
		toUpdateStr := make([]string, 0, len(ids))
		for idx, id := range ids {
			idStr := strIDs[idx]
			card, ok := cardByID[id]
			if !ok {
				res.FailedCount++
				res.Failures = append(res.Failures, &v1.BatchCardFailure{
					Id:      idStr,
					Code:    failureCodeNotFound,
					Message: "卡密不存在或无权操作",
				})
				continue
			}
			if _, ok := skuMap[card.SKUID]; !ok {
				res.FailedCount++
				res.Failures = append(res.Failures, &v1.BatchCardFailure{
					Id:      idStr,
					Code:    failureCodeNotFound,
					Message: "卡密不存在或无权操作",
				})
				continue
			}
			if isCardSold(card) {
				res.SkippedCount++
				res.SkippedSoldCount++
				res.SkippedIds = append(res.SkippedIds, idStr)
				res.Failures = append(res.Failures, &v1.BatchCardFailure{
					Id:      idStr,
					Code:    failureCodeSoldProtected,
					Message: "已售卡密受履约不可变保护，已跳过",
				})
				continue
			}
			if card.Status == int16(r.Status) {
				res.SkippedCount++
				res.SkippedIds = append(res.SkippedIds, idStr)
				res.Failures = append(res.Failures, &v1.BatchCardFailure{
					Id:      idStr,
					Code:    failureCodeAlreadyInStatus,
					Message: "卡密已处于目标状态",
				})
				continue
			}
			if card.Status != model.CardAvailable && card.Status != model.CardDisabled {
				res.FailedCount++
				res.Failures = append(res.Failures, &v1.BatchCardFailure{
					Id:      idStr,
					Code:    failureCodeSoldProtected,
					Message: "当前卡密状态不允许修改",
				})
				continue
			}
			toUpdate = append(toUpdate, id)
			toUpdateStr = append(toUpdateStr, idStr)
		}

		if len(toUpdate) > 0 {
			q := tx.Live("card").
				Where("id IN ? AND status IN (1, 3) AND status != ? AND order_item_id IS NULL", toUpdate, r.Status).
				Updates(tx.Updates(map[string]any{"status": r.Status}))
			if q.Error != nil {
				return q.Error
			}
			if q.RowsAffected != int64(len(toUpdate)) {
				return domain.Fail(xerr.CommerceConflict)
			}
			res.SucceededCount = int32(len(toUpdate))
			res.SucceededIds = append(res.SucceededIds, toUpdateStr...)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return res, nil
}

// BatchDelete 勾选批量逻辑删除未售卡密（1~200条）；若包含已售卡密或无权记录则整批拒绝。
func (i Service) BatchDelete(ctx context.Context, r *v1.BatchDeleteCardsRequest) (*v1.BatchCardOperationResult, error) {
	if r == nil {
		return nil, domain.Invalid()
	}
	ids, strIDs, err := parseCardIDList(r.Ids, maxBatchCardIDs)
	if err != nil {
		return nil, err
	}
	s, err := domain.Open(ctx, i.DB, i.Tenant)
	if err != nil {
		return nil, err
	}

	err = s.Transaction(ctx, func(tx *domain.Session) error {
		var initCards []model.Card
		if e := domain.CatalogScope(ctx, tx.Live("card")).Select("id, sku_id").Where("id IN ?", ids).Find(&initCards).Error; e != nil {
			return e
		}
		if len(initCards) != len(ids) {
			return domain.Fail(xerr.CommerceNotFound)
		}
		_, skuMap, e := lockCatalogForCards(ctx, tx, initCards)
		if e != nil {
			return e
		}

		var lockedCards []model.Card
		if e := domain.Lock(domain.CatalogScope(ctx, tx.Live("card")).Where("id IN ?", ids).Order("id ASC")).Find(&lockedCards).Error; e != nil {
			return e
		}
		if len(lockedCards) != len(ids) {
			return domain.Fail(xerr.CommerceNotFound)
		}
		for _, c := range lockedCards {
			if _, ok := skuMap[c.SKUID]; !ok {
				return domain.Fail(xerr.CommerceNotFound)
			}
			if isCardSold(c) {
				return domain.Fail(xerr.CommerceDeleteForbidden)
			}
			if c.Status != model.CardAvailable && c.Status != model.CardDisabled {
				return domain.Fail(xerr.CommerceDeleteForbidden)
			}
		}
		q := tx.Live("card").
			Where("id IN ? AND status IN (1, 3) AND order_item_id IS NULL", ids).
			Updates(tx.Updates(map[string]any{"is_deleted": 1}))
		if q.Error != nil {
			return q.Error
		}
		if q.RowsAffected != int64(len(ids)) {
			return domain.Fail(xerr.CommerceConflict)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &v1.BatchCardOperationResult{
		SucceededCount: int32(len(ids)),
		SucceededIds:   strIDs,
	}, nil
}

// BatchOperateByScope 按批次或规格范围整批停用、启用或清理未售/已停用卡密，自动跳过已售卡密。
func (i Service) BatchOperateByScope(ctx context.Context, r *v1.BatchOperateCardsByScopeRequest) (*v1.BatchCardOperationResult, error) {
	if r == nil || (r.BatchId == "") == (r.SkuId == "") {
		return nil, domain.Invalid()
	}
	switch r.Action {
	case scopeActionDisableAvailable, scopeActionEnableDisabled, scopeActionDeleteUnsold, scopeActionDeleteDisabled:
	default:
		return nil, domain.Invalid()
	}
	var batchID, skuID snowflake.ID
	var err error
	if r.BatchId != "" {
		batchID, err = domain.ID(r.BatchId)
		if err != nil {
			return nil, err
		}
	} else {
		skuID, err = domain.ID(r.SkuId)
		if err != nil {
			return nil, err
		}
	}
	s, err := domain.Open(ctx, i.DB, i.Tenant)
	if err != nil {
		return nil, err
	}

	var res *v1.BatchCardOperationResult
	err = s.Transaction(ctx, func(tx *domain.Session) error {
		res = &v1.BatchCardOperationResult{
			SucceededIds: make([]string, 0),
			SkippedIds:   make([]string, 0),
			Failures:     make([]*v1.BatchCardFailure, 0),
		}
		scopeCol := "sku_id"
		scopeVal := skuID
		if r.BatchId != "" {
			var batch model.CardBatch
			if e := domain.CatalogScope(ctx, tx.Live("card_batch")).Where("id = ?", batchID).Take(&batch).Error; e != nil {
				return e
			}
			skuID = batch.SKUID
			scopeCol = "batch_id"
			scopeVal = batchID
		}
		p, _, e := catalog.Parent(ctx, tx, skuID, true)
		if e != nil {
			return e
		}
		if p.DeliveryType != model.DeliveryCard {
			return domain.Invalid()
		}

		var cards []model.Card
		if e := domain.Lock(domain.CatalogScope(ctx, tx.Live("card")).Where(scopeCol+" = ?", scopeVal).Order("id ASC")).Find(&cards).Error; e != nil {
			return e
		}

		targetIDs := make([]snowflake.ID, 0, len(cards))
		targetStrs := make([]string, 0, len(cards))
		for _, c := range cards {
			idStr := c.ID.String()
			if isCardSold(c) {
				res.SkippedCount++
				res.SkippedSoldCount++
				res.SkippedIds = append(res.SkippedIds, idStr)
				continue
			}
			matched := false
			switch r.Action {
			case scopeActionDisableAvailable:
				matched = c.Status == model.CardAvailable
			case scopeActionEnableDisabled:
				matched = c.Status == model.CardDisabled
			case scopeActionDeleteUnsold:
				matched = c.Status == model.CardAvailable || c.Status == model.CardDisabled
			case scopeActionDeleteDisabled:
				matched = c.Status == model.CardDisabled
			}
			if !matched {
				res.SkippedCount++
				res.SkippedIds = append(res.SkippedIds, idStr)
				continue
			}
			targetIDs = append(targetIDs, c.ID)
			targetStrs = append(targetStrs, idStr)
		}

		for start := 0; start < len(targetIDs); start += queryChunkSize {
			end := min(start+queryChunkSize, len(targetIDs))
			chunk := targetIDs[start:end]
			var qWhere string
			var updates map[string]any
			switch r.Action {
			case scopeActionDisableAvailable:
				qWhere = "id IN ? AND status = 1 AND order_item_id IS NULL"
				updates = map[string]any{"status": model.CardDisabled}
			case scopeActionEnableDisabled:
				qWhere = "id IN ? AND status = 3 AND order_item_id IS NULL"
				updates = map[string]any{"status": model.CardAvailable}
			case scopeActionDeleteUnsold:
				qWhere = "id IN ? AND status IN (1, 3) AND order_item_id IS NULL"
				updates = map[string]any{"is_deleted": 1}
			case scopeActionDeleteDisabled:
				qWhere = "id IN ? AND status = 3 AND order_item_id IS NULL"
				updates = map[string]any{"is_deleted": 1}
			}
			q := tx.Live("card").Where(qWhere, chunk).Updates(tx.Updates(updates))
			if q.Error != nil {
				return q.Error
			}
			if q.RowsAffected != int64(len(chunk)) {
				return domain.Fail(xerr.CommerceConflict)
			}
		}
		res.SucceededCount = int32(len(targetIDs))
		res.SucceededIds = append(res.SucceededIds, targetStrs...)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return res, nil
}

// Transfer 将 1~200 条未售卡密在事务内按确定性锁序加锁、原密文解密验签、查重并以目标 AAD 重加密转移。
func (i Service) Transfer(ctx context.Context, r *v1.TransferCardsRequest) (*v1.BatchCardOperationResult, error) {
	if r == nil {
		return nil, domain.Invalid()
	}
	if i.Keys == nil {
		return nil, domain.Fail(xerr.CommerceKeyUnavailable)
	}
	ids, strIDs, err := parseCardIDList(r.Ids, maxBatchCardIDs)
	if err != nil {
		return nil, err
	}
	targetSKUID, err := domain.ID(r.TargetSkuId)
	if err != nil {
		return nil, err
	}
	sourceName := "跨规格转移"
	if strings.TrimSpace(r.SourceName) != "" {
		sourceName, err = normalizeSourceName(r.SourceName)
		if err != nil {
			return nil, err
		}
	} else if !utf8.ValidString(r.SourceName) || strings.IndexFunc(r.SourceName, unicode.IsControl) >= 0 {
		return nil, domain.Invalid()
	}

	s, err := domain.Open(ctx, i.DB, i.Tenant)
	if err != nil {
		return nil, err
	}

	var transferBatchID snowflake.ID
	err = s.Transaction(ctx, func(tx *domain.Session) error {
		var initTargetSKU model.SKU
		if e := tx.Live("sku").Select("id, product_id").Where("id = ?", targetSKUID).Take(&initTargetSKU).Error; e != nil {
			return e
		}
		var initCards []model.Card
		if e := domain.CatalogScope(ctx, tx.Live("card")).Select("id, sku_id").Where("id IN ?", ids).Find(&initCards).Error; e != nil {
			return e
		}
		if len(initCards) != len(ids) {
			return domain.Fail(xerr.CommerceNotFound)
		}

		prodMap, skuMap, e := lockCatalogForCards(ctx, tx, initCards, targetSKUID)
		if e != nil {
			return e
		}
		targetSKU, ok := skuMap[targetSKUID]
		if !ok {
			return domain.Fail(xerr.CommerceNotFound)
		}
		targetProduct, ok := prodMap[targetSKU.ProductID]
		if !ok || targetProduct.DeliveryType != model.DeliveryCard {
			return domain.Invalid()
		}

		var lockedCards []model.Card
		if e := domain.Lock(domain.CatalogScope(ctx, tx.Live("card")).Where("id IN ?", ids).Order("id ASC")).Find(&lockedCards).Error; e != nil {
			return e
		}
		if len(lockedCards) != len(ids) {
			return domain.Fail(xerr.CommerceNotFound)
		}

		cardByID := make(map[snowflake.ID]model.Card, len(lockedCards))
		for _, c := range lockedCards {
			cardByID[c.ID] = c
		}

		type reencryptedCard struct {
			card        model.Card
			reencrypted model.Card
		}
		prepared := make([]reencryptedCard, 0, len(ids))
		targetHashes := make([]string, 0, len(ids))
		seenHashes := make(map[string]bool, len(ids))

		for _, id := range ids {
			c := cardByID[id]
			srcSKU, ok := skuMap[c.SKUID]
			if !ok {
				return domain.Fail(xerr.CommerceNotFound)
			}
			srcProd, ok := prodMap[srcSKU.ProductID]
			if !ok || srcProd.DeliveryType != model.DeliveryCard {
				return domain.Invalid()
			}
			if isCardSold(c) {
				return domain.Fail(xerr.CommerceDeleteForbidden)
			}
			if c.Status != model.CardAvailable && c.Status != model.CardDisabled {
				return domain.Fail(xerr.CommerceConflict)
			}
			if c.SKUID == targetSKUID {
				return domain.Invalid()
			}

			plaintext, decErr := i.Keys.Decrypt(tx.Tenant, srcProd.ID, c)
			if decErr != nil {
				return decErr
			}
			reencrypted, encErr := i.Keys.Encrypt(tx.Tenant, targetProduct.ID, targetSKUID, plaintext)
			if encErr != nil {
				return encErr
			}
			if seenHashes[reencrypted.ContentHash] {
				return domain.Fail(xerr.CommerceConflict)
			}
			seenHashes[reencrypted.ContentHash] = true
			targetHashes = append(targetHashes, reencrypted.ContentHash)
			prepared = append(prepared, reencryptedCard{card: c, reencrypted: reencrypted})
		}

		for start := 0; start < len(targetHashes); start += queryChunkSize {
			end := min(start+queryChunkSize, len(targetHashes))
			var dupCount int64
			if e := tx.Live("card").Where("sku_id = ? AND content_hash IN ?", targetSKUID, targetHashes[start:end]).Count(&dupCount).Error; e != nil {
				return e
			}
			if dupCount > 0 {
				return domain.Fail(xerr.CommerceConflict)
			}
		}

		transferBatchID = snowflake.NextID()
		batch := model.CardBatch{
			ID:            transferBatchID,
			SKUID:         targetSKUID,
			RequestID:     "transfer_" + transferBatchID.String(),
			SourceName:    sourceName,
			ContentDigest: i.Keys.DigestWithOptions(tx.Tenant, targetSKUID, sourceName, false, false, targetHashes),
			CardCount:     int32(len(prepared)),
		}
		if e := tx.Insert(ctx, &batch); e != nil {
			return e
		}

		for _, item := range prepared {
			q := tx.Live("card").
				Where("id = ? AND sku_id = ? AND status = ? AND order_item_id IS NULL", item.card.ID, item.card.SKUID, item.card.Status).
				Updates(tx.Updates(map[string]any{
					"sku_id":       targetSKUID,
					"batch_id":     transferBatchID,
					"ciphertext":   item.reencrypted.Ciphertext,
					"key_version":  item.reencrypted.KeyVersion,
					"content_hash": item.reencrypted.ContentHash,
				}))
			if q.Error != nil {
				return q.Error
			}
			if q.RowsAffected != 1 {
				return domain.Fail(xerr.CommerceConflict)
			}
		}
		return nil
	})
	if domain.Duplicate(err) {
		err = domain.Fail(xerr.CommerceConflict)
	}
	if err != nil {
		return nil, err
	}
	return &v1.BatchCardOperationResult{
		SucceededCount:  int32(len(ids)),
		SucceededIds:    strIDs,
		TransferBatchId: transferBatchID.String(),
		TargetSkuId:     targetSKUID.String(),
		SourceName:      sourceName,
	}, nil
}
