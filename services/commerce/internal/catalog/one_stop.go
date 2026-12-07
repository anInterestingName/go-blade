// Package catalog 编排一站式商品保存和草稿复制。
package catalog

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/persistence"
	"gorm.io/gorm"
)

var codeSeparators = regexp.MustCompile(`[^a-z0-9]+`)

// InitialInventory 写入由调用者持有商品及规格锁的首批卡密。
type InitialInventory interface {
	// ImportInitial 将库存写入当前商城事务。
	ImportInitial(context.Context, *domain.Session, snowflake.ID, snowflake.ID, []string) error
}

type parsedOneStopSKU struct {
	id                   snowflake.ID
	lockVersion          string
	code                 string
	name                 string
	pointsPrice          int64
	status               int16
	sort                 int32
	providerCode         string
	entitlementVersionID string
	attachID             *snowflake.ID
	coverAttachID        *snowflake.ID
	initialCards         []string
	delivery             validatedSKUDelivery
}

type parsedSKURemoval struct {
	id          snowflake.ID
	lockVersion int64
}

// SaveProductOneStop 校验外部绑定后，在一个事务中维护商品、单/多规格和首批库存。
func (c Service) SaveProductOneStop(ctx context.Context, r *v1.SaveProductOneStopRequest, inventory InitialInventory, authorizePublish func(context.Context) error) (*v1.MutationResult, error) {
	if r == nil {
		return nil, domain.Invalid()
	}
	if len(r.Skus) == 0 && len(r.RemovedSkus) == 0 {
		return c.saveProductOneStopSingle(ctx, r, inventory, authorizePublish)
	}
	return c.saveProductOneStopMulti(ctx, r, inventory, authorizePublish)
}

func (c Service) saveProductOneStopSingle(ctx context.Context, r *v1.SaveProductOneStopRequest, inventory InitialInventory, authorizePublish func(context.Context) error) (*v1.MutationResult, error) {
	if (r.Code != "" && !codePattern.MatchString(r.Code)) ||
		(r.SkuName != "" && !textOK(r.SkuName, 200)) ||
		(r.DeliveryType != model.DeliveryCard && len(r.InitialCards) != 0) ||
		(r.DeliveryType != model.DeliveryFile && r.AttachId != "") ||
		(r.DeliveryType != model.DeliveryService && (r.ProviderCode != "" || r.EntitlementVersionId != "")) {
		return nil, domain.Invalid()
	}
	fields, err := productFields(ctx, &v1.SaveProductRequest{
		CategoryId: r.CategoryId, Code: r.Code, Name: r.Name, DeliveryType: r.DeliveryType,
		Description: r.Description, CoverAttachId: r.CoverAttachId, Sort: r.Sort, UsageButtonText: r.UsageButtonText,
		RedeemUrl: r.RedeemUrl, UsageGuide: r.UsageGuide, Highlights: r.Highlights, NoticeMode: r.NoticeMode, ExchangeNotice: r.ExchangeNotice,
		Refundable: r.Refundable, CardFormat: r.CardFormat,
	})
	if err != nil {
		return nil, err
	}
	price, err := domain.ParsePositive(r.PointsPrice)
	if err != nil {
		return nil, err
	}
	if len(r.InitialCards) != 0 && inventory == nil {
		return nil, domain.Fail(xerr.CommerceKeyUnavailable)
	}
	session, err := domain.Open(ctx, c.DB, c.Tenant)
	if err != nil {
		return nil, err
	}
	before, err := oneStopProduct(ctx, session, r.Id, r.LockVersion, fields, false)
	if err != nil {
		return nil, err
	}
	var category model.Category
	if err := domain.CatalogScope(ctx, session.Live("category")).Where("id = ? AND status = 1", fields.CategoryID).Take(&category).Error; err != nil {
		return nil, err
	}
	beforeSKU, err := oneStopSKU(ctx, session, before.ID, false)
	if err != nil {
		return nil, err
	}
	if r.Publish || (before.ID != 0 && before.Status != model.ProductDraft) {
		if authorizePublish == nil {
			return nil, domain.Fail(xerr.CommerceScopeUnavailable)
		}
		if err := authorizePublish(ctx); err != nil {
			return nil, err
		}
	}
	if err := c.validateProductCover(ctx, fields.CoverAttachID); err != nil {
		return nil, err
	}
	serviceBinding, file, err := c.prepareOneStopBindings(ctx, session, beforeSKU, r)
	if err != nil {
		return nil, err
	}
	fields.Status = model.ProductDraft
	if r.Publish {
		fields.Status = model.ProductPublished
	}
	var result *v1.MutationResult
	err = withProductCode(ctx, session, before.ID == 0 && fields.Code == "", fields, func(tx *domain.Session, base model.Product) error {
		p, err := oneStopProduct(ctx, tx, r.Id, r.LockVersion, base, true)
		if err != nil {
			return err
		}
		sku, err := oneStopSKU(ctx, tx, p.ID, true)
		if err != nil {
			return err
		}
		if sku.ID != beforeSKU.ID || sku.LockVersion != beforeSKU.LockVersion || sku.SaleRevision != beforeSKU.SaleRevision {
			return domain.Fail(xerr.CommerceConflict)
		}
		p, err = saveOneStopProduct(ctx, tx, p, base)
		if err != nil {
			return err
		}
		sku, err = saveDefaultSKU(ctx, tx, p.ID, sku, price, r.SkuName)
		if err != nil {
			return err
		}
		if err := saveServiceBinding(ctx, tx, sku.ID, serviceBinding); err != nil {
			return err
		}
		if err := saveProductAsset(ctx, tx, sku.ID, file); err != nil {
			return err
		}
		if len(r.InitialCards) != 0 {
			if err := inventory.ImportInitial(ctx, tx, p.ID, sku.ID, r.InitialCards); err != nil {
				return err
			}
		}
		result = mutation(p.ID, p.LockVersion, sku.SaleRevision)
		return nil
	})
	return result, err
}

func (c Service) saveProductOneStopMulti(ctx context.Context, r *v1.SaveProductOneStopRequest, inventory InitialInventory, authorizePublish func(context.Context) error) (*v1.MutationResult, error) {
	if len(r.Skus) == 0 || len(r.Skus) > 100 ||
		r.PointsPrice != "" || r.ProviderCode != "" || r.EntitlementVersionId != "" || r.AttachId != "" || len(r.InitialCards) != 0 || r.SkuName != "" ||
		(r.Code != "" && !codePattern.MatchString(r.Code)) ||
		(r.Id == "" && len(r.RemovedSkus) > 0) {
		return nil, domain.Invalid()
	}
	fields, err := productFields(ctx, &v1.SaveProductRequest{
		CategoryId: r.CategoryId, Code: r.Code, Name: r.Name, DeliveryType: r.DeliveryType,
		Description: r.Description, CoverAttachId: r.CoverAttachId, Sort: r.Sort, UsageButtonText: r.UsageButtonText,
		RedeemUrl: r.RedeemUrl, UsageGuide: r.UsageGuide, Highlights: r.Highlights, NoticeMode: r.NoticeMode, ExchangeNotice: r.ExchangeNotice,
		Refundable: r.Refundable, CardFormat: r.CardFormat,
	})
	if err != nil {
		return nil, err
	}

	parsedSKUs := make([]parsedOneStopSKU, 0, len(r.Skus))
	seenCodes := make(map[string]bool, len(r.Skus))
	seenSKUIDs := make(map[snowflake.ID]bool, len(r.Skus))
	newSKUCount := 0
	needsInventory := false
	for _, item := range r.Skus {
		if item == nil || !textOK(item.Name, 200) || item.Sort < 0 {
			return nil, domain.Invalid()
		}
		price, err := domain.ParsePositive(item.PointsPrice)
		if err != nil {
			return nil, err
		}
		status := item.Status
		if status == 0 {
			status = int32(model.SKUEnabled)
		}
		if status != int32(model.SKUEnabled) && status != int32(model.SKUDisabled) {
			return nil, domain.Invalid()
		}
		if item.Code != "" {
			if !codePattern.MatchString(item.Code) || seenCodes[item.Code] {
				return nil, domain.Invalid()
			}
			seenCodes[item.Code] = true
		}
		if fields.DeliveryType != model.DeliveryCard && len(item.InitialCards) != 0 {
			return nil, domain.Invalid()
		}
		if fields.DeliveryType != model.DeliveryFile && item.AttachId != "" {
			return nil, domain.Invalid()
		}
		if fields.DeliveryType != model.DeliveryService && (item.ProviderCode != "" || item.EntitlementVersionId != "") {
			return nil, domain.Invalid()
		}
		if fields.DeliveryType == model.DeliveryService && ((item.ProviderCode == "") != (item.EntitlementVersionId == "")) {
			return nil, domain.Invalid()
		}
		if fields.DeliveryType == model.DeliveryCard && len(item.InitialCards) > 5000 {
			return nil, domain.Fail(xerr.CommerceImportInvalid)
		}
		if len(item.InitialCards) != 0 {
			needsInventory = true
		}
		var attachID *snowflake.ID
		if fields.DeliveryType == model.DeliveryFile && item.AttachId != "" {
			aid, err := domain.ID(item.AttachId)
			if err != nil {
				return nil, err
			}
			attachID = &aid
		}
		coverID, err := domain.OptionalID(item.GetCoverAttachId())
		if err != nil {
			return nil, err
		}
		var skuID snowflake.ID
		if item.Id != "" {
			if r.Id == "" {
				return nil, domain.Invalid()
			}
			id, err := domain.ID(item.Id)
			if err != nil {
				return nil, err
			}
			if seenSKUIDs[id] {
				return nil, domain.Invalid()
			}
			if _, err := version(item.LockVersion); err != nil {
				return nil, err
			}
			seenSKUIDs[id] = true
			skuID = id
		} else {
			if item.LockVersion != "" {
				return nil, domain.Invalid()
			}
			newSKUCount++
		}
		skuDelivery, err := validateSKUDeliveryFields(fields.DeliveryType, skuDeliveryInput{
			usageButtonText: item.UsageButtonText,
			redeemURL:       item.RedeemUrl,
			usageGuideMode:  item.UsageGuideMode,
			usageGuide:      item.UsageGuide,
			noticeMode:      item.NoticeMode,
			exchangeNotice:  item.ExchangeNotice,
			cardFormatMode:  item.CardFormatMode,
			cardFormat:      item.CardFormat,
		})
		if err != nil {
			return nil, err
		}
		parsedSKUs = append(parsedSKUs, parsedOneStopSKU{
			id:                   skuID,
			lockVersion:          item.LockVersion,
			code:                 item.Code,
			name:                 strings.TrimSpace(item.Name),
			pointsPrice:          price,
			status:               int16(status),
			sort:                 item.Sort,
			providerCode:         item.ProviderCode,
			entitlementVersionID: item.EntitlementVersionId,
			attachID:             attachID,
			coverAttachID:        coverID,
			initialCards:         item.InitialCards,
			delivery:             skuDelivery,
		})
	}
	if needsInventory && inventory == nil {
		return nil, domain.Fail(xerr.CommerceKeyUnavailable)
	}

	parsedRemovals := make([]parsedSKURemoval, 0, len(r.RemovedSkus))
	removedIDs := make(map[snowflake.ID]bool, len(r.RemovedSkus))
	for _, rem := range r.RemovedSkus {
		if rem == nil {
			return nil, domain.Invalid()
		}
		id, err := domain.ID(rem.Id)
		if err != nil {
			return nil, err
		}
		ver, err := version(rem.LockVersion)
		if err != nil {
			return nil, err
		}
		if seenSKUIDs[id] || removedIDs[id] {
			return nil, domain.Invalid()
		}
		removedIDs[id] = true
		parsedRemovals = append(parsedRemovals, parsedSKURemoval{id: id, lockVersion: ver})
	}
	slices.SortFunc(parsedRemovals, func(a, b parsedSKURemoval) int {
		return cmp.Compare(a.id, b.id)
	})

	session, err := domain.Open(ctx, c.DB, c.Tenant)
	if err != nil {
		return nil, err
	}
	before, err := oneStopProduct(ctx, session, r.Id, r.LockVersion, fields, false)
	if err != nil {
		return nil, err
	}
	var category model.Category
	if err := domain.CatalogScope(ctx, session.Live("category")).Where("id = ? AND status = 1", fields.CategoryID).Take(&category).Error; err != nil {
		return nil, err
	}
	if r.Publish || (before.ID != 0 && before.Status != model.ProductDraft) {
		if authorizePublish == nil {
			return nil, domain.Fail(xerr.CommerceScopeUnavailable)
		}
		if err := authorizePublish(ctx); err != nil {
			return nil, err
		}
	}

	var beforeSKUs []model.SKU
	beforeByID := make(map[snowflake.ID]model.SKU)
	beforeBindings := make(map[snowflake.ID]model.ServiceBinding)
	beforeAssets := make(map[snowflake.ID]model.ProductAsset)
	if before.ID != 0 {
		if err := session.Live("sku").Where("product_id = ?", before.ID).Order("id ASC").Find(&beforeSKUs).Error; err != nil {
			return nil, err
		}
		beforeIDs := make([]snowflake.ID, 0, len(beforeSKUs))
		for _, sku := range beforeSKUs {
			beforeByID[sku.ID] = sku
			beforeIDs = append(beforeIDs, sku.ID)
		}
		for _, item := range parsedSKUs {
			if item.id == 0 {
				continue
			}
			existing, ok := beforeByID[item.id]
			if !ok {
				return nil, domain.Fail(xerr.CommerceConflict)
			}
			if err := checkCAS(existing.LockVersion, item.lockVersion); err != nil {
				return nil, err
			}
			if item.code != "" && item.code != existing.Code {
				return nil, domain.Invalid()
			}
			if existing.SaleRevision == math.MaxInt64 {
				return nil, domain.Fail(xerr.CommerceArithmeticInvalid)
			}
		}
		for _, rem := range parsedRemovals {
			existing, ok := beforeByID[rem.id]
			if !ok {
				return nil, domain.Fail(xerr.CommerceConflict)
			}
			if existing.LockVersion != rem.lockVersion || rem.lockVersion == math.MaxInt64 {
				return nil, domain.Fail(xerr.CommerceConflict)
			}
		}
		if len(beforeSKUs)-len(parsedRemovals)+newSKUCount > 100 {
			return nil, domain.Invalid()
		}
		if len(beforeIDs) > 0 {
			switch fields.DeliveryType {
			case model.DeliveryService:
				var bindings []model.ServiceBinding
				if err := session.Table("service_binding").Where("sku_id IN ?", beforeIDs).Find(&bindings).Error; err != nil {
					return nil, err
				}
				for _, b := range bindings {
					beforeBindings[b.SKUID] = b
				}
			case model.DeliveryFile:
				var assets []model.ProductAsset
				if err := session.Table("product_asset").Where("sku_id IN ?", beforeIDs).Order("version DESC, id DESC").Find(&assets).Error; err != nil {
					return nil, err
				}
				for _, a := range assets {
					if _, exists := beforeAssets[a.SKUID]; !exists {
						beforeAssets[a.SKUID] = a
					}
				}
			}
		}
	}

	if r.Publish {
		enabledCount := 0
		for _, item := range parsedSKUs {
			if item.status == model.SKUEnabled {
				enabledCount++
			}
		}
		for _, u := range beforeSKUs {
			if !seenSKUIDs[u.ID] && !removedIDs[u.ID] && u.Status == model.SKUEnabled {
				enabledCount++
			}
		}
		if enabledCount == 0 {
			return nil, domain.Fail(xerr.CommerceNotSaleable)
		}
	}

	coverIDs := make([]*snowflake.ID, 0, 1+len(parsedSKUs))
	coverIDs = append(coverIDs, fields.CoverAttachID)
	for _, item := range parsedSKUs {
		coverIDs = append(coverIDs, item.coverAttachID)
	}
	if err := validateUniqueProductCovers(ctx, c, coverIDs...); err != nil {
		return nil, err
	}

	preparedBindings := make([]*model.ServiceBinding, len(parsedSKUs))
	preparedFiles := make([]*model.ProductAsset, len(parsedSKUs))
	expectedFileAssets := make(map[snowflake.ID]snowflake.ID)
	expectedServiceSKUs := make(map[snowflake.ID]int64)

	for i, item := range parsedSKUs {
		sale := r.Publish && item.status == model.SKUEnabled
		switch fields.DeliveryType {
		case model.DeliveryService:
			provider, ver := item.providerCode, item.entitlementVersionID
			if provider == "" && ver == "" && item.id != 0 {
				if b, ok := beforeBindings[item.id]; ok {
					provider, ver = b.ProviderCode, b.VersionID
				}
			}
			if provider == "" && ver == "" {
				if sale {
					return nil, domain.Fail(xerr.CommerceNotSaleable)
				}
			} else {
				binding, err := c.prepareBinding(ctx, fields.DeliveryType, provider, ver, sale)
				if err != nil {
					return nil, err
				}
				preparedBindings[i] = binding
			}
		case model.DeliveryFile:
			if item.attachID != nil {
				if c.Files == nil {
					return nil, domain.Fail(xerr.CommerceFileUnavailable)
				}
				file, err := c.Files.PrepareFile(ctx, *item.attachID)
				if err != nil {
					return nil, err
				}
				preparedFiles[i] = file
			} else if sale {
				if item.id == 0 || c.Files == nil {
					return nil, domain.Fail(xerr.CommerceFileUnavailable)
				}
				a, ok := beforeAssets[item.id]
				if !ok {
					return nil, domain.Fail(xerr.CommerceFileUnavailable)
				}
				if err := c.Files.ValidateBinding(ctx, a); err != nil {
					return nil, err
				}
				expectedFileAssets[item.id] = a.ID
			}
		}
	}

	if r.Publish {
		for _, u := range beforeSKUs {
			if seenSKUIDs[u.ID] || removedIDs[u.ID] || u.Status != model.SKUEnabled {
				continue
			}
			switch fields.DeliveryType {
			case model.DeliveryService:
				b, ok := beforeBindings[u.ID]
				if !ok {
					return nil, domain.Fail(xerr.CommerceNotSaleable)
				}
				if err := c.Providers.RequireSales(ctx, b.ProviderCode); err != nil {
					return nil, err
				}
				if _, err := c.Providers.VerifyVersion(ctx, b.ProviderCode, b.VersionID); err != nil {
					return nil, err
				}
				expectedServiceSKUs[u.ID] = u.SaleRevision
			case model.DeliveryFile:
				if c.Files == nil {
					return nil, domain.Fail(xerr.CommerceFileUnavailable)
				}
				a, ok := beforeAssets[u.ID]
				if !ok {
					return nil, domain.Fail(xerr.CommerceFileUnavailable)
				}
				if err := c.Files.ValidateBinding(ctx, a); err != nil {
					return nil, err
				}
				expectedFileAssets[u.ID] = a.ID
			}
		}
	}

	fields.Status = model.ProductDraft
	if r.Publish {
		fields.Status = model.ProductPublished
	}
	var result *v1.MutationResult
	err = withProductCode(ctx, session, before.ID == 0 && fields.Code == "", fields, func(tx *domain.Session, base model.Product) error {
		p, err := oneStopProduct(ctx, tx, r.Id, r.LockVersion, base, true)
		if err != nil {
			return err
		}
		liveByID := make(map[snowflake.ID]model.SKU)
		usedCodes := make(map[string]bool, len(beforeSKUs)+len(parsedSKUs))
		for _, item := range parsedSKUs {
			if item.code != "" {
				usedCodes[item.code] = true
			}
		}
		if p.ID != 0 {
			var lockedSKUs []model.SKU
			if err := domain.Lock(tx.Live("sku").Where("product_id = ?", p.ID).Order("id ASC")).Find(&lockedSKUs).Error; err != nil {
				return err
			}
			for _, sku := range lockedSKUs {
				liveByID[sku.ID] = sku
				usedCodes[sku.Code] = true
			}
			if len(lockedSKUs) != len(beforeByID) {
				return domain.Fail(xerr.CommerceConflict)
			}
			for _, sku := range lockedSKUs {
				if _, ok := beforeByID[sku.ID]; !ok {
					return domain.Fail(xerr.CommerceConflict)
				}
			}
			if len(lockedSKUs)-len(parsedRemovals)+newSKUCount > 100 {
				return domain.Invalid()
			}
			for _, item := range parsedSKUs {
				if item.id == 0 {
					continue
				}
				existing, ok := liveByID[item.id]
				if !ok {
					return domain.Fail(xerr.CommerceConflict)
				}
				if err := checkCAS(existing.LockVersion, item.lockVersion); err != nil {
					return err
				}
				if item.code != "" && item.code != existing.Code {
					return domain.Invalid()
				}
				if existing.SaleRevision == math.MaxInt64 {
					return domain.Fail(xerr.CommerceArithmeticInvalid)
				}
				if beforeRow, had := beforeByID[item.id]; !had || existing.LockVersion != beforeRow.LockVersion || existing.SaleRevision != beforeRow.SaleRevision {
					return domain.Fail(xerr.CommerceConflict)
				}
			}
			for _, rem := range parsedRemovals {
				existing, ok := liveByID[rem.id]
				if !ok {
					return domain.Fail(xerr.CommerceConflict)
				}
				if existing.LockVersion != rem.lockVersion || rem.lockVersion == math.MaxInt64 {
					return domain.Fail(xerr.CommerceConflict)
				}
			}
			for skuID, expectedRev := range expectedServiceSKUs {
				locked, ok := liveByID[skuID]
				if !ok || locked.SaleRevision != expectedRev {
					return domain.Fail(xerr.CommerceSaleChanged)
				}
			}
		}

		p, err = saveOneStopProduct(ctx, tx, p, base)
		if err != nil {
			return err
		}
		store := persistence.New(tx.DB, tx.Tenant)
		for _, rem := range parsedRemovals {
			if err := store.DeleteCatalog(ctx, &model.SKU{ID: rem.id, TenantID: tx.Tenant, LockVersion: rem.lockVersion}); err != nil {
				if errors.Is(err, persistence.ErrReference) {
					return domain.Fail(xerr.CommerceDeleteForbidden)
				}
				return err
			}
		}

		handledSKUIDs := make(map[snowflake.ID]bool, len(parsedSKUs))
		for i, item := range parsedSKUs {
			var row model.SKU
			if item.id != 0 {
				row = liveByID[item.id]
				row.Name = item.name
				row.PointsPrice = item.pointsPrice
				row.Status = item.status
				row.Sort = item.sort
				row.CoverAttachID = item.coverAttachID
				row.UsageButtonText = item.delivery.usageButtonText
				row.RedeemURL = item.delivery.redeemURL
				row.UsageGuideMode = item.delivery.usageGuideMode
				row.UsageGuide = item.delivery.usageGuide
				row.NoticeMode = item.delivery.noticeMode
				row.ExchangeNotice = item.delivery.exchangeNotice
				row.CardFormatMode = item.delivery.cardFormatMode
				row.CardFormatJSON = item.delivery.cardFormatJSON
				if err := store.UpdateCatalog(ctx, &row); err != nil {
					return err
				}
			} else {
				skuCode := item.code
				if skuCode != "" {
					var dup int64
					if err := tx.Table("sku").Where("code = ?", skuCode).Limit(1).Count(&dup).Error; err != nil {
						return err
					}
					if dup > 0 {
						return domain.Fail(xerr.CommerceCodeDuplicate)
					}
				} else {
					skuCode, err = nextUniqueSKUCode(tx, p.ID, i+1, usedCodes)
					if err != nil {
						return err
					}
				}
				row = model.SKU{
					ProductID:       p.ID,
					Code:            skuCode,
					Name:            item.name,
					PointsPrice:     item.pointsPrice,
					Sort:            item.sort,
					CoverAttachID:   item.coverAttachID,
					UsageButtonText: item.delivery.usageButtonText,
					RedeemURL:       item.delivery.redeemURL,
					UsageGuideMode:  item.delivery.usageGuideMode,
					UsageGuide:      item.delivery.usageGuide,
					NoticeMode:      item.delivery.noticeMode,
					ExchangeNotice:  item.delivery.exchangeNotice,
					CardFormatMode:  item.delivery.cardFormatMode,
					CardFormatJSON:  item.delivery.cardFormatJSON,
				}
				if err := tx.Insert(ctx, &row); err != nil {
					return err
				}
				if item.status == model.SKUDisabled {
					q := tx.Live("sku").Where("id = ?", row.ID).Updates(tx.Updates(map[string]any{"status": model.SKUDisabled}))
					if q.Error != nil {
						return q.Error
					}
					if q.RowsAffected != 1 {
						return domain.Fail(xerr.CommerceConflict)
					}
				}
			}
			handledSKUIDs[row.ID] = true
			if err := saveServiceBinding(ctx, tx, row.ID, preparedBindings[i]); err != nil {
				return err
			}
			if err := saveProductAsset(ctx, tx, row.ID, preparedFiles[i]); err != nil {
				return err
			}
			if len(item.initialCards) != 0 {
				if err := inventory.ImportInitial(ctx, tx, p.ID, row.ID, item.initialCards); err != nil {
					return err
				}
			}
		}

		if r.Publish {
			var cat model.Category
			if err := domain.Lock(tx.Live("category").Where("id = ? AND status = 1", p.CategoryID)).Take(&cat).Error; err != nil {
				if errors.Is(err, gorm.ErrRecordNotFound) {
					return domain.Fail(xerr.CommerceNotSaleable)
				}
				return err
			}
			var activeSKUs []model.SKU
			if err := domain.Lock(tx.Live("sku").Where("product_id = ? AND status = 1", p.ID).Order("id ASC")).Find(&activeSKUs).Error; err != nil {
				return err
			}
			if len(activeSKUs) == 0 {
				return domain.Fail(xerr.CommerceNotSaleable)
			}
			for _, activeSKU := range activeSKUs {
				switch p.DeliveryType {
				case model.DeliveryService:
					if _, err := serviceBinding(tx, activeSKU.ID); err != nil {
						if errors.Is(err, gorm.ErrRecordNotFound) {
							return domain.Fail(xerr.CommerceNotSaleable)
						}
						return err
					}
					if !handledSKUIDs[activeSKU.ID] {
						expectedRev, ok := expectedServiceSKUs[activeSKU.ID]
						if !ok || activeSKU.SaleRevision != expectedRev {
							return domain.Fail(xerr.CommerceSaleChanged)
						}
					}
				case model.DeliveryFile:
					a, err := latestProductAsset(tx, activeSKU.ID)
					if err != nil {
						if errors.Is(err, gorm.ErrRecordNotFound) {
							return domain.Fail(xerr.CommerceFileUnavailable)
						}
						return err
					}
					expectedID, ok := expectedFileAssets[activeSKU.ID]
					if (!handledSKUIDs[activeSKU.ID] && !ok) || (ok && a.ID != expectedID) {
						return domain.Fail(xerr.CommerceFileUnavailable)
					}
				}
			}
		}

		if err := BumpSKUs(ctx, tx, p.ID); err != nil {
			return err
		}
		var firstSKU model.SKU
		if err := tx.Live("sku").Where("product_id = ?", p.ID).Order("sort ASC, id ASC").Take(&firstSKU).Error; err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		result = mutation(p.ID, p.LockVersion, firstSKU.SaleRevision)
		return nil
	})
	return result, err
}

func cloneOptionalID(id *snowflake.ID) *snowflake.ID {
	if id == nil || *id <= 0 {
		return nil
	}
	v := *id
	return &v
}

// validateUniqueProductCovers 在事务外对商品与规格涉及的非空封面附件 ID 去重校验归属与合法性。
func validateUniqueProductCovers(ctx context.Context, c Service, ids ...*snowflake.ID) error {
	seen := make(map[snowflake.ID]struct{}, len(ids))
	for _, id := range ids {
		if id == nil || *id <= 0 {
			continue
		}
		if _, ok := seen[*id]; ok {
			continue
		}
		seen[*id] = struct{}{}
		if err := c.validateProductCover(ctx, id); err != nil {
			return err
		}
	}
	return nil
}

func nextUniqueSKUCode(tx *domain.Session, productID snowflake.ID, seq int, used map[string]bool) (string, error) {
	candidate := fmt.Sprintf("sku-%s-%d", productID.String(), seq)
	for attempt := 0; attempt < 8; attempt++ {
		if attempt > 0 {
			candidate = "sku-" + productID.String() + "-" + strconv.FormatInt(snowflake.NextID().Int64(), 36)
		}
		if used[candidate] {
			continue
		}
		var dup int64
		if err := tx.Table("sku").Where("code = ?", candidate).Limit(1).Count(&dup).Error; err != nil {
			return "", err
		}
		if dup == 0 {
			used[candidate] = true
			return candidate, nil
		}
	}
	return "", domain.Fail(xerr.CommerceCodeDuplicate)
}

func oneStopProduct(ctx context.Context, tx *domain.Session, rawID, version string, fields model.Product, lock bool) (model.Product, error) {
	var row model.Product
	if rawID == "" {
		if version != "" {
			return row, domain.Invalid()
		}
		if !domain.AllowsCreate(ctx, tx.Actor.DeptID, tx.Actor.UserID) {
			return row, domain.Fail(xerr.CommerceScopeUnavailable)
		}
		return row, nil
	}
	id, err := domain.ID(rawID)
	if err != nil {
		return row, err
	}
	q := domain.CatalogScope(ctx, tx.Live("product")).Where("id = ?", id)
	if lock {
		q = domain.Lock(q)
	}
	if err := q.Take(&row).Error; err != nil {
		return row, err
	}
	if err := checkCAS(row.LockVersion, version); err != nil {
		return row, err
	}
	if row.DeliveryType != fields.DeliveryType || (fields.Code != "" && row.Code != fields.Code) {
		return row, domain.Invalid()
	}
	return row, nil
}

func oneStopSKU(ctx context.Context, tx *domain.Session, productID snowflake.ID, lock bool) (model.SKU, error) {
	if productID == 0 {
		return model.SKU{}, nil
	}
	q := tx.Live("sku").Where("product_id = ?", productID).Order("id").Limit(2)
	if lock {
		q = domain.Lock(q)
	}
	var rows []model.SKU
	if err := q.Find(&rows).Error; err != nil {
		return model.SKU{}, err
	}
	if len(rows) > 1 {
		return model.SKU{}, domain.Fail(xerr.CommerceMultipleSKUs)
	}
	if len(rows) == 0 {
		return model.SKU{}, nil
	}
	var sku model.SKU
	err := domain.CatalogScope(ctx, tx.Live("sku")).Where("id = ? AND product_id = ?", rows[0].ID, productID).Take(&sku).Error
	return sku, err
}

func (c Service) prepareOneStopBindings(ctx context.Context, session *domain.Session, sku model.SKU, r *v1.SaveProductOneStopRequest) (*model.ServiceBinding, *model.ProductAsset, error) {
	switch r.DeliveryType {
	case model.DeliveryService:
		provider, version := r.ProviderCode, r.EntitlementVersionId
		if provider == "" && version == "" && sku.ID != 0 {
			binding, err := serviceBinding(session, sku.ID)
			if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
				return nil, nil, err
			}
			if err == nil {
				provider, version = binding.ProviderCode, binding.VersionID
			}
		}
		if provider == "" && version == "" && !r.Publish {
			return nil, nil, nil
		}
		binding, err := c.prepareBinding(ctx, r.DeliveryType, provider, version, r.Publish)
		return binding, nil, err
	case model.DeliveryFile:
		if r.AttachId != "" {
			id, err := domain.ID(r.AttachId)
			if err != nil {
				return nil, nil, err
			}
			if c.Files == nil {
				return nil, nil, domain.Fail(xerr.CommerceFileUnavailable)
			}
			file, err := c.Files.PrepareFile(ctx, id)
			return nil, file, err
		}
		if r.Publish {
			file, err := latestProductAsset(session, sku.ID)
			if errors.Is(err, gorm.ErrRecordNotFound) || c.Files == nil {
				return nil, nil, domain.Fail(xerr.CommerceFileUnavailable)
			}
			if err != nil {
				return nil, nil, err
			}
			return nil, nil, c.Files.ValidateBinding(ctx, *file)
		}
	}
	return nil, nil, nil
}

func withProductCode(ctx context.Context, session *domain.Session, auto bool, fields model.Product, write func(*domain.Session, model.Product) error) error {
	if auto {
		label := strings.Trim(codeSeparators.ReplaceAllString(strings.ToLower(fields.Name), "-"), "-")
		fields.Code = strings.ToLower(fields.DeliveryType)
		if label != "" {
			fields.Code += "-" + strings.TrimRight(label[:min(len(label), 40)], "-")
		}
	}
	const attempts = 4
	for attempt := 0; attempt < attempts; attempt++ {
		candidate := fields
		if auto && attempt > 0 {
			candidate.Code += "-" + strconv.FormatInt(snowflake.NextID().Int64(), 36)
		}
		err := session.Transaction(ctx, func(tx *domain.Session) error { return write(tx, candidate) })
		if !domain.Duplicate(err) {
			return err
		}
		if !auto {
			break
		}
	}
	return domain.Fail(xerr.CommerceCodeDuplicate)
}

func saveOneStopProduct(ctx context.Context, tx *domain.Session, before, fields model.Product) (model.Product, error) {
	if before.ID == 0 {
		var dup int64
		if err := tx.Table("product").Where("code = ?", fields.Code).Limit(1).Count(&dup).Error; err != nil {
			return fields, err
		}
		if dup > 0 {
			return fields, gorm.ErrDuplicatedKey
		}
		status := fields.Status
		if err := tx.Insert(ctx, &fields); err != nil {
			return fields, err
		}
		if status == model.ProductPublished {
			q := tx.Live("product").Where("id = ?", fields.ID).Update("status", status)
			if q.Error != nil {
				return fields, q.Error
			}
			if q.RowsAffected != 1 {
				return fields, domain.Fail(xerr.CommerceConflict)
			}
			fields.Status = status
		}
		return fields, nil
	}
	fields.ID, fields.TenantID, fields.LockVersion, fields.Code = before.ID, before.TenantID, before.LockVersion, before.Code
	if err := persistence.New(tx.DB, tx.Tenant).UpdateCatalog(ctx, &fields); err != nil {
		return fields, err
	}
	fields.LockVersion++
	return fields, nil
}

func saveDefaultSKU(ctx context.Context, tx *domain.Session, productID snowflake.ID, sku model.SKU, price int64, skuName string) (model.SKU, error) {
	sku.PointsPrice, sku.Status = price, model.SKUEnabled
	name := strings.TrimSpace(skuName)
	if sku.ID == 0 {
		if name == "" {
			name = "默认规格"
		}
		code := "sku-" + productID.String()
		var dup int64
		if err := tx.Table("sku").Where("code = ?", code).Limit(1).Count(&dup).Error; err != nil {
			return sku, err
		}
		if dup > 0 {
			var err error
			code, err = nextUniqueSKUCode(tx, productID, 1, map[string]bool{})
			if err != nil {
				return sku, err
			}
		}
		sku.ProductID, sku.Code, sku.Name = productID, code, name
		if err := tx.Insert(ctx, &sku); err != nil {
			return sku, err
		}
		return sku, nil
	}
	if name != "" {
		sku.Name = name
	}
	if err := persistence.New(tx.DB, tx.Tenant).UpdateCatalog(ctx, &sku); err != nil {
		return sku, err
	}
	if err := BumpSKUs(ctx, tx, productID); err != nil {
		return sku, err
	}
	sku.SaleRevision++
	return sku, nil
}

func latestProductAsset(tx *domain.Session, skuID snowflake.ID) (*model.ProductAsset, error) {
	var row model.ProductAsset
	err := tx.Table("product_asset").Where("sku_id = ?", skuID).Order("version DESC, id DESC").Take(&row).Error
	return &row, err
}

func saveProductAsset(ctx context.Context, tx *domain.Session, skuID snowflake.ID, prepared *model.ProductAsset) error {
	if prepared == nil {
		return nil
	}
	current, err := latestProductAsset(tx, skuID)
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return err
	}
	if current.AttachID == prepared.AttachID && current.ResourceVersion == prepared.ResourceVersion &&
		current.ContentSHA256 == prepared.ContentSHA256 && current.DisplayName == prepared.DisplayName {
		return nil
	}
	if current.Version == math.MaxInt64 {
		return domain.Fail(xerr.CommerceArithmeticInvalid)
	}
	row := model.ProductAsset{SKUID: skuID, Version: current.Version + 1, AttachID: prepared.AttachID,
		ResourceVersion: prepared.ResourceVersion, DisplayName: prepared.DisplayName, ContentSHA256: prepared.ContentSHA256}
	return tx.Insert(ctx, &row)
}

// DuplicateProduct 从同租户且在授权范围内的商品及全部未删除规格创建新草稿。
func (c Service) DuplicateProduct(ctx context.Context, r *v1.DuplicateProductRequest) (*v1.MutationResult, error) {
	id, err := domain.ID(r.GetId())
	if err != nil {
		return nil, err
	}
	if r.GetNewName() != "" && !textOK(r.GetNewName(), 200) {
		return nil, domain.Invalid()
	}
	s, err := domain.Open(ctx, c.DB, c.Tenant)
	if err != nil {
		return nil, err
	}
	if !domain.AllowsCreate(ctx, s.Actor.DeptID, s.Actor.UserID) {
		return nil, domain.Fail(xerr.CommerceScopeUnavailable)
	}
	var source model.Product
	if err := domain.CatalogScope(ctx, s.Live("product")).Where("id = ?", id).Take(&source).Error; err != nil {
		return nil, err
	}
	name := strings.TrimSpace(r.NewName)
	if name == "" {
		const suffix = "（副本）"
		runes := []rune(source.Name)
		name = string(runes[:min(len(runes), 200-len([]rune(suffix)))]) + suffix
	}
	var result *v1.MutationResult
	err = withProductCode(ctx, s, true, model.Product{Name: name, DeliveryType: source.DeliveryType}, func(tx *domain.Session, generated model.Product) error {
		var original model.Product
		if err := domain.Lock(domain.CatalogScope(ctx, tx.Live("product")).Where("id = ?", id)).Take(&original).Error; err != nil {
			return err
		}
		if r.LockVersion != "" {
			if err := checkCAS(original.LockVersion, r.LockVersion); err != nil {
				return err
			}
		}
		var dup int64
		if err := tx.Table("product").Where("code = ?", generated.Code).Limit(1).Count(&dup).Error; err != nil {
			return err
		}
		if dup > 0 {
			return gorm.ErrDuplicatedKey
		}
		var skus []model.SKU
		if err := domain.Lock(tx.Live("sku").Where("product_id = ?", id).Order("id ASC")).Limit(101).Find(&skus).Error; err != nil {
			return err
		}
		if len(skus) > 100 {
			return domain.Invalid()
		}
		slices.SortFunc(skus, func(a, b model.SKU) int {
			if a.Sort != b.Sort {
				return cmp.Compare(a.Sort, b.Sort)
			}
			return cmp.Compare(a.ID, b.ID)
		})
		draft := model.Product{CategoryID: original.CategoryID, Code: generated.Code, Name: generated.Name,
			DeliveryType: original.DeliveryType, Description: original.Description, CoverAttachID: original.CoverAttachID,
			Sort: original.Sort, UsageGuide: original.UsageGuide, UsageButtonText: original.UsageButtonText, RedeemURL: original.RedeemURL,
			Highlights: original.Highlights, NoticeMode: original.NoticeMode, ExchangeNotice: original.ExchangeNotice, Refundable: original.Refundable,
			CardFormatJSON: original.CardFormatJSON}
		if err := tx.Insert(ctx, &draft); err != nil {
			return err
		}
		if len(skus) == 0 {
			result = mutation(draft.ID, draft.LockVersion, 0)
			return nil
		}
		srcIDs := make([]snowflake.ID, 0, len(skus))
		for _, src := range skus {
			srcIDs = append(srcIDs, src.ID)
		}
		assetBySKU := make(map[snowflake.ID]model.ProductAsset)
		bindingBySKU := make(map[snowflake.ID]model.ServiceBinding)
		switch original.DeliveryType {
		case model.DeliveryFile:
			var assets []model.ProductAsset
			if err := tx.Table("product_asset").Where("sku_id IN ?", srcIDs).Order("version DESC, id DESC").Find(&assets).Error; err != nil {
				return err
			}
			for _, a := range assets {
				if _, exists := assetBySKU[a.SKUID]; !exists {
					assetBySKU[a.SKUID] = a
				}
			}
		case model.DeliveryService:
			var bindings []model.ServiceBinding
			if err := tx.Table("service_binding").Where("sku_id IN ?", srcIDs).Find(&bindings).Error; err != nil {
				return err
			}
			for _, b := range bindings {
				bindingBySKU[b.SKUID] = b
			}
		}
		usedCodes := make(map[string]bool, len(skus))
		var firstSaleRevision int64
		for idx, src := range skus {
			skuCode, err := nextUniqueSKUCode(tx, draft.ID, idx+1, usedCodes)
			if err != nil {
				return err
			}
			copied := model.SKU{
				ProductID:       draft.ID,
				Code:            skuCode,
				Name:            src.Name,
				PointsPrice:     src.PointsPrice,
				Sort:            src.Sort,
				CoverAttachID:   cloneOptionalID(src.CoverAttachID),
				UsageButtonText: src.UsageButtonText,
				RedeemURL:       src.RedeemURL,
				UsageGuideMode:  src.UsageGuideMode,
				UsageGuide:      src.UsageGuide,
				NoticeMode:      src.NoticeMode,
				ExchangeNotice:  src.ExchangeNotice,
				CardFormatMode:  src.CardFormatMode,
				CardFormatJSON:  src.CardFormatJSON,
			}
			if err := tx.Insert(ctx, &copied); err != nil {
				return err
			}
			if src.Status != model.SKUEnabled {
				q := tx.Live("sku").Where("id = ?", copied.ID).Updates(tx.Updates(map[string]any{"status": src.Status}))
				if q.Error != nil {
					return q.Error
				}
				if q.RowsAffected != 1 {
					return domain.Fail(xerr.CommerceConflict)
				}
			}
			if idx == 0 {
				firstSaleRevision = copied.SaleRevision
			}
			switch original.DeliveryType {
			case model.DeliveryFile:
				if asset, ok := assetBySKU[src.ID]; ok {
					if err := saveProductAsset(ctx, tx, copied.ID, &asset); err != nil {
						return err
					}
				}
			case model.DeliveryService:
				if binding, ok := bindingBySKU[src.ID]; ok {
					if err := saveServiceBinding(ctx, tx, copied.ID, &binding); err != nil {
						return err
					}
				}
			}
		}
		result = mutation(draft.ID, draft.LockVersion, firstSaleRevision)
		return nil
	})
	return result, err
}
