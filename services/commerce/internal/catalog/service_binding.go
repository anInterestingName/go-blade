// Package catalog 管理业务服务 SKU 的权益引用与成交条件。
package catalog

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strconv"

	cv1 "github.com/go-blade/api/proto/commerce/v1"
	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/config"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"gorm.io/gorm"
)

func (c Service) prepareBinding(ctx context.Context, deliveryType, provider, versionID string, sale bool) (*model.ServiceBinding, error) {
	if deliveryType != model.DeliveryService {
		if provider != "" || versionID != "" {
			return nil, domain.Invalid()
		}
		return nil, nil
	}
	lookup := c.Providers.VerifyDraftVersion
	if sale {
		if err := c.Providers.RequireSales(ctx, provider); err != nil {
			return nil, err
		}
		lookup = c.Providers.VerifyVersion
	}
	version, err := lookup(ctx, provider, versionID)
	if err != nil {
		return nil, err
	}
	snapshot, err := json.Marshal(version)
	if err != nil {
		return nil, err
	}
	return &model.ServiceBinding{ProviderCode: provider, VersionID: versionID, DisplayJSON: string(snapshot)}, nil
}

func saveServiceBinding(ctx context.Context, s *domain.Session, skuID snowflake.ID, binding *model.ServiceBinding) error {
	if binding == nil {
		return nil
	}
	// 调用者持有商品与 SKU 行锁，绑定与销售修订一起提交。
	_, err := serviceBinding(s, skuID)
	if err == nil {
		return s.Table("service_binding").Where("sku_id = ?", skuID).Updates(s.Updates(map[string]any{
			"provider_code": binding.ProviderCode, "version_id": binding.VersionID, "display_json": binding.DisplayJSON,
		})).Error
	}
	if !errors.Is(err, gorm.ErrRecordNotFound) {
		return err
	}
	row := *binding
	row.SKUID, row.TenantID = skuID, s.Tenant
	row.CreateUser, row.UpdateUser = snowflake.ID(s.Actor.UserID), snowflake.ID(s.Actor.UserID)
	now := domain.Now()
	row.CreateTime, row.UpdateTime = now, now
	return s.DB.WithContext(database.WithSensitiveSQL(ctx)).Create(&row).Error
}

func serviceBinding(s *domain.Session, skuID snowflake.ID) (*model.ServiceBinding, error) {
	var binding model.ServiceBinding
	err := s.Table("service_binding").Where("sku_id = ?", skuID).Take(&binding).Error
	return &binding, err
}

func (c Service) publishableServices(ctx context.Context, s *domain.Session, product *model.Product, publish bool) (map[snowflake.ID]int64, error) {
	if !publish || product.DeliveryType != model.DeliveryService {
		return nil, nil
	}
	var skus []model.SKU
	if err := s.Live("sku").Where("product_id = ? AND status = 1", product.ID).Order("id").Find(&skus).Error; err != nil {
		return nil, err
	}
	revisions := make(map[snowflake.ID]int64, len(skus))
	for _, sku := range skus {
		binding, err := serviceBinding(s, sku.ID)
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, domain.Fail(xerr.CommerceNotSaleable)
		}
		if err != nil {
			return nil, err
		}
		if err := c.Providers.RequireSales(ctx, binding.ProviderCode); err != nil {
			return nil, err
		}
		if _, err := c.Providers.VerifyVersion(ctx, binding.ProviderCode, binding.VersionID); err != nil {
			return nil, err
		}
		revisions[sku.ID] = sku.SaleRevision
	}
	return revisions, nil
}

func applyServiceBinding(binding *model.ServiceBinding, sku *cv1.SKU, buyer bool, sales []string) error {
	var version fv1.EntitlementVersion
	if err := json.Unmarshal([]byte(binding.DisplayJSON), &version); err != nil {
		return err
	}
	sku.EntitlementVersion = &version
	sku.Redeemable = buyer && slices.Contains(sales, binding.ProviderCode)
	sku.VpnPurchasePreview = buyer && binding.ProviderCode == config.VPNProviderCode
	if !buyer {
		sku.ProviderCode = binding.ProviderCode
	}
	return nil
}

func (c Service) salesProviderCodes(ctx context.Context) []string {
	var codes []string
	for _, provider := range c.Providers.List(ctx).GetRecords() {
		if provider.GetSalesEnabled() {
			codes = append(codes, provider.Code)
		}
	}
	return codes
}

func (c Service) addBuyerSKUs(s *domain.Session, products []model.Product, views []*cv1.Product, sales []string, policy *cv1.ShopPolicy) error {
	productIDs := make([]snowflake.ID, 0, len(products))
	productByID := make(map[snowflake.ID]model.Product, len(products))
	viewByID := make(map[snowflake.ID]*cv1.Product, len(products))
	for i, product := range products {
		productIDs = append(productIDs, product.ID)
		productByID[product.ID] = product
		viewByID[product.ID] = views[i]
	}

	var skus []model.SKU
	if err := s.Live("sku").Where("product_id IN ? AND status = 1", productIDs).Order("sort,id").Find(&skus).Error; err != nil {
		return err
	}
	if len(skus) == 0 {
		return nil
	}

	var cardSKUIDs, fileSKUIDs, serviceSKUIDs []snowflake.ID
	for _, sku := range skus {
		switch productByID[sku.ProductID].DeliveryType {
		case model.DeliveryCard:
			cardSKUIDs = append(cardSKUIDs, sku.ID)
		case model.DeliveryFile:
			fileSKUIDs = append(fileSKUIDs, sku.ID)
		case model.DeliveryService:
			serviceSKUIDs = append(serviceSKUIDs, sku.ID)
		}
	}

	cardCounts := make(map[snowflake.ID]int64, len(cardSKUIDs))
	if len(cardSKUIDs) > 0 {
		var counts []struct {
			SKUID snowflake.ID `gorm:"column:sku_id"`
			Count int64        `gorm:"column:count"`
		}
		if err := s.Live("card").
			Where("sku_id IN ? AND status = 1", cardSKUIDs).
			Select("sku_id, COUNT(*) AS count").
			Group("sku_id").
			Scan(&counts).Error; err != nil {
			return err
		}
		for _, item := range counts {
			cardCounts[item.SKUID] = item.Count
		}
	}

	fileAssets := make(map[snowflake.ID]string, len(fileSKUIDs))
	if len(fileSKUIDs) > 0 {
		var assets []model.ProductAsset
		if err := s.Table("product_asset").
			Where("sku_id IN ?", fileSKUIDs).
			Order("version DESC, id DESC").
			Find(&assets).Error; err != nil {
			return err
		}
		for _, asset := range assets {
			if _, exists := fileAssets[asset.SKUID]; !exists {
				fileAssets[asset.SKUID] = asset.ID.String()
			}
		}
	}

	serviceBindings := make(map[snowflake.ID]model.ServiceBinding, len(serviceSKUIDs))
	if len(serviceSKUIDs) > 0 && len(sales) > 0 {
		var bindings []model.ServiceBinding
		if err := s.Table("service_binding").
			Where("sku_id IN ? AND provider_code IN ?", serviceSKUIDs, sales).
			Find(&bindings).Error; err != nil {
			return err
		}
		for _, binding := range bindings {
			serviceBindings[binding.SKUID] = binding
		}
	}

	type priceSummary struct {
		count int32
		min   int64
		max   int64
	}
	summaries := make(map[snowflake.ID]*priceSummary, len(products))

	for _, row := range skus {
		product := productByID[row.ProductID]
		view := viewByID[row.ProductID]
		v, err := buildSKUVO(product, row, policy.GetEffectiveExchangeNotice())
		if err != nil {
			return err
		}

		switch product.DeliveryType {
		case model.DeliveryCard:
			applyCardStockDisplay(v, cardCounts[row.ID], true, policy)
		case model.DeliveryFile:
			assetID, ok := fileAssets[row.ID]
			if !ok {
				continue
			}
			v.ProductAssetId = assetID
		case model.DeliveryService:
			binding, ok := serviceBindings[row.ID]
			if !ok {
				continue
			}
			if err := applyServiceBinding(&binding, v, true, sales); err != nil {
				return err
			}
			if !v.Redeemable {
				continue
			}
			view.ServiceSkus = append(view.ServiceSkus, v)
		}

		view.Skus = append(view.Skus, v)
		summary := summaries[row.ProductID]
		if summary == nil {
			summaries[row.ProductID] = &priceSummary{count: 1, min: row.PointsPrice, max: row.PointsPrice}
		} else {
			summary.count++
			if row.PointsPrice < summary.min {
				summary.min = row.PointsPrice
			}
			if row.PointsPrice > summary.max {
				summary.max = row.PointsPrice
			}
		}
	}

	for productID, summary := range summaries {
		if view := viewByID[productID]; view != nil && summary.count > 0 {
			view.SkuCount = summary.count
			view.MinPointsPrice = strconv.FormatInt(summary.min, 10)
			view.MaxPointsPrice = strconv.FormatInt(summary.max, 10)
		}
	}
	return nil
}

// VerifiedPurchase 保存结算预检期间读取的规格和权益条件。
type VerifiedPurchase struct {
	// SKU 是预检时可售规格的快照。
	SKU model.SKU
	// Binding 是预检时所选的交付方及成交版本。
	Binding model.ServiceBinding
	// VPN 是 VPN 返回的购买资格。其他交付方沿用通用版本校验。
	VPN *fv1.PurchasePreview
}

// VerifyPurchase 在本地只读快照取得规格和绑定，再于事务外复核交付方。
// revision 为零时仅提供 VPN 预览。
func (c Service) VerifyPurchase(ctx context.Context, s *domain.Session, skuID snowflake.ID, revision int64, quantity int32) (*VerifiedPurchase, error) {
	out := &VerifiedPurchase{}
	err := s.DB.Transaction(func(tx *gorm.DB) error {
		snapshot := *s
		snapshot.DB = tx
		if err := snapshot.Live("sku").Where("id = ?", skuID).Take(&out.SKU).Error; err != nil {
			return err
		}
		var product model.Product
		if err := snapshot.Live("product").Where("id = ?", out.SKU.ProductID).Take(&product).Error; err != nil {
			return err
		}
		if product.DeliveryType != model.DeliveryService {
			return nil
		}
		if err := Saleable(ctx, &snapshot, &product, &out.SKU); err != nil {
			return err
		}
		if revision != 0 && out.SKU.SaleRevision != revision {
			return domain.Fail(xerr.CommerceSaleChanged)
		}
		binding, err := serviceBinding(&snapshot, skuID)
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return domain.Fail(xerr.CommerceNotSaleable)
		}
		if err != nil {
			return err
		}
		out.Binding = *binding
		return nil
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, err
	}
	providerCode := out.Binding.ProviderCode
	if revision == 0 && providerCode != config.VPNProviderCode {
		return nil, domain.Fail(xerr.CommerceNotSaleable)
	}
	if providerCode == "" {
		return nil, nil
	}
	if err := c.Providers.RequireSales(ctx, providerCode); err != nil {
		return nil, err
	}
	if providerCode == config.VPNProviderCode {
		preview, err := c.Providers.PreviewVPNPurchase(ctx, strconv.FormatInt(s.Actor.UserID, 10), out.SKU.ProductID.String(), out.Binding.VersionID, quantity)
		if err != nil {
			return nil, err
		}
		out.VPN = preview
		return out, nil
	}
	version, err := c.Providers.VerifyVersion(ctx, providerCode, out.Binding.VersionID)
	if err != nil {
		return nil, err
	}
	if quantity > version.MaxQuantity {
		return nil, domain.Invalid()
	}
	return out, nil
}

// CheckPurchase 在写事务中校验锁定的 SKU 仍持有预检通过的价格和权益绑定。
func CheckPurchase(ctx context.Context, s *domain.Session, sku *model.SKU, checked *VerifiedPurchase) error {
	if checked == nil {
		return domain.Fail(xerr.CommerceNotSaleable)
	}
	binding, err := serviceBinding(s, sku.ID)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return domain.Fail(xerr.CommerceSaleChanged)
	}
	if err != nil {
		return err
	}
	if sku.ProductID != checked.SKU.ProductID || sku.PointsPrice != checked.SKU.PointsPrice ||
		binding.ProviderCode != checked.Binding.ProviderCode || binding.VersionID != checked.Binding.VersionID {
		return domain.Fail(xerr.CommerceSaleChanged)
	}
	return nil
}
