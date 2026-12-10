// Package catalog 计算商品履约健康度、状态分布计数与管理端列表排序。
package catalog

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	// DefaultLowStockThreshold 定义卡密低库存预警阈值，仅适用于启用中的卡密规格。
	DefaultLowStockThreshold = 5
	// HealthLevelOK 表示商品至少有一个启用规格且全部启用规格履约资源就绪。
	HealthLevelOK = "OK"
	// HealthLevelWarning 表示商品存在缺货/低库存或未完成履约资源绑定的启用规格。
	HealthLevelWarning = "WARNING"
	// HealthLevelError 表示商品无启用规格或卡密商品全部启用规格可用库存为 0。
	HealthLevelError = "ERROR"

	// SortByDefault 表示默认排序（管理端等价于 sort_asc，买家端等价于可兑优先 default）。
	SortByDefault = ""
	// SortByBuyerDefault 表示买家端默认排序（可兑商品优先，同组按商品 sort 升序、id 升序排列）。
	SortByBuyerDefault = "default"
	// SortBySortAsc 表示按商品 sort 升序、id 升序排列（仅管理端）。
	SortBySortAsc = "sort_asc"
	// SortByPriceAsc 表示按有效规格最低积分价升序排列。
	SortByPriceAsc = "price_asc"
	// SortByPriceDesc 表示管理端按有效规格最高积分价降序、买家端按可售规格最低积分价降序排列。
	SortByPriceDesc = "price_desc"
	// SortByStockAsc 表示卡密商品优先按启用规格总可用库存升序排列，非卡密商品排后（仅管理端）。
	SortByStockAsc = "stock_asc"
)

// SKUHealthInput 描述计算商品履约健康度所需的单条规格状态与履约资源快照。
type SKUHealthInput struct {
	// Status 为规格状态（1 启用、2 停用）。
	Status int16
	// PointsPrice 为规格积分单价。
	PointsPrice int64
	// AvailableCards 为卡密规格当前可用卡密数量。
	AvailableCards int64
	// FileBound 表示资料规格是否已绑定私有资料版本。
	FileBound bool
	// FileDisplayName 为最新资料版本的展示名称。
	FileDisplayName string
	// ServiceBound 表示服务规格是否已绑定履约权益。
	ServiceBound bool
	// ProviderSalesEnabled 表示所绑定服务商当前是否允许销售。
	ProviderSalesEnabled bool
	// ProviderCode 为绑定服务商编码。
	ProviderCode string
	// ProviderName 为绑定服务商展示名。
	ProviderName string
	// VersionID 为绑定权益版本标识。
	VersionID string
	// EntitlementTitle 为绑定权益版本标题。
	EntitlementTitle string
}

// ProductHealthSummary 保存单件商品管理端聚合计算后的健康度与规格汇总。
type ProductHealthSummary struct {
	// SkuCount 为未删除规格总数（含停用规格）。
	SkuCount int32
	// MinPointsPrice 为有效规格最低积分价，无规格时为空字符串。
	MinPointsPrice string
	// MaxPointsPrice 为有效规格最高积分价，无规格时为空字符串。
	MaxPointsPrice string
	// ActiveSkuCount 为启用规格数量。
	ActiveSkuCount int32
	// AvailableStockTotal 为卡密启用规格可用库存总量，非卡密商品为空字符串。
	AvailableStockTotal string
	// ZeroStockSkuCount 为卡密零库存启用规格数量。
	ZeroStockSkuCount int32
	// LowStockSkuCount 为卡密低库存（1 至 DefaultLowStockThreshold）启用规格数量。
	LowStockSkuCount int32
	// UnboundSkuCount 为未绑定资源或服务商停售的启用规格数量。
	UnboundSkuCount int32
	// HealthLevel 为履约健康度级别：OK、WARNING 或 ERROR。
	HealthLevel string
	// BoundSummary 为简短只读履约摘要。
	BoundSummary string
}

// EvaluateProductHealth 根据交付类型与规格快照纯函数计算管理端履约健康度与摘要。
func EvaluateProductHealth(deliveryType string, skus []SKUHealthInput) ProductHealthSummary {
	out := ProductHealthSummary{
		HealthLevel: HealthLevelError,
	}
	if deliveryType == model.DeliveryCard {
		out.AvailableStockTotal = "0"
	}

	var (
		minPrice    int64
		maxPrice    int64
		totalStock  int64
		boundLabels []string
	)
	for _, sku := range skus {
		if out.SkuCount == 0 {
			minPrice = sku.PointsPrice
			maxPrice = sku.PointsPrice
		} else {
			if sku.PointsPrice < minPrice {
				minPrice = sku.PointsPrice
			}
			if sku.PointsPrice > maxPrice {
				maxPrice = sku.PointsPrice
			}
		}
		out.SkuCount++

		if sku.Status != model.SKUEnabled {
			continue
		}
		out.ActiveSkuCount++

		switch deliveryType {
		case model.DeliveryCard:
			totalStock += sku.AvailableCards
			if sku.AvailableCards <= 0 {
				out.ZeroStockSkuCount++
			} else if sku.AvailableCards <= DefaultLowStockThreshold {
				out.LowStockSkuCount++
			}
		case model.DeliveryFile:
			if !sku.FileBound {
				out.UnboundSkuCount++
			} else if name := strings.TrimSpace(sku.FileDisplayName); name != "" {
				boundLabels = append(boundLabels, name)
			}
		case model.DeliveryService:
			if !sku.ServiceBound || !sku.ProviderSalesEnabled {
				out.UnboundSkuCount++
			}
			if sku.ServiceBound {
				if label := formatServiceBoundLabel(sku.ProviderName, sku.ProviderCode, sku.EntitlementTitle, sku.VersionID); label != "" {
					boundLabels = append(boundLabels, label)
				}
			}
		}
	}

	if out.SkuCount > 0 {
		out.MinPointsPrice = strconv.FormatInt(minPrice, 10)
		out.MaxPointsPrice = strconv.FormatInt(maxPrice, 10)
	}
	if out.ActiveSkuCount == 0 {
		return out
	}

	switch deliveryType {
	case model.DeliveryCard:
		out.AvailableStockTotal = strconv.FormatInt(totalStock, 10)
		if totalStock == 0 {
			out.HealthLevel = HealthLevelError
		} else if out.ZeroStockSkuCount > 0 || out.LowStockSkuCount > 0 {
			out.HealthLevel = HealthLevelWarning
		} else {
			out.HealthLevel = HealthLevelOK
		}
	case model.DeliveryFile, model.DeliveryService:
		if out.UnboundSkuCount > 0 {
			out.HealthLevel = HealthLevelWarning
		} else {
			out.HealthLevel = HealthLevelOK
		}
		out.BoundSummary = formatBoundSummary(boundLabels)
	}
	return out
}

func formatServiceBoundLabel(providerName, providerCode, title, versionID string) string {
	prov := strings.TrimSpace(providerName)
	if prov == "" {
		prov = strings.TrimSpace(providerCode)
	}
	ver := strings.TrimSpace(title)
	if ver == "" {
		ver = strings.TrimSpace(versionID)
	}
	if prov != "" && ver != "" {
		return prov + " · " + ver
	}
	if prov != "" {
		return prov
	}
	return ver
}

func formatBoundSummary(labels []string) string {
	switch len(labels) {
	case 0:
		return ""
	case 1:
		return labels[0]
	default:
		return fmt.Sprintf("%s (+%d)", labels[0], len(labels)-1)
	}
}

func enabledProviderCodes(providers *v1.FulfillmentProviders) []string {
	var codes []string
	for _, provider := range providers.GetRecords() {
		if provider.GetSalesEnabled() {
			codes = append(codes, provider.GetCode())
		}
	}
	return codes
}

func applyProductHealthJoin(q *gorm.DB, tenant string, sales []string) (*gorm.DB, string, []any) {
	var serviceJoin string
	var args []any
	if len(sales) > 0 {
		serviceJoin = "LEFT JOIN (SELECT DISTINCT sku_id FROM blade_commerce_service_binding WHERE tenant_id = ? AND provider_code IN ?) AS sb ON sb.sku_id = sku.id"
		args = []any{tenant, tenant, tenant, sales, tenant}
	} else {
		serviceJoin = "LEFT JOIN (SELECT DISTINCT sku_id FROM blade_commerce_service_binding WHERE 1 = 0) AS sb ON sb.sku_id = sku.id"
		args = []any{tenant, tenant, tenant}
	}

	joinSQL := `LEFT JOIN (
		SELECT sku.product_id,
		       COUNT(*) AS active_sku_count,
		       MIN(COALESCE(cc.cnt, 0)) AS min_card_stock,
		       SUM(CASE WHEN pa.sku_id IS NULL THEN 1 ELSE 0 END) AS missing_file_count,
		       SUM(CASE WHEN sb.sku_id IS NULL THEN 1 ELSE 0 END) AS missing_service_count
		FROM blade_commerce_sku AS sku
		LEFT JOIN (
			SELECT sku_id, COUNT(*) AS cnt
			FROM blade_commerce_card
			WHERE tenant_id = ? AND is_deleted = 0 AND status = 1
			GROUP BY sku_id
		) AS cc ON cc.sku_id = sku.id
		LEFT JOIN (
			SELECT DISTINCT sku_id
			FROM blade_commerce_product_asset
			WHERE tenant_id = ?
		) AS pa ON pa.sku_id = sku.id
		` + serviceJoin + `
		WHERE sku.tenant_id = ? AND sku.is_deleted = 0 AND sku.status = 1
		GROUP BY sku.product_id
	) AS prod_health ON prod_health.product_id = blade_commerce_product.id`

	alertExpr := `(COALESCE(prod_health.active_sku_count, 0) = 0` +
		` OR (blade_commerce_product.delivery_type = ? AND prod_health.min_card_stock <= ?)` +
		` OR (blade_commerce_product.delivery_type = ? AND prod_health.missing_file_count > 0)` +
		` OR (blade_commerce_product.delivery_type = ? AND prod_health.missing_service_count > 0))`
	alertArgs := []any{
		model.DeliveryCard, DefaultLowStockThreshold,
		model.DeliveryFile,
		model.DeliveryService,
	}
	return q.Joins(joinSQL, args...), alertExpr, alertArgs
}

func queryProductStatusCounts(s *domain.Session, baseQ *gorm.DB, sales []string) (*v1.ProductStatusCounts, error) {
	var counts struct {
		AllCount         int64 `gorm:"column:all_count"`
		PublishedCount   int64 `gorm:"column:published_count"`
		DraftCount       int64 `gorm:"column:draft_count"`
		UnpublishedCount int64 `gorm:"column:unpublished_count"`
		AlertCount       int64 `gorm:"column:alert_count"`
	}
	healthQ, alertExpr, alertArgs := applyProductHealthJoin(baseQ.Session(&gorm.Session{}), s.Tenant, sales)
	countExpr := "COUNT(*) AS all_count, " +
		"COALESCE(SUM(CASE WHEN blade_commerce_product.status = 2 THEN 1 ELSE 0 END), 0) AS published_count, " +
		"COALESCE(SUM(CASE WHEN blade_commerce_product.status = 1 THEN 1 ELSE 0 END), 0) AS draft_count, " +
		"COALESCE(SUM(CASE WHEN blade_commerce_product.status = 3 THEN 1 ELSE 0 END), 0) AS unpublished_count, " +
		"COALESCE(SUM(CASE WHEN " + alertExpr + " THEN 1 ELSE 0 END), 0) AS alert_count"
	if err := healthQ.Select(countExpr, alertArgs...).Scan(&counts).Error; err != nil {
		return nil, err
	}

	var totalSKUs int64
	productIDSubquery := baseQ.Session(&gorm.Session{}).Select("blade_commerce_product.id")
	if err := s.Live("sku").Where("product_id IN (?)", productIDSubquery).Count(&totalSKUs).Error; err != nil {
		return nil, err
	}

	return &v1.ProductStatusCounts{
		All:         counts.AllCount,
		Published:   counts.PublishedCount,
		Draft:       counts.DraftCount,
		Unpublished: counts.UnpublishedCount,
		Alert:       counts.AlertCount,
		TotalSkus:   totalSKUs,
	}, nil
}

func validateProductSortBy(sortBy string, buyer bool) bool {
	if buyer {
		switch sortBy {
		case SortByDefault, SortByBuyerDefault, SortByPriceAsc, SortByPriceDesc:
			return true
		default:
			return false
		}
	}
	switch sortBy {
	case SortByDefault, SortBySortAsc, SortByPriceAsc, SortByPriceDesc, SortByStockAsc:
		return true
	default:
		return false
	}
}

func applyProductSort(q *gorm.DB, tenantID, sortBy string, buyer bool, sales []string) *gorm.DB {
	if buyer {
		switch sortBy {
		case SortByPriceAsc, SortByPriceDesc:
			var serviceJoin string
			var args []any
			if len(sales) > 0 {
				serviceJoin = "LEFT JOIN (SELECT DISTINCT sku_id FROM blade_commerce_service_binding WHERE tenant_id = ? AND provider_code IN ?) AS sb ON sb.sku_id = sku.id"
				args = []any{tenantID, tenantID, sales, tenantID}
			} else {
				serviceJoin = "LEFT JOIN (SELECT DISTINCT sku_id FROM blade_commerce_service_binding WHERE 1 = 0) AS sb ON sb.sku_id = sku.id"
				args = []any{tenantID, tenantID}
			}
			joinSQL := `LEFT JOIN (
				SELECT sku.product_id,
				       MIN(sku.points_price) AS min_sale_price,
				       MIN(CASE WHEN pa.sku_id IS NOT NULL THEN sku.points_price END) AS min_file_price,
				       MIN(CASE WHEN sb.sku_id IS NOT NULL THEN sku.points_price END) AS min_service_price
				FROM blade_commerce_sku AS sku
				LEFT JOIN (SELECT DISTINCT sku_id FROM blade_commerce_product_asset WHERE tenant_id = ?) AS pa ON pa.sku_id = sku.id
				` + serviceJoin + `
				WHERE sku.tenant_id = ? AND sku.is_deleted = 0 AND sku.status = 1
				GROUP BY sku.product_id
			) AS buyer_price ON buyer_price.product_id = blade_commerce_product.id`
			priceExpr := `COALESCE(CASE blade_commerce_product.delivery_type` +
				` WHEN 'CARD' THEN buyer_price.min_sale_price` +
				` WHEN 'FILE' THEN buyer_price.min_file_price` +
				` WHEN 'SERVICE' THEN buyer_price.min_service_price` +
				` END, 0)`
			dir := "ASC"
			if sortBy == SortByPriceDesc {
				dir = "DESC"
			}
			return q.Joins(joinSQL, args...).Order(clause.OrderBy{
				Expression: clause.Expr{
					SQL: priceExpr + " " + dir + ", blade_commerce_product.sort ASC, blade_commerce_product.id ASC",
				},
			})
		default:
			joinSQL := `LEFT JOIN (
				SELECT DISTINCT sku.product_id
				FROM blade_commerce_sku AS sku
				INNER JOIN blade_commerce_card AS c ON c.tenant_id = sku.tenant_id AND c.sku_id = sku.id
				WHERE c.tenant_id = ? AND c.is_deleted = 0 AND c.status = 1
				  AND sku.tenant_id = ? AND sku.is_deleted = 0 AND sku.status = 1
			) AS buyer_card_stock ON buyer_card_stock.product_id = blade_commerce_product.id`
			return q.Joins(joinSQL, tenantID, tenantID).Order(clause.OrderBy{
				Expression: clause.Expr{
					SQL: `CASE WHEN blade_commerce_product.delivery_type = 'CARD' AND buyer_card_stock.product_id IS NULL THEN 1 ELSE 0 END ASC,
blade_commerce_product.sort ASC, blade_commerce_product.id ASC`,
				},
			})
		}
	}
	switch sortBy {
	case SortByPriceAsc:
		joinSQL := `LEFT JOIN (
			SELECT product_id, MIN(points_price) AS min_price
			FROM blade_commerce_sku
			WHERE tenant_id = ? AND is_deleted = 0
			GROUP BY product_id
		) AS sku_price ON sku_price.product_id = blade_commerce_product.id`
		return q.Joins(joinSQL, tenantID).Order(clause.OrderBy{
			Expression: clause.Expr{
				SQL: `CASE WHEN sku_price.min_price IS NULL THEN 1 ELSE 0 END ASC,
sku_price.min_price ASC,
blade_commerce_product.sort ASC, blade_commerce_product.id ASC`,
			},
		})
	case SortByPriceDesc:
		joinSQL := `LEFT JOIN (
			SELECT product_id, MAX(points_price) AS max_price
			FROM blade_commerce_sku
			WHERE tenant_id = ? AND is_deleted = 0
			GROUP BY product_id
		) AS sku_price ON sku_price.product_id = blade_commerce_product.id`
		return q.Joins(joinSQL, tenantID).Order(clause.OrderBy{
			Expression: clause.Expr{
				SQL: `CASE WHEN sku_price.max_price IS NULL THEN 1 ELSE 0 END ASC,
sku_price.max_price DESC,
blade_commerce_product.sort ASC, blade_commerce_product.id ASC`,
			},
		})
	case SortByStockAsc:
		joinSQL := `LEFT JOIN (
			SELECT sku.product_id, COUNT(*) AS available_stock
			FROM blade_commerce_sku AS sku
			INNER JOIN blade_commerce_card AS c ON c.tenant_id = sku.tenant_id AND c.sku_id = sku.id
			WHERE c.tenant_id = ? AND c.is_deleted = 0 AND c.status = 1
			  AND sku.tenant_id = ? AND sku.is_deleted = 0 AND sku.status = 1
			GROUP BY sku.product_id
		) AS card_stock ON card_stock.product_id = blade_commerce_product.id`
		return q.Joins(joinSQL, tenantID, tenantID).Order(clause.OrderBy{
			Expression: clause.Expr{
				SQL: `CASE WHEN blade_commerce_product.delivery_type = 'CARD' THEN 0 ELSE 1 END ASC,
CASE WHEN blade_commerce_product.delivery_type = 'CARD' THEN COALESCE(card_stock.available_stock, 0) ELSE 0 END ASC,
blade_commerce_product.sort ASC, blade_commerce_product.id ASC`,
			},
		})
	default:
		return q.Order(clause.OrderBy{
			Expression: clause.Expr{
				SQL: "blade_commerce_product.sort ASC, blade_commerce_product.id ASC",
			},
		})
	}
}

func populateAdminProductHealth(s *domain.Session, rows []model.Product, views []*v1.Product, providers *v1.FulfillmentProviders) error {
	if len(rows) == 0 {
		return nil
	}
	productIDs := make([]snowflake.ID, 0, len(rows))
	productByID := make(map[snowflake.ID]model.Product, len(rows))
	for _, row := range rows {
		productIDs = append(productIDs, row.ID)
		productByID[row.ID] = row
	}

	var skus []model.SKU
	if err := s.Live("sku").
		Where("product_id IN ?", productIDs).
		Order("sort ASC, id ASC").
		Find(&skus).Error; err != nil {
		return err
	}

	var cardSKUIDs, fileSKUIDs, serviceSKUIDs []snowflake.ID
	for _, sku := range skus {
		if sku.Status != model.SKUEnabled {
			continue
		}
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
			Where("sku_id IN ? AND status = ?", cardSKUIDs, model.CardAvailable).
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
		var assets []struct {
			SKUID       snowflake.ID `gorm:"column:sku_id"`
			Version     int32        `gorm:"column:version"`
			DisplayName string       `gorm:"column:display_name"`
		}
		if err := s.Table("product_asset").
			Where("sku_id IN ?", fileSKUIDs).
			Select("sku_id, version, display_name").
			Order("sku_id ASC, version DESC, id DESC").
			Find(&assets).Error; err != nil {
			return err
		}
		for _, asset := range assets {
			if _, exists := fileAssets[asset.SKUID]; !exists {
				fileAssets[asset.SKUID] = asset.DisplayName
			}
		}
	}

	type providerMeta struct {
		name         string
		salesEnabled bool
	}
	providerMetaByCode := make(map[string]providerMeta, len(providers.GetRecords()))
	for _, provider := range providers.GetRecords() {
		providerMetaByCode[provider.GetCode()] = providerMeta{
			name:         provider.GetName(),
			salesEnabled: provider.GetSalesEnabled(),
		}
	}

	type serviceBindingInfo struct {
		providerCode         string
		providerName         string
		providerSalesEnabled bool
		versionID            string
		title                string
	}
	serviceBindings := make(map[snowflake.ID]serviceBindingInfo, len(serviceSKUIDs))
	if len(serviceSKUIDs) > 0 {
		var bindings []struct {
			SKUID        snowflake.ID `gorm:"column:sku_id"`
			ProviderCode string       `gorm:"column:provider_code"`
			VersionID    string       `gorm:"column:version_id"`
			DisplayJSON  string       `gorm:"column:display_json"`
		}
		if err := s.Table("service_binding").
			Where("sku_id IN ?", serviceSKUIDs).
			Select("sku_id, provider_code, version_id, display_json").
			Find(&bindings).Error; err != nil {
			return err
		}
		for _, binding := range bindings {
			var version fv1.EntitlementVersion
			if binding.DisplayJSON != "" {
				if err := json.Unmarshal([]byte(binding.DisplayJSON), &version); err != nil {
					return err
				}
			}
			meta, ok := providerMetaByCode[binding.ProviderCode]
			serviceBindings[binding.SKUID] = serviceBindingInfo{
				providerCode:         binding.ProviderCode,
				providerName:         meta.name,
				providerSalesEnabled: ok && meta.salesEnabled,
				versionID:            binding.VersionID,
				title:                version.GetTitle(),
			}
		}
	}

	inputsByProduct := make(map[snowflake.ID][]SKUHealthInput, len(rows))
	for _, sku := range skus {
		input := SKUHealthInput{
			Status:      sku.Status,
			PointsPrice: sku.PointsPrice,
		}
		if sku.Status == model.SKUEnabled {
			switch productByID[sku.ProductID].DeliveryType {
			case model.DeliveryCard:
				input.AvailableCards = cardCounts[sku.ID]
			case model.DeliveryFile:
				fileName, bound := fileAssets[sku.ID]
				input.FileBound = bound
				input.FileDisplayName = fileName
			case model.DeliveryService:
				if info, bound := serviceBindings[sku.ID]; bound {
					input.ServiceBound = true
					input.ProviderSalesEnabled = info.providerSalesEnabled
					input.ProviderCode = info.providerCode
					input.ProviderName = info.providerName
					input.VersionID = info.versionID
					input.EntitlementTitle = info.title
				}
			}
		}
		inputsByProduct[sku.ProductID] = append(inputsByProduct[sku.ProductID], input)
	}

	for i, row := range rows {
		summary := EvaluateProductHealth(row.DeliveryType, inputsByProduct[row.ID])
		view := views[i]
		view.SkuCount = summary.SkuCount
		view.MinPointsPrice = summary.MinPointsPrice
		view.MaxPointsPrice = summary.MaxPointsPrice
		view.ActiveSkuCount = summary.ActiveSkuCount
		view.AvailableStockTotal = summary.AvailableStockTotal
		view.ZeroStockSkuCount = summary.ZeroStockSkuCount
		view.LowStockSkuCount = summary.LowStockSkuCount
		view.UnboundSkuCount = summary.UnboundSkuCount
		view.HealthLevel = summary.HealthLevel
		view.BoundSummary = summary.BoundSummary
	}
	return nil
}
