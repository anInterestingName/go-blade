package inventory

import (
	"context"
	"crypto/hmac"
	"errors"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/catalog"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"gorm.io/gorm"
)

type skuOptionRow struct {
	ProductID           snowflake.ID `gorm:"column:product_id"`
	ProductCode         string       `gorm:"column:product_code"`
	ProductName         string       `gorm:"column:product_name"`
	ProductStatus       int16        `gorm:"column:product_status"`
	ProductSort         int32        `gorm:"column:product_sort"`
	ProdUsageButtonText string       `gorm:"column:prod_usage_button_text"`
	ProdRedeemURL       string       `gorm:"column:prod_redeem_url"`
	ProdUsageGuide      string       `gorm:"column:prod_usage_guide"`
	ProdNoticeMode      string       `gorm:"column:prod_notice_mode"`
	ProdExchangeNotice  string       `gorm:"column:prod_exchange_notice"`
	ProdRefundable      bool         `gorm:"column:prod_refundable"`
	ProdCardFormatJSON  string       `gorm:"column:prod_card_format_json"`

	SKUID              snowflake.ID `gorm:"column:sku_id"`
	SKUCode            string       `gorm:"column:sku_code"`
	SKUName            string       `gorm:"column:sku_name"`
	SKUStatus          int16        `gorm:"column:sku_status"`
	SKUSort            int32        `gorm:"column:sku_sort"`
	PointsPrice        int64        `gorm:"column:points_price"`
	SKUUsageButtonText string       `gorm:"column:sku_usage_button_text"`
	SKURedeemURL       string       `gorm:"column:sku_redeem_url"`
	SKUUsageGuideMode  string       `gorm:"column:sku_usage_guide_mode"`
	SKUUsageGuide      string       `gorm:"column:sku_usage_guide"`
	SKUNoticeMode      string       `gorm:"column:sku_notice_mode"`
	SKUExchangeNotice  string       `gorm:"column:sku_exchange_notice"`
	SKUCardFormatMode  string       `gorm:"column:sku_card_format_mode"`
	SKUCardFormatJSON  string       `gorm:"column:sku_card_format_json"`

	AvailableCount int64 `gorm:"column:available_count"`
	SoldCount      int64 `gorm:"column:sold_count"`
	DisabledCount  int64 `gorm:"column:disabled_count"`
}

type cardProjection struct {
	ID              snowflake.ID  `gorm:"column:id"`
	SKUID           snowflake.ID  `gorm:"column:sku_id"`
	BatchID         snowflake.ID  `gorm:"column:batch_id"`
	Status          int16         `gorm:"column:status"`
	OrderItemID     *snowflake.ID `gorm:"column:order_item_id"`
	ProductID       snowflake.ID  `gorm:"column:product_id"`
	ProductName     string        `gorm:"column:product_name"`
	SKUName         string        `gorm:"column:sku_name"`
	SKUCode         string        `gorm:"column:sku_code"`
	BatchSourceName string        `gorm:"column:batch_source_name"`
	OrderID         *snowflake.ID `gorm:"column:order_id"`
	OrderNo         string        `gorm:"column:order_no"`
	CreateTime      time.Time     `gorm:"column:create_time"`
	SoldTime        *time.Time    `gorm:"column:sold_time"`
	ContentHash     string        `gorm:"column:content_hash"`
}

type batchProjection struct {
	ID          snowflake.ID `gorm:"column:id"`
	SKUID       snowflake.ID `gorm:"column:sku_id"`
	SourceName  string       `gorm:"column:source_name"`
	CardCount   int32        `gorm:"column:card_count"`
	CreateTime  time.Time    `gorm:"column:create_time"`
	ProductID   snowflake.ID `gorm:"column:product_id"`
	ProductName string       `gorm:"column:product_name"`
	SKUName     string       `gorm:"column:sku_name"`
	SKUCode     string       `gorm:"column:sku_code"`
}

func (p cardProjection) toProto() *v1.CardSummary {
	out := &v1.CardSummary{
		Id:              p.ID.String(),
		SkuId:           p.SKUID.String(),
		BatchId:         p.BatchID.String(),
		MaskedContent:   "******",
		Status:          int32(p.Status),
		ProductId:       p.ProductID.String(),
		ProductName:     p.ProductName,
		SkuName:         p.SKUName,
		SkuCode:         p.SKUCode,
		BatchSourceName: p.BatchSourceName,
		OrderNo:         p.OrderNo,
	}
	if p.OrderItemID != nil {
		out.OrderItemId = p.OrderItemID.String()
	}
	if p.OrderID != nil {
		out.OrderId = p.OrderID.String()
	}
	if !p.CreateTime.IsZero() {
		out.CreateTime = p.CreateTime.UTC().Format(time.RFC3339Nano)
	}
	if p.SoldTime != nil {
		out.SoldTime = p.SoldTime.UTC().Format(time.RFC3339Nano)
	}
	return out
}

func parseTimeWindow(fromRaw, toRaw string) (time.Time, time.Time, error) {
	var from, to time.Time
	var err error
	if fromRaw != "" {
		from, err = time.Parse(time.RFC3339Nano, fromRaw)
		_, offset := from.Zone()
		if err != nil || offset != 0 {
			return from, to, domain.Invalid()
		}
		from = from.UTC()
	}
	if toRaw != "" {
		to, err = time.Parse(time.RFC3339Nano, toRaw)
		_, offset := to.Zone()
		if err != nil || offset != 0 {
			return from, to, domain.Invalid()
		}
		to = to.UTC()
	}
	if !from.IsZero() && !to.IsZero() && !to.After(from) {
		return from, to, domain.Invalid()
	}
	return from, to, nil
}

func readLowStockThreshold(s *domain.Session) (int32, error) {
	threshold := catalog.DefaultBuyerLowStockThreshold
	var policy model.ShopPolicy
	err := s.Live("shop_policy").Where("status = 1").Take(&policy).Error
	if err == nil {
		if policy.LowStockThreshold >= catalog.MinBuyerLowStockThreshold && policy.LowStockThreshold <= catalog.MaxBuyerLowStockThreshold {
			threshold = policy.LowStockThreshold
		}
		return threshold, nil
	}
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return threshold, nil
	}
	return 0, err
}

// ListSKUOptions 单次聚合查询当前租户权限内全部 CARD 商品规格、生效交付配置与库存分布。
func (i Service) ListSKUOptions(ctx context.Context, r *v1.InventorySKUOptionsRequest) (*v1.InventorySKUOptions, error) {
	if r == nil {
		return nil, domain.Invalid()
	}
	productID, err := domain.OptionalID(r.ProductId)
	if err != nil {
		return nil, err
	}
	s, err := domain.Open(ctx, i.DB, i.Tenant)
	if err != nil {
		return nil, err
	}
	lowStockThreshold, err := readLowStockThreshold(s)
	if err != nil {
		return nil, err
	}

	cardAgg := s.DB.Table("blade_commerce_card").
		Select(
			"sku_id, "+
				"COALESCE(SUM(CASE WHEN status = 1 THEN 1 ELSE 0 END), 0) AS available_count, "+
				"COALESCE(SUM(CASE WHEN status = 2 THEN 1 ELSE 0 END), 0) AS sold_count, "+
				"COALESCE(SUM(CASE WHEN status = 3 THEN 1 ELSE 0 END), 0) AS disabled_count",
		).
		Where("tenant_id = ? AND is_deleted = 0", s.Tenant)
	if productID != nil {
		cardAgg = cardAgg.Where(
			"sku_id IN (SELECT id FROM blade_commerce_sku WHERE tenant_id = ? AND product_id = ? AND is_deleted = 0)",
			s.Tenant, *productID,
		)
	}
	cardAgg = cardAgg.Group("sku_id")

	q := s.DB.Table("blade_commerce_sku AS sku").
		Joins("JOIN blade_commerce_product AS p ON p.id = sku.product_id AND p.tenant_id = sku.tenant_id AND p.is_deleted = 0").
		Joins("LEFT JOIN (?) AS c ON c.sku_id = sku.id", cardAgg).
		Where("sku.tenant_id = ? AND sku.is_deleted = 0 AND p.tenant_id = ? AND p.is_deleted = 0 AND p.delivery_type = ?", s.Tenant, s.Tenant, model.DeliveryCard)
	q = domain.Scope(ctx, q, "p.create_dept", "p.create_user")
	if productID != nil {
		q = q.Where("p.id = ?", *productID)
	}

	var rows []skuOptionRow
	err = q.Select(
		"p.id AS product_id, p.code AS product_code, p.name AS product_name, p.status AS product_status, p.sort AS product_sort, " +
			"p.usage_button_text AS prod_usage_button_text, p.redeem_url AS prod_redeem_url, p.usage_guide AS prod_usage_guide, " +
			"p.notice_mode AS prod_notice_mode, p.exchange_notice AS prod_exchange_notice, p.refundable AS prod_refundable, p.card_format_json AS prod_card_format_json, " +
			"sku.id AS sku_id, sku.code AS sku_code, sku.name AS sku_name, sku.status AS sku_status, sku.sort AS sku_sort, sku.points_price AS points_price, " +
			"sku.usage_button_text AS sku_usage_button_text, sku.redeem_url AS sku_redeem_url, sku.usage_guide_mode AS sku_usage_guide_mode, " +
			"sku.usage_guide AS sku_usage_guide, sku.notice_mode AS sku_notice_mode, sku.exchange_notice AS sku_exchange_notice, " +
			"sku.card_format_mode AS sku_card_format_mode, sku.card_format_json AS sku_card_format_json, " +
			"COALESCE(c.available_count, 0) AS available_count, " +
			"COALESCE(c.sold_count, 0) AS sold_count, " +
			"COALESCE(c.disabled_count, 0) AS disabled_count",
	).
		Order("p.sort ASC, p.id ASC, sku.sort ASC, sku.id ASC").
		Scan(&rows).Error
	if err != nil {
		return nil, err
	}

	out := &v1.InventorySKUOptions{
		Records:           make([]*v1.InventorySKUOption, 0, len(rows)),
		LowStockThreshold: lowStockThreshold,
	}
	for _, row := range rows {
		prodModel := model.Product{
			ID:              row.ProductID,
			DeliveryType:    model.DeliveryCard,
			UsageButtonText: row.ProdUsageButtonText,
			RedeemURL:       row.ProdRedeemURL,
			UsageGuide:      row.ProdUsageGuide,
			NoticeMode:      row.ProdNoticeMode,
			ExchangeNotice:  row.ProdExchangeNotice,
			Refundable:      row.ProdRefundable,
			CardFormatJSON:  row.ProdCardFormatJSON,
		}
		skuModel := model.SKU{
			ID:              row.SKUID,
			ProductID:       row.ProductID,
			UsageButtonText: row.SKUUsageButtonText,
			RedeemURL:       row.SKURedeemURL,
			UsageGuideMode:  row.SKUUsageGuideMode,
			UsageGuide:      row.SKUUsageGuide,
			NoticeMode:      row.SKUNoticeMode,
			ExchangeNotice:  row.SKUExchangeNotice,
			CardFormatMode:  row.SKUCardFormatMode,
			CardFormatJSON:  row.SKUCardFormatJSON,
		}
		resolved, err := catalog.ResolveSKUDelivery(prodModel, skuModel, "")
		if err != nil {
			resolved = catalog.ResolvedSKUDelivery{
				UsageButtonText: strings.TrimSpace(row.ProdUsageButtonText),
				RedeemURL:       strings.TrimSpace(row.ProdRedeemURL),
				CardFormat:      catalog.CardFormatSpec{Mode: model.CardFormatPlain},
			}
		}
		stockStatus := catalog.ComputeStockStatus(row.AvailableCount, lowStockThreshold)

		out.TotalSkus++
		out.TotalAvailable += row.AvailableCount
		out.TotalSold += row.SoldCount
		out.TotalDisabled += row.DisabledCount
		if row.SKUStatus == model.SKUEnabled {
			switch stockStatus {
			case catalog.StockStatusOutOfStock:
				out.ZeroStockSkus++
				out.AlertSkuCount++
			case catalog.StockStatusLow:
				out.LowStockSkus++
				out.AlertSkuCount++
			}
		}

		if r.OnlyAlert {
			if row.SKUStatus != model.SKUEnabled || stockStatus == catalog.StockStatusSufficient {
				continue
			}
		}

		hasCustomDelivery := strings.TrimSpace(row.SKUUsageButtonText) != "" ||
			strings.TrimSpace(row.SKURedeemURL) != "" ||
			row.SKUUsageGuideMode == model.SKUUsageGuideCustom ||
			(row.SKUNoticeMode != "" && row.SKUNoticeMode != model.SKUNoticeInherit)
		hasCustomFormat := row.SKUCardFormatMode == model.SKUCardFormatCustom

		out.Records = append(out.Records, &v1.InventorySKUOption{
			ProductId:                row.ProductID.String(),
			ProductCode:              row.ProductCode,
			ProductName:              row.ProductName,
			ProductStatus:            int32(row.ProductStatus),
			SkuId:                    row.SKUID.String(),
			SkuCode:                  row.SKUCode,
			SkuName:                  row.SKUName,
			SkuStatus:                int32(row.SKUStatus),
			PointsPrice:              strconv.FormatInt(row.PointsPrice, 10),
			EffectiveRedeemUrl:       resolved.RedeemURL,
			EffectiveUsageButtonText: resolved.UsageButtonText,
			EffectiveCardFormat:      resolved.CardFormat.ToProto(),
			AvailableCount:           row.AvailableCount,
			SoldCount:                row.SoldCount,
			DisabledCount:            row.DisabledCount,
			StockStatus:              stockStatus,
			HasCustomDelivery:        hasCustomDelivery,
			HasCustomFormat:          hasCustomFormat,
		})
	}
	return out, nil
}

func cardBaseQuery(ctx context.Context, s *domain.Session) *gorm.DB {
	q := s.DB.Table("blade_commerce_card AS c").
		Joins("JOIN blade_commerce_sku AS sku ON sku.id = c.sku_id AND sku.tenant_id = c.tenant_id AND sku.is_deleted = 0").
		Joins("JOIN blade_commerce_product AS p ON p.id = sku.product_id AND p.tenant_id = c.tenant_id AND p.is_deleted = 0").
		Joins("LEFT JOIN blade_commerce_card_batch AS b ON b.id = c.batch_id AND b.tenant_id = c.tenant_id AND b.is_deleted = 0").
		Joins("LEFT JOIN blade_commerce_order_item AS oi ON oi.id = c.order_item_id AND oi.tenant_id = c.tenant_id").
		Joins("LEFT JOIN blade_commerce_order AS o ON o.id = oi.order_id AND o.tenant_id = c.tenant_id AND o.is_deleted = 0").
		Where("c.tenant_id = ? AND c.is_deleted = 0 AND p.delivery_type = ?", s.Tenant, model.DeliveryCard)
	q = domain.Scope(ctx, q, "p.create_dept", "p.create_user")
	q = domain.Scope(ctx, q, "c.create_dept", "c.create_user")
	return q
}

// ListCards 只查询掩码投影及状态分布统计，绝不返回明文、密文或摘要。
func (i Service) ListCards(ctx context.Context, r *v1.InventoryListRequest) (*v1.CardList, error) {
	if r == nil || r.Status < 0 || r.Status > 3 || len(r.OrderNo) > 32 {
		return nil, domain.Invalid()
	}
	page, size, err := domain.Page(r.Current, r.Size)
	if err != nil {
		return nil, err
	}
	productID, err := domain.OptionalID(r.ProductId)
	if err != nil {
		return nil, err
	}
	skuID, err := domain.OptionalID(r.SkuId)
	if err != nil {
		return nil, err
	}
	batchID, err := domain.OptionalID(r.BatchId)
	if err != nil {
		return nil, err
	}
	from, to, err := parseTimeWindow(r.FromTime, r.ToTime)
	if err != nil {
		return nil, err
	}
	s, err := domain.Open(ctx, i.DB, i.Tenant)
	if err != nil {
		return nil, err
	}

	q := cardBaseQuery(ctx, s)
	if productID != nil {
		q = q.Where("p.id = ?", *productID)
	}
	if skuID != nil {
		q = q.Where("c.sku_id = ?", *skuID)
	}
	if batchID != nil {
		q = q.Where("c.batch_id = ?", *batchID)
	}
	if orderNo := strings.TrimSpace(r.OrderNo); orderNo != "" {
		q = q.Where("o.order_no = ?", orderNo)
	}
	if !from.IsZero() {
		q = q.Where("c.create_time >= ?", from)
	}
	if !to.IsZero() {
		q = q.Where("c.create_time < ?", to)
	}

	var statusRow struct {
		AllCount       int64 `gorm:"column:all_count"`
		AvailableCount int64 `gorm:"column:available_count"`
		SoldCount      int64 `gorm:"column:sold_count"`
		DisabledCount  int64 `gorm:"column:disabled_count"`
	}
	if err := q.Session(&gorm.Session{}).Select(
		"COUNT(*) AS all_count, " +
			"COALESCE(SUM(CASE WHEN c.status = 1 THEN 1 ELSE 0 END), 0) AS available_count, " +
			"COALESCE(SUM(CASE WHEN c.status = 2 THEN 1 ELSE 0 END), 0) AS sold_count, " +
			"COALESCE(SUM(CASE WHEN c.status = 3 THEN 1 ELSE 0 END), 0) AS disabled_count",
	).Scan(&statusRow).Error; err != nil {
		return nil, err
	}

	statusCounts := &v1.CardStatusCounts{
		All:       statusRow.AllCount,
		Available: statusRow.AvailableCount,
		Sold:      statusRow.SoldCount,
		Disabled:  statusRow.DisabledCount,
	}

	if r.Status > 0 {
		q = q.Where("c.status = ?", r.Status)
	}

	out := &v1.CardList{
		Current:      page,
		Size:         size,
		Records:      []*v1.CardSummary{},
		StatusCounts: statusCounts,
	}
	if err := q.Session(&gorm.Session{}).Count(&out.Total).Error; err != nil {
		return nil, err
	}
	if out.Total == 0 {
		return out, nil
	}

	var rows []cardProjection
	err = q.Select(
		"c.id AS id, c.sku_id AS sku_id, c.batch_id AS batch_id, c.status AS status, c.order_item_id AS order_item_id, " +
			"p.id AS product_id, p.name AS product_name, sku.name AS sku_name, sku.code AS sku_code, " +
			"COALESCE(b.source_name, '') AS batch_source_name, o.id AS order_id, COALESCE(o.order_no, '') AS order_no, " +
			"c.create_time AS create_time, c.sold_time AS sold_time",
	).
		Order("c.id DESC").
		Offset(int(page-1) * int(size)).
		Limit(int(size)).
		Scan(&rows).Error
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		out.Records = append(out.Records, row.toProto())
	}
	return out, nil
}

// ListBatches 返回授权范围内的导入批次分页，附带商品/规格名称及可售/已售/停用分布计数。
func (i Service) ListBatches(ctx context.Context, r *v1.InventoryListRequest) (*v1.BatchList, error) {
	if r == nil || r.BatchId != "" || r.Status != 0 || r.OrderNo != "" || r.FromTime != "" || r.ToTime != "" {
		return nil, domain.Invalid()
	}
	page, size, err := domain.Page(r.Current, r.Size)
	if err != nil {
		return nil, err
	}
	productID, err := domain.OptionalID(r.ProductId)
	if err != nil {
		return nil, err
	}
	skuID, err := domain.OptionalID(r.SkuId)
	if err != nil {
		return nil, err
	}
	s, err := domain.Open(ctx, i.DB, i.Tenant)
	if err != nil {
		return nil, err
	}

	q := s.DB.Table("blade_commerce_card_batch AS b").
		Joins("JOIN blade_commerce_sku AS sku ON sku.id = b.sku_id AND sku.tenant_id = b.tenant_id AND sku.is_deleted = 0").
		Joins("JOIN blade_commerce_product AS p ON p.id = sku.product_id AND p.tenant_id = b.tenant_id AND p.is_deleted = 0").
		Where("b.tenant_id = ? AND b.is_deleted = 0 AND p.delivery_type = ?", s.Tenant, model.DeliveryCard)
	q = domain.Scope(ctx, q, "p.create_dept", "p.create_user")
	q = domain.Scope(ctx, q, "b.create_dept", "b.create_user")
	if productID != nil {
		q = q.Where("p.id = ?", *productID)
	}
	if skuID != nil {
		q = q.Where("b.sku_id = ?", *skuID)
	}

	out := &v1.BatchList{Current: page, Size: size, Records: []*v1.BatchSummary{}}
	if err := q.Session(&gorm.Session{}).Count(&out.Total).Error; err != nil {
		return nil, err
	}
	if out.Total == 0 {
		return out, nil
	}

	var rows []batchProjection
	if err := q.Select(
		"b.id AS id, b.sku_id AS sku_id, b.source_name AS source_name, b.card_count AS card_count, b.create_time AS create_time, " +
			"p.id AS product_id, p.name AS product_name, sku.name AS sku_name, sku.code AS sku_code",
	).
		Order("b.create_time DESC, b.id DESC").
		Offset(int(page-1) * int(size)).
		Limit(int(size)).
		Scan(&rows).Error; err != nil {
		return nil, err
	}

	batchIDs := make([]snowflake.ID, 0, len(rows))
	for _, row := range rows {
		batchIDs = append(batchIDs, row.ID)
	}
	type batchCountRow struct {
		BatchID        snowflake.ID `gorm:"column:batch_id"`
		AvailableCount int64        `gorm:"column:available_count"`
		SoldCount      int64        `gorm:"column:sold_count"`
		DisabledCount  int64        `gorm:"column:disabled_count"`
	}
	countsByBatch := make(map[snowflake.ID]batchCountRow, len(batchIDs))
	if len(batchIDs) > 0 {
		var countRows []batchCountRow
		cq := s.Live("card").
			Select(
				"batch_id, "+
					"COALESCE(SUM(CASE WHEN status = 1 THEN 1 ELSE 0 END), 0) AS available_count, "+
					"COALESCE(SUM(CASE WHEN status = 2 THEN 1 ELSE 0 END), 0) AS sold_count, "+
					"COALESCE(SUM(CASE WHEN status = 3 THEN 1 ELSE 0 END), 0) AS disabled_count",
			).
			Where("batch_id IN ?", batchIDs)
		cq = domain.CatalogScope(ctx, cq)
		if err := cq.Group("batch_id").Scan(&countRows).Error; err != nil {
			return nil, err
		}
		for _, cr := range countRows {
			countsByBatch[cr.BatchID] = cr
		}
	}

	for _, row := range rows {
		c := countsByBatch[row.ID]
		out.Records = append(out.Records, &v1.BatchSummary{
			Id:             row.ID.String(),
			SkuId:          row.SKUID.String(),
			SourceName:     row.SourceName,
			CardCount:      row.CardCount,
			CreateTime:     row.CreateTime.UTC().Format(time.RFC3339Nano),
			ProductId:      row.ProductID.String(),
			ProductName:    row.ProductName,
			SkuName:        row.SKUName,
			SkuCode:        row.SKUCode,
			AvailableCount: c.AvailableCount,
			SoldCount:      c.SoldCount,
			DisabledCount:  c.DisabledCount,
		})
	}
	return out, nil
}

func loadEnrichedBatch(ctx context.Context, s *domain.Session, batchID snowflake.ID) (*v1.BatchSummary, error) {
	var row batchProjection
	q := s.DB.Table("blade_commerce_card_batch AS b").
		Joins("JOIN blade_commerce_sku AS sku ON sku.id = b.sku_id AND sku.tenant_id = b.tenant_id AND sku.is_deleted = 0").
		Joins("JOIN blade_commerce_product AS p ON p.id = sku.product_id AND p.tenant_id = b.tenant_id AND p.is_deleted = 0").
		Where("b.tenant_id = ? AND b.is_deleted = 0 AND b.id = ?", s.Tenant, batchID)
	q = domain.Scope(ctx, q, "p.create_dept", "p.create_user")
	q = domain.Scope(ctx, q, "b.create_dept", "b.create_user")
	err := q.Select(
		"b.id AS id, b.sku_id AS sku_id, b.source_name AS source_name, b.card_count AS card_count, b.create_time AS create_time, " +
			"p.id AS product_id, p.name AS product_name, sku.name AS sku_name, sku.code AS sku_code",
	).Take(&row).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			var b model.CardBatch
			if e := domain.CatalogScope(ctx, s.Live("card_batch")).Where("id = ?", batchID).Take(&b).Error; e != nil {
				return nil, e
			}
			return batchVO(b), nil
		}
		return nil, err
	}
	var countRow struct {
		AvailableCount int64 `gorm:"column:available_count"`
		SoldCount      int64 `gorm:"column:sold_count"`
		DisabledCount  int64 `gorm:"column:disabled_count"`
	}
	if err := s.Live("card").
		Select(
			"COALESCE(SUM(CASE WHEN status = 1 THEN 1 ELSE 0 END), 0) AS available_count, "+
				"COALESCE(SUM(CASE WHEN status = 2 THEN 1 ELSE 0 END), 0) AS sold_count, "+
				"COALESCE(SUM(CASE WHEN status = 3 THEN 1 ELSE 0 END), 0) AS disabled_count",
		).
		Where("batch_id = ?", batchID).
		Scan(&countRow).Error; err != nil {
		return nil, err
	}
	return &v1.BatchSummary{
		Id:             row.ID.String(),
		SkuId:          row.SKUID.String(),
		SourceName:     row.SourceName,
		CardCount:      row.CardCount,
		CreateTime:     row.CreateTime.UTC().Format(time.RFC3339Nano),
		ProductId:      row.ProductID.String(),
		ProductName:    row.ProductName,
		SkuName:        row.SKUName,
		SkuCode:        row.SKUCode,
		AvailableCount: countRow.AvailableCount,
		SoldCount:      countRow.SoldCount,
		DisabledCount:  countRow.DisabledCount,
	}, nil
}

// LookupByContent 仅在服务端内存计算 HMAC 盲索引定位活跃卡密（is_deleted=0），严禁返回或记录明文。
func (i Service) LookupByContent(ctx context.Context, r *v1.LookupCardByContentRequest) (*v1.LookupCardResult, error) {
	if r == nil {
		return nil, domain.Invalid()
	}
	if i.Keys == nil {
		return nil, domain.Fail(xerr.CommerceKeyUnavailable)
	}
	trimmed := strings.Trim(r.CardContent, " \t\r\n")
	if trimmed == "" || !utf8.ValidString(trimmed) || len(trimmed) > 512 || strings.IndexFunc(trimmed, unicode.IsControl) >= 0 {
		return nil, domain.Invalid()
	}
	productID, err := domain.OptionalID(r.ProductId)
	if err != nil {
		return nil, err
	}
	skuID, err := domain.OptionalID(r.SkuId)
	if err != nil {
		return nil, err
	}
	s, err := domain.Open(ctx, i.DB, i.Tenant)
	if err != nil {
		return nil, err
	}

	skuQuery := s.DB.Table("blade_commerce_sku AS sku").
		Joins("JOIN blade_commerce_product AS p ON p.id = sku.product_id AND p.tenant_id = sku.tenant_id AND p.is_deleted = 0").
		Where("sku.tenant_id = ? AND sku.is_deleted = 0 AND p.tenant_id = ? AND p.is_deleted = 0 AND p.delivery_type = ?", s.Tenant, s.Tenant, model.DeliveryCard)
	skuQuery = domain.Scope(ctx, skuQuery, "p.create_dept", "p.create_user")
	if productID != nil {
		skuQuery = skuQuery.Where("p.id = ?", *productID)
	}
	if skuID != nil {
		skuQuery = skuQuery.Where("sku.id = ?", *skuID)
	}
	var candidateSKUs []snowflake.ID
	if err := skuQuery.Order("sku.id ASC").Pluck("sku.id", &candidateSKUs).Error; err != nil {
		return nil, err
	}
	out := &v1.LookupCardResult{Records: []*v1.CardSummary{}}
	if len(candidateSKUs) == 0 {
		return out, nil
	}

	hashBySKU := make(map[snowflake.ID]string, len(candidateSKUs))
	hashes := make([]string, 0, len(candidateSKUs))
	for _, cid := range candidateSKUs {
		h := i.Keys.Hash(s.Tenant, cid, trimmed)
		hashBySKU[cid] = h
		hashes = append(hashes, h)
	}

	for start := 0; start < len(candidateSKUs); start += queryChunkSize {
		end := min(start+queryChunkSize, len(candidateSKUs))
		var rows []cardProjection
		q := cardBaseQuery(ctx, s).
			Where("c.sku_id IN ? AND c.content_hash IN ?", candidateSKUs[start:end], hashes[start:end])
		if productID != nil {
			q = q.Where("p.id = ?", *productID)
		}
		if err := q.Select(
			"c.id AS id, c.sku_id AS sku_id, c.batch_id AS batch_id, c.status AS status, c.order_item_id AS order_item_id, " +
				"p.id AS product_id, p.name AS product_name, sku.name AS sku_name, sku.code AS sku_code, " +
				"COALESCE(b.source_name, '') AS batch_source_name, o.id AS order_id, COALESCE(o.order_no, '') AS order_no, " +
				"c.create_time AS create_time, c.sold_time AS sold_time, c.content_hash AS content_hash",
		).Order("c.id DESC").Scan(&rows).Error; err != nil {
			return nil, err
		}
		for _, row := range rows {
			expected, ok := hashBySKU[row.SKUID]
			if !ok || !hmac.Equal([]byte(row.ContentHash), []byte(expected)) {
				continue
			}
			out.Records = append(out.Records, row.toProto())
		}
	}
	return out, nil
}
