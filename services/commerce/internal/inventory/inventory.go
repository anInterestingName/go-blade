// Package inventory 实现整批校验、幂等导入、掩码查询和同事务库存选择。
package inventory

import (
	"context"
	"crypto/hmac"
	"io"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/excel"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/validator"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/catalog"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/persistence"
	"gorm.io/gorm"
)

// Service 持有库存连接与不可临时生成的密钥环。
type Service struct {
	// DB 是商城数据库。
	DB *gorm.DB
	// Tenant 是经营租户。
	Tenant string
	// Keys 是持久卡密密钥环。
	Keys *Keyring
}

type csvRow struct {
	// Content 保存仅用于校验的内存卡密。
	Content string `excel:"column:卡密;index:0" validate:"required" label:"卡密"`
}

// ReadCSV 复用excel解析UTF-8/BOM文件，只返回安全解析失败而不回显正文。
func ReadCSV(ctx context.Context, r io.Reader) ([]string, error) {
	data, e := io.ReadAll(io.LimitReader(r, 3*1024*1024+1))
	if e != nil || len(data) > 3*1024*1024 || !utf8.Valid(data) {
		return nil, domain.Fail(xerr.CommerceImportInvalid)
	}
	result, e := excel.Import[csvRow](ctx, strings.NewReader(string(data)))
	if e != nil || result.HasErrors() || len(result.Records) < 1 || len(result.Records) > 5000 {
		return nil, domain.Fail(xerr.CommerceImportInvalid)
	}
	rows := make([]string, 0, len(result.Records))
	for _, row := range result.Records {
		rows = append(rows, row.Content)
	}
	return rows, nil
}

func normalize(ctx context.Context, contents []string) ([]string, *v1.CardPreview, error) {
	if len(contents) == 0 || len(contents) > 5000 {
		return nil, nil, domain.Fail(xerr.CommerceImportInvalid)
	}
	out := &v1.CardPreview{Valid: true, Count: int32(len(contents)), Errors: []*v1.ImportIssue{}}
	normalized := make([]string, len(contents))
	seen := map[string]bool{}
	for i, raw := range contents {
		v := strings.Trim(raw, " \t\r\n")
		normalized[i] = v
		code := ""
		if v == "" {
			code = "EMPTY"
		} else if !utf8.ValidString(v) || len(v) > 512 || strings.IndexFunc(v, unicode.IsControl) >= 0 {
			code = "INVALID"
		} else if e := validator.ValidateStruct(ctx, csvRow{Content: v}); e != nil {
			code = "INVALID"
		} else if seen[v] {
			code = "DUPLICATE"
		}
		seen[v] = true
		if code != "" {
			issue(out, i, code)
		}
	}
	return normalized, out, nil
}

func issue(p *v1.CardPreview, row int, code string) {
	p.Valid = false
	p.ErrorCount++
	if len(p.Errors) < 100 {
		p.Errors = append(p.Errors, &v1.ImportIssue{Row: int32(row + 1), Code: code, Message: "此行校验失败，请检查内容或重复记录"})
	}
}

func (i Service) validate(ctx context.Context, s *domain.Session, sku snowflake.ID, contents []string, source string, existing bool) ([]string, *v1.CardPreview, error) {
	if i.Keys == nil {
		return nil, nil, domain.Fail(xerr.CommerceKeyUnavailable)
	}
	if !utf8.ValidString(source) || strings.TrimSpace(source) == "" || utf8.RuneCountInString(source) > 100 || strings.ContainsAny(source, "/\\") || strings.IndexFunc(source, unicode.IsControl) >= 0 {
		return nil, nil, domain.Invalid()
	}
	n, p, e := normalize(ctx, contents)
	if e != nil {
		return nil, nil, e
	}
	if existing && p.Valid {
		hashes := make([]string, len(n))
		for j, v := range n {
			hashes[j] = i.Keys.Hash(s.Tenant, sku, v)
		}
		var cards []struct{ ContentHash string }
		if e := s.Table("card").Select("content_hash").Where("sku_id = ? AND content_hash IN ?", sku, hashes).Find(&cards).Error; e != nil {
			return nil, nil, e
		}
		used := map[string]bool{}
		for _, c := range cards {
			used[c.ContentHash] = true
		}
		for j, h := range hashes {
			if used[h] {
				issue(p, j, "EXISTS")
			}
		}
	}
	if p.Valid {
		p.PreviewDigest = i.Keys.Digest(s.Tenant, sku, source, n)
	}
	return n, p, nil
}

// Preview 在内存校验所有行，预览只有摘要和安全行号，不保留明文。
func (i Service) Preview(ctx context.Context, r *v1.PreviewCardsRequest) (*v1.CardPreview, error) {
	if r == nil {
		return nil, domain.Invalid()
	}
	id, e := domain.ID(r.SkuId)
	if e != nil {
		return nil, e
	}
	s, e := domain.Open(ctx, i.DB, i.Tenant)
	if e != nil {
		return nil, e
	}
	var result *v1.CardPreview
	e = s.Transaction(ctx, func(tx *domain.Session) error {
		p, _, e := catalog.Parent(ctx, tx, id, true)
		if e != nil {
			return e
		}
		if p.DeliveryType != model.DeliveryCard {
			return domain.Invalid()
		}
		_, result, e = i.validate(ctx, tx, id, r.Contents, r.SourceName, true)
		return e
	})
	return result, e
}

func batchVO(b model.CardBatch) *v1.BatchSummary {
	return &v1.BatchSummary{Id: b.ID.String(), SkuId: b.SKUID.String(), SourceName: b.SourceName, CardCount: b.CardCount, CreateTime: b.CreateTime.UTC().Format(time.RFC3339Nano)}
}

// Import 先回放成功请求，再重新校验并整批原子插入。
func (i Service) Import(ctx context.Context, r *v1.ImportCardsRequest) (*v1.BatchSummary, error) {
	if r == nil {
		return nil, domain.Invalid()
	}
	sku, e := domain.ID(r.SkuId)
	if e != nil {
		return nil, e
	}
	s, e := domain.Open(ctx, i.DB, i.Tenant)
	if e != nil {
		return nil, e
	}
	n, pre, e := i.validate(ctx, s, sku, r.Contents, r.SourceName, false)
	if e != nil {
		return nil, e
	}
	if !pre.Valid || !hmac.Equal([]byte(pre.PreviewDigest), []byte(r.PreviewDigest)) {
		return nil, domain.Fail(xerr.CommerceImportInvalid)
	}
	id, e := s.Command(ctx, "IMPORT_CARDS", r.RequestId, pre.PreviewDigest, "BATCH", func(tx *domain.Session, id snowflake.ID) error {
		p, _, e := catalog.Parent(ctx, tx, sku, true)
		if e != nil {
			return e
		}
		if p.DeliveryType != model.DeliveryCard {
			return domain.Invalid()
		}
		return i.writeBatch(ctx, tx, p.ID, sku, id, r.RequestId, r.SourceName, n)
	})
	if domain.Duplicate(e) {
		e = domain.Fail(xerr.CommerceImportInvalid)
	}
	if e != nil {
		return nil, e
	}
	var b model.CardBatch
	if e := domain.CatalogScope(ctx, s.Live("card_batch")).Where("id = ?", id).Take(&b).Error; e != nil {
		return nil, e
	}
	return batchVO(b), nil
}

// ImportInitial 写入一站式操作的库存。调用者持有商品和规格锁，任一错误使整个写事务回滚。
func (i Service) ImportInitial(ctx context.Context, tx *domain.Session, product, sku snowflake.ID, contents []string) error {
	if len(contents) > 5000 {
		return domain.Fail(xerr.CommerceImportInvalid)
	}
	rows := make([]string, 0, len(contents))
	seen := make(map[string]bool, len(contents))
	for _, content := range contents {
		content = strings.Trim(content, " \t\r\n")
		if content != "" && !seen[content] {
			seen[content] = true
			rows = append(rows, content)
		}
	}
	if len(rows) == 0 {
		return nil
	}
	id := snowflake.NextID()
	return i.writeBatch(ctx, tx, product, sku, id, id.String(), "商品上货", rows)
}

func (i Service) writeBatch(ctx context.Context, tx *domain.Session, product, sku, id snowflake.ID, requestID, source string, contents []string) error {
	rows, checked, err := i.validate(ctx, tx, sku, contents, source, true)
	if err != nil {
		return err
	}
	if !checked.Valid {
		return domain.Fail(xerr.CommerceImportInvalid)
	}
	batch := model.CardBatch{ID: id, SKUID: sku, RequestID: requestID, SourceName: source, ContentDigest: checked.PreviewDigest, CardCount: int32(len(rows))}
	if err := tx.Insert(ctx, &batch); err != nil {
		return err
	}
	cards := make([]model.Card, 0, len(rows))
	for _, content := range rows {
		card, err := i.Keys.Encrypt(tx.Tenant, product, sku, content)
		if err != nil {
			return err
		}
		card.BatchID = id
		cards = append(cards, card)
	}
	if err := persistence.New(tx.DB, tx.Tenant).CreateCards(ctx, cards); domain.Duplicate(err) {
		return domain.Fail(xerr.CommerceImportInvalid)
	} else {
		return err
	}
}

// Select 锁定指定SKU下按ID排序的全部待售份数，提交前认证每张密文。
func (i Service) Select(ctx context.Context, s *domain.Session, p *model.Product, sku *model.SKU, quantity int32) ([]model.Card, error) {
	var rows []model.Card
	if e := domain.Lock(s.Live("card").Where("sku_id = ? AND status = 1", sku.ID).Order("id").Limit(int(quantity))).Find(&rows).Error; e != nil {
		return nil, e
	}
	if len(rows) != int(quantity) {
		return nil, domain.Fail(xerr.CommerceStockInsufficient)
	}
	for _, row := range rows {
		if _, e := i.Keys.Decrypt(s.Tenant, p.ID, row); e != nil {
			return nil, e
		}
	}
	return rows, nil
}

// Sell 仅允许可售卡在原事务内一次转为已售，逐张检查受影响行数。
func Sell(ctx context.Context, s *domain.Session, c model.Card, item snowflake.ID) error {
	q := s.Live("card").Where("id = ? AND sku_id = ? AND status = 1 AND order_item_id IS NULL", c.ID, c.SKUID).Updates(s.Updates(map[string]any{"status": 2, "order_item_id": item, "sold_time": domain.Now()}))
	if q.Error != nil {
		return q.Error
	}
	if q.RowsAffected != 1 {
		return domain.Fail(xerr.CommerceConflict)
	}
	return nil
}

// SetStatus 只能可售与停用互换，已售库存永不回退。
func (i Service) SetStatus(ctx context.Context, r *v1.SetCardStatusRequest) (*v1.MutationResult, error) {
	if r == nil || (r.Status != 1 && r.Status != 3) {
		return nil, domain.Invalid()
	}
	id, e := domain.ID(r.Id)
	if e != nil {
		return nil, e
	}
	s, e := domain.Open(ctx, i.DB, i.Tenant)
	if e != nil {
		return nil, e
	}
	e = s.Transaction(ctx, func(tx *domain.Session) error {
		var pre model.Card
		if e := domain.CatalogScope(ctx, tx.Live("card")).Where("id = ?", id).Take(&pre).Error; e != nil {
			return e
		}
		if _, _, e := catalog.Parent(ctx, tx, pre.SKUID, true); e != nil {
			return e
		}
		var card model.Card
		if e := domain.Lock(tx.Live("card").Where("id = ? AND status IN (1,3)", id)).Take(&card).Error; e != nil {
			return e
		}
		if card.Status == int16(r.Status) {
			return nil
		}
		q := tx.Live("card").Where("id = ? AND status = ? AND order_item_id IS NULL", id, card.Status).Updates(tx.Updates(map[string]any{"status": r.Status}))
		if q.Error != nil {
			return q.Error
		}
		if q.RowsAffected != 1 {
			return domain.Fail(xerr.CommerceConflict)
		}
		return nil
	})
	if e != nil {
		return nil, e
	}
	return &v1.MutationResult{Id: id.String()}, nil
}

func filters(q *gorm.DB, r *v1.InventoryListRequest) (*gorm.DB, error) {
	if r.SkuId != "" {
		id, e := domain.ID(r.SkuId)
		if e != nil {
			return nil, e
		}
		q = q.Where("sku_id = ?", id)
	}
	if r.BatchId != "" {
		id, e := domain.ID(r.BatchId)
		if e != nil {
			return nil, e
		}
		q = q.Where("batch_id = ?", id)
	}
	if r.Status > 0 {
		q = q.Where("status = ?", r.Status)
	}
	return q, nil
}

func visibleInventory(ctx context.Context, s *domain.Session, table string) *gorm.DB {
	products := domain.CatalogScope(ctx, s.Live("product")).Select("id")
	skus := s.Live("sku").Select("id").Where("product_id IN (?)", products)
	return domain.CatalogScope(ctx, s.Live(table)).Where("sku_id IN (?)", skus)
}

// ListCards 只查询掩码投影，不返回密文、摘要或密钥版本。
func (i Service) ListCards(ctx context.Context, r *v1.InventoryListRequest) (*v1.CardList, error) {
	if r == nil || r.Status < 0 || r.Status > 3 {
		return nil, domain.Invalid()
	}
	page, size, e := domain.Page(r.Current, r.Size)
	if e != nil {
		return nil, e
	}
	s, e := domain.Open(ctx, i.DB, i.Tenant)
	if e != nil {
		return nil, e
	}
	q, e := filters(visibleInventory(ctx, s, "card"), r)
	if e != nil {
		return nil, e
	}
	out := &v1.CardList{Current: page, Size: size, Records: []*v1.CardSummary{}}
	if e := q.Count(&out.Total).Error; e != nil {
		return nil, e
	}
	var rows []model.Card
	if e := q.Select("id,sku_id,batch_id,status,order_item_id").Order("id").Offset(int(page-1) * int(size)).Limit(int(size)).Find(&rows).Error; e != nil {
		return nil, e
	}
	for _, r := range rows {
		v := &v1.CardSummary{Id: r.ID.String(), SkuId: r.SKUID.String(), BatchId: r.BatchID.String(), Status: int32(r.Status), MaskedContent: "******"}
		if r.OrderItemID != nil {
			v.OrderItemId = r.OrderItemID.String()
		}
		out.Records = append(out.Records, v)
	}
	return out, nil
}

// ListBatches 返回授权范围内的来源和条数，禁止库存专属过滤参数。
func (i Service) ListBatches(ctx context.Context, r *v1.InventoryListRequest) (*v1.BatchList, error) {
	if r == nil || r.BatchId != "" || r.Status != 0 {
		return nil, domain.Invalid()
	}
	page, size, e := domain.Page(r.Current, r.Size)
	if e != nil {
		return nil, e
	}
	s, e := domain.Open(ctx, i.DB, i.Tenant)
	if e != nil {
		return nil, e
	}
	q, e := filters(visibleInventory(ctx, s, "card_batch"), r)
	if e != nil {
		return nil, e
	}
	out := &v1.BatchList{Current: page, Size: size, Records: []*v1.BatchSummary{}}
	if e := q.Count(&out.Total).Error; e != nil {
		return nil, e
	}
	var rows []model.CardBatch
	if e := q.Order("create_time DESC,id DESC").Offset(int(page-1) * int(size)).Limit(int(size)).Find(&rows).Error; e != nil {
		return nil, e
	}
	for _, r := range rows {
		out.Records = append(out.Records, batchVO(r))
	}
	return out, nil
}
