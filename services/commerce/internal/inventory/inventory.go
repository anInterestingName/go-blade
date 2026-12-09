// Package inventory 实现整批校验、幂等导入、掩码查询、批量管控与同事务库存选择。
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

const (
	// maxImportRows 是单次预览/导入允许的最大卡密行数。
	maxImportRows = 5000
	// queryChunkSize 是 SQL IN 查询的分块大小，兼顾 PostgreSQL 与 SQLite 参数上限。
	queryChunkSize = 500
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
	if e != nil || result.HasErrors() || len(result.Records) < 1 || len(result.Records) > maxImportRows {
		return nil, domain.Fail(xerr.CommerceImportInvalid)
	}
	rows := make([]string, 0, len(result.Records))
	for _, row := range result.Records {
		rows = append(rows, row.Content)
	}
	return rows, nil
}

func normalizeSourceName(raw string) (string, error) {
	if !utf8.ValidString(raw) || strings.ContainsAny(raw, "/\\") || strings.IndexFunc(raw, unicode.IsControl) >= 0 {
		return "", domain.Invalid()
	}
	source := strings.TrimSpace(raw)
	if source == "" || utf8.RuneCountInString(source) > 100 {
		return "", domain.Invalid()
	}
	return source, nil
}

func resolveStrictFormat(flag *bool) bool {
	if flag == nil {
		return true
	}
	return *flag
}

func normalize(ctx context.Context, contents []string) ([]string, *v1.CardPreview, error) {
	if len(contents) == 0 || len(contents) > maxImportRows {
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
		msg := "此行校验失败，请检查内容或重复记录"
		if code == "FORMAT_MISMATCH" {
			msg = "此行卡密格式与规格模板不匹配，请检查分隔符或必填分段"
		}
		p.Errors = append(p.Errors, &v1.ImportIssue{Row: int32(row + 1), Code: code, Message: msg})
	}
}

func (i Service) validateImport(
	ctx context.Context,
	s *domain.Session,
	sku snowflake.ID,
	contents []string,
	source string,
	cardFormat catalog.CardFormatSpec,
	skipDuplicates bool,
	strictFormat bool,
	checkExisting bool,
) ([]string, *v1.CardPreview, error) {
	if i.Keys == nil {
		return nil, nil, domain.Fail(xerr.CommerceKeyUnavailable)
	}
	if _, err := normalizeSourceName(source); err != nil {
		return nil, nil, err
	}
	if len(contents) == 0 || len(contents) > maxImportRows {
		return nil, nil, domain.Fail(xerr.CommerceImportInvalid)
	}

	out := &v1.CardPreview{
		Valid:  true,
		Count:  int32(len(contents)),
		Errors: []*v1.ImportIssue{},
	}
	normalized := make([]string, len(contents))
	rowIssues := make([]string, len(contents))
	seen := make(map[string]bool, len(contents))

	for idx, raw := range contents {
		v := strings.Trim(raw, " \t\r\n")
		normalized[idx] = v
		if v == "" {
			rowIssues[idx] = "EMPTY"
			issue(out, idx, "EMPTY")
			continue
		}
		if !utf8.ValidString(v) || len(v) > 512 || strings.IndexFunc(v, unicode.IsControl) >= 0 {
			rowIssues[idx] = "INVALID"
			issue(out, idx, "INVALID")
			continue
		}
		if e := validator.ValidateStruct(ctx, csvRow{Content: v}); e != nil {
			rowIssues[idx] = "INVALID"
			issue(out, idx, "INVALID")
			continue
		}
		if seen[v] {
			if skipDuplicates {
				rowIssues[idx] = "SKIP_DUPLICATE"
				out.SkippedDuplicateCount++
			} else {
				rowIssues[idx] = "DUPLICATE"
				issue(out, idx, "DUPLICATE")
			}
			continue
		}
		seen[v] = true
	}

	if checkExisting {
		hashes := make([]string, len(contents))
		uniqueHashes := make([]string, 0, len(contents))
		seenHash := make(map[string]bool, len(contents))
		for idx, v := range normalized {
			if rowIssues[idx] != "" {
				continue
			}
			h := i.Keys.Hash(s.Tenant, sku, v)
			hashes[idx] = h
			if !seenHash[h] {
				seenHash[h] = true
				uniqueHashes = append(uniqueHashes, h)
			}
		}
		existingSet := make(map[string]bool, len(uniqueHashes))
		for start := 0; start < len(uniqueHashes); start += queryChunkSize {
			end := min(start+queryChunkSize, len(uniqueHashes))
			var cards []struct {
				ContentHash string `gorm:"column:content_hash"`
			}
			if e := s.Live("card").Select("content_hash").Where("sku_id = ? AND content_hash IN ?", sku, uniqueHashes[start:end]).Find(&cards).Error; e != nil {
				return nil, nil, e
			}
			for _, c := range cards {
				existingSet[c.ContentHash] = true
			}
		}
		for idx, h := range hashes {
			if rowIssues[idx] != "" || h == "" {
				continue
			}
			if existingSet[h] {
				if skipDuplicates {
					rowIssues[idx] = "SKIP_EXISTS"
					out.SkippedExistsCount++
				} else {
					rowIssues[idx] = "EXISTS"
					issue(out, idx, "EXISTS")
				}
			}
		}
	}

	accepted := make([]string, 0, len(contents))
	for idx, v := range normalized {
		if rowIssues[idx] != "" {
			continue
		}
		if ok, code := catalog.ValidateCardLine(v, cardFormat); !ok {
			if strictFormat {
				rowIssues[idx] = code
				issue(out, idx, code)
				continue
			}
			out.RelaxedFallbackCount++
		}
		accepted = append(accepted, v)
	}

	if len(accepted) == 0 {
		out.Valid = false
		out.AcceptedCount = 0
		out.PreviewDigest = ""
		return accepted, out, nil
	}
	if out.Valid {
		out.AcceptedCount = int32(len(accepted))
		out.PreviewDigest = i.Keys.DigestWithOptions(s.Tenant, sku, source, skipDuplicates, strictFormat, accepted)
	} else {
		out.AcceptedCount = 0
		out.PreviewDigest = ""
	}
	return accepted, out, nil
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
	source, e := normalizeSourceName(r.SourceName)
	if e != nil {
		return nil, e
	}
	s, e := domain.Open(ctx, i.DB, i.Tenant)
	if e != nil {
		return nil, e
	}
	strictFormat := resolveStrictFormat(r.StrictFormat)
	var skuRow model.SKU
	if e := s.Live("sku").Where("id = ?", id).Take(&skuRow).Error; e != nil {
		return nil, e
	}
	var p model.Product
	if e := domain.CatalogScope(ctx, s.Live("product")).Where("id = ?", skuRow.ProductID).Take(&p).Error; e != nil {
		return nil, e
	}
	if p.DeliveryType != model.DeliveryCard {
		return nil, domain.Invalid()
	}
	resolved, e := catalog.ResolveSKUDelivery(p, skuRow, "")
	if e != nil {
		return nil, e
	}
	_, result, e := i.validateImport(ctx, s, id, r.Contents, source, resolved.CardFormat, r.SkipDuplicates, strictFormat, true)
	return result, e
}

func batchVO(b model.CardBatch) *v1.BatchSummary {
	return &v1.BatchSummary{
		Id:         b.ID.String(),
		SkuId:      b.SKUID.String(),
		SourceName: b.SourceName,
		CardCount:  b.CardCount,
		CreateTime: b.CreateTime.UTC().Format(time.RFC3339Nano),
	}
}

// Import 先回放成功请求，再重新校验并整批原子插入。
func (i Service) Import(ctx context.Context, r *v1.ImportCardsRequest) (*v1.BatchSummary, error) {
	if r == nil {
		return nil, domain.Invalid()
	}
	if i.Keys == nil {
		return nil, domain.Fail(xerr.CommerceKeyUnavailable)
	}
	sku, e := domain.ID(r.SkuId)
	if e != nil {
		return nil, e
	}
	source, e := normalizeSourceName(r.SourceName)
	if e != nil {
		return nil, e
	}
	if len(r.Contents) == 0 || len(r.Contents) > maxImportRows || strings.TrimSpace(r.PreviewDigest) == "" {
		return nil, domain.Fail(xerr.CommerceImportInvalid)
	}
	if e := domain.RequestID(r.RequestId); e != nil {
		return nil, e
	}
	s, e := domain.Open(ctx, i.DB, i.Tenant)
	if e != nil {
		return nil, e
	}
	strictFormat := resolveStrictFormat(r.StrictFormat)
	rawNorm := make([]string, len(r.Contents))
	for idx, raw := range r.Contents {
		rawNorm[idx] = strings.Trim(raw, " \t\r\n")
	}
	cmdDigest := i.Keys.RequestDigest(s.Tenant, sku, source, r.PreviewDigest, r.SkipDuplicates, strictFormat, rawNorm)
	if replay, err := s.Replay(ctx, "IMPORT_CARDS", r.RequestId, cmdDigest); replay != nil || err != nil {
		if err != nil {
			return nil, err
		}
		return loadEnrichedBatch(ctx, s, replay.ResultID)
	}

	id, e := s.Command(ctx, "IMPORT_CARDS", r.RequestId, cmdDigest, "BATCH", func(tx *domain.Session, id snowflake.ID) error {
		p, skuRow, e := catalog.Parent(ctx, tx, sku, true)
		if e != nil {
			return e
		}
		if p.DeliveryType != model.DeliveryCard {
			return domain.Invalid()
		}
		resolved, e := catalog.ResolveSKUDelivery(*p, *skuRow, "")
		if e != nil {
			return e
		}
		rows, checked, e := i.validateImport(ctx, tx, sku, r.Contents, source, resolved.CardFormat, r.SkipDuplicates, strictFormat, true)
		if e != nil {
			return e
		}
		if !checked.Valid || len(rows) == 0 || !hmac.Equal([]byte(checked.PreviewDigest), []byte(r.PreviewDigest)) {
			return domain.Fail(xerr.CommerceImportInvalid)
		}
		return i.persistBatch(ctx, tx, p.ID, sku, id, r.RequestId, source, checked.PreviewDigest, rows)
	})
	if domain.Duplicate(e) {
		e = domain.Fail(xerr.CommerceImportInvalid)
	}
	if e != nil {
		return nil, e
	}
	return loadEnrichedBatch(ctx, s, id)
}

// ImportInitial 写入一站式操作的库存。调用者持有商品和规格锁，任一错误使整个写事务回滚。
func (i Service) ImportInitial(ctx context.Context, tx *domain.Session, product, sku snowflake.ID, contents []string) error {
	if len(contents) > maxImportRows {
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
	checkedRows, checked, err := i.validateImport(ctx, tx, sku, rows, "商品上货", catalog.CardFormatSpec{Mode: model.CardFormatPlain}, false, false, true)
	if err != nil {
		return err
	}
	if !checked.Valid || len(checkedRows) == 0 {
		return domain.Fail(xerr.CommerceImportInvalid)
	}
	return i.persistBatch(ctx, tx, product, sku, id, id.String(), "商品上货", checked.PreviewDigest, checkedRows)
}

func (i Service) persistBatch(ctx context.Context, tx *domain.Session, product, sku, id snowflake.ID, requestID, source, contentDigest string, rows []string) error {
	batch := model.CardBatch{
		ID:            id,
		SKUID:         sku,
		RequestID:     requestID,
		SourceName:    source,
		ContentDigest: contentDigest,
		CardCount:     int32(len(rows)),
	}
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

// SellBatch 在原事务内单条批量将可售卡密转为已售，校验全部卡密均成功更新。
func SellBatch(ctx context.Context, s *domain.Session, cardIDs []snowflake.ID, item snowflake.ID) error {
	if s == nil || len(cardIDs) == 0 || item <= 0 {
		return domain.Invalid()
	}
	updates := s.Updates(map[string]any{"status": model.CardSold, "order_item_id": item, "sold_time": domain.Now()})
	var totalAffected int64
	for start := 0; start < len(cardIDs); start += queryChunkSize {
		end := min(start+queryChunkSize, len(cardIDs))
		q := s.Live("card").
			Where("status = ? AND order_item_id IS NULL AND id IN ?", model.CardAvailable, cardIDs[start:end]).
			Updates(updates)
		if q.Error != nil {
			return q.Error
		}
		totalAffected += q.RowsAffected
	}
	if totalAffected != int64(len(cardIDs)) {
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
