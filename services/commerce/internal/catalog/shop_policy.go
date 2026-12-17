// Package catalog 管理商品须知和租户默认策略。
package catalog

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"gorm.io/gorm"
)

const (
	systemExchangeNotice = "请在兑换前核对商品、所需积分和使用条件。\n请按商品说明使用。遇到交付问题，请保留订单号并联系平台。"

	// StockDisplayExact 表示买家端展示卡密精确可用库存数量。
	StockDisplayExact = "exact"
	// StockDisplayLevel 表示买家端仅展示卡密库存状态提示并脱敏精确数量。
	StockDisplayLevel = "level"

	// ShelfDisplayFlat 表示买家端货架按规格平铺展示（默认兼容老习惯）。
	ShelfDisplayFlat = "flat"
	// ShelfDisplayGrouped 表示买家端货架按商品聚合展示。
	ShelfDisplayGrouped = "grouped"

	// StockStatusSufficient 表示卡密库存充足（可用数量大于低库存阈值）。
	StockStatusSufficient = "SUFFICIENT"
	// StockStatusLow 表示卡密库存少量（可用数量在 1 至低库存阈值之间）。
	StockStatusLow = "LOW"
	// StockStatusOutOfStock 表示卡密已售罄（可用数量小于等于 0）。
	StockStatusOutOfStock = "OUT_OF_STOCK"

	// DefaultBuyerLowStockThreshold 是买家端卡密默认低库存阈值。
	DefaultBuyerLowStockThreshold int32 = 5
	// MinBuyerLowStockThreshold 是买家端卡密低库存阈值下限。
	MinBuyerLowStockThreshold int32 = 1
	// MaxBuyerLowStockThreshold 是买家端卡密低库存阈值上限。
	MaxBuyerLowStockThreshold int32 = 999999
)

func normalizeStockDisplayMode(mode string) string {
	if mode == StockDisplayLevel {
		return StockDisplayLevel
	}
	return StockDisplayExact
}

func normalizeBuyerLowStockThreshold(threshold int32) int32 {
	if threshold < MinBuyerLowStockThreshold || threshold > MaxBuyerLowStockThreshold {
		return DefaultBuyerLowStockThreshold
	}
	return threshold
}

func validateStockDisplayPolicy(mode string, threshold int32) (string, int32, error) {
	switch mode {
	case StockDisplayExact, StockDisplayLevel:
	default:
		return "", 0, domain.Invalid()
	}
	if threshold < MinBuyerLowStockThreshold || threshold > MaxBuyerLowStockThreshold {
		return "", 0, domain.Invalid()
	}
	return mode, threshold, nil
}

func normalizeShelfDisplayMode(mode string) string {
	if mode == ShelfDisplayGrouped {
		return ShelfDisplayGrouped
	}
	return ShelfDisplayFlat
}

func validateShelfDisplayMode(mode string) (string, error) {
	switch mode {
	case ShelfDisplayFlat, ShelfDisplayGrouped:
		return mode, nil
	default:
		return "", domain.Invalid()
	}
}

// ComputeStockStatus 根据卡密可用库存与低库存阈值计算三档状态：OUT_OF_STOCK、LOW 或 SUFFICIENT。
func ComputeStockStatus(available int64, threshold int32) string {
	if threshold <= 0 {
		threshold = DefaultBuyerLowStockThreshold
	}
	if available <= 0 {
		return StockStatusOutOfStock
	}
	if available <= int64(threshold) {
		return StockStatusLow
	}
	return StockStatusSufficient
}

func applyCardStockDisplay(v *v1.SKU, count int64, buyer bool, policy *v1.ShopPolicy) {
	threshold := DefaultBuyerLowStockThreshold
	mode := StockDisplayExact
	if buyer && policy != nil {
		mode = normalizeStockDisplayMode(policy.GetStockDisplayMode())
		threshold = normalizeBuyerLowStockThreshold(policy.GetLowStockThreshold())
	}
	v.StockStatus = ComputeStockStatus(count, threshold)
	if !buyer {
		v.AvailableStock = strconv.FormatInt(count, 10)
		return
	}
	v.StockDisplayMode = mode
	if mode == StockDisplayLevel {
		v.AvailableStock = ""
		return
	}
	v.AvailableStock = strconv.FormatInt(count, 10)
}

func noticeText(raw string) (string, error) {
	normalized := strings.NewReplacer("\r\n", "\n", "\r", "\n").Replace(raw)
	if !utf8.ValidString(normalized) || utf8.RuneCountInString(normalized) > 2000 ||
		strings.IndexFunc(normalized, func(r rune) bool { return r != '\n' && unicode.IsControl(r) }) >= 0 {
		return "", domain.Invalid()
	}
	return strings.TrimSpace(normalized), nil
}

func productNotices(raw []string, mode, notice string) ([]string, string, string, error) {
	if len(raw) > 6 {
		return nil, "", "", domain.Invalid()
	}
	highlights := make([]string, 0, len(raw))
	seen := make(map[string]bool, len(raw))
	for _, label := range raw {
		trimmed := strings.TrimSpace(label)
		if !textOK(trimmed, 16) || strings.IndexFunc(label, unicode.IsControl) >= 0 {
			return nil, "", "", domain.Invalid()
		}
		if !seen[trimmed] {
			seen[trimmed] = true
			highlights = append(highlights, trimmed)
		}
	}
	text, err := noticeText(notice)
	if err != nil {
		return nil, "", "", err
	}
	switch mode {
	case "", "default":
		return highlights, "default", "", nil
	case "prepend", "override":
		return highlights, mode, text, nil
	default:
		return nil, "", "", domain.Invalid()
	}
}

func mergeNotice(defaultNotice, mode, custom string) string {
	switch mode {
	case "override":
		return custom
	case "prepend":
		if custom != "" {
			if defaultNotice == "" {
				return custom
			}
			return custom + "\n\n" + defaultNotice
		}
	}
	return defaultNotice
}

func shopPolicyVO(row model.ShopPolicy) *v1.ShopPolicy {
	effective := row.DefaultExchangeNotice
	if effective == "" {
		effective = systemExchangeNotice
	}
	return &v1.ShopPolicy{
		DefaultExchangeNotice:   row.DefaultExchangeNotice,
		LockVersion:             strconv.FormatInt(row.LockVersion, 10),
		EffectiveExchangeNotice: effective,
		StockDisplayMode:        normalizeStockDisplayMode(row.StockDisplayMode),
		LowStockThreshold:       normalizeBuyerLowStockThreshold(row.LowStockThreshold),
		ShelfDisplayMode:        normalizeShelfDisplayMode(row.ShelfDisplayMode),
	}
}

func readShopPolicy(ctx context.Context, s *domain.Session) (*v1.ShopPolicy, error) {
	var row model.ShopPolicy
	err := s.Live("shop_policy").Where("status = 1").Take(&row).Error
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, err
	}
	return shopPolicyVO(row), nil
}

// EffectiveExchangeNotice 返回买家当前可见的须知，可在成交事务中生成快照。
func EffectiveExchangeNotice(ctx context.Context, s *domain.Session, product model.Product) (string, error) {
	if product.NoticeMode == "override" {
		return product.ExchangeNotice, nil
	}
	policy, err := readShopPolicy(ctx, s)
	if err != nil {
		return "", err
	}
	return mergeNotice(policy.EffectiveExchangeNotice, product.NoticeMode, product.ExchangeNotice), nil
}

// GetShopPolicy 读取当前租户默认须知及版本。
func (c Service) GetShopPolicy(ctx context.Context) (*v1.ShopPolicy, error) {
	s, err := domain.Open(ctx, c.DB, c.Tenant)
	if err != nil {
		return nil, err
	}
	return readShopPolicy(ctx, s)
}

// SaveShopPolicy 对当前租户执行 CAS。首次保存接受空版本或零版本。
func (c Service) SaveShopPolicy(ctx context.Context, r *v1.SaveShopPolicyRequest) (*v1.ShopPolicy, error) {
	if r == nil {
		return nil, domain.Invalid()
	}
	notice, err := noticeText(r.DefaultExchangeNotice)
	if err != nil {
		return nil, err
	}
	s, err := domain.Open(ctx, c.DB, c.Tenant)
	if err != nil {
		return nil, err
	}
	var row model.ShopPolicy
	err = s.Transaction(ctx, func(tx *domain.Session) error {
		row = model.ShopPolicy{}
		err := domain.Lock(tx.Live("shop_policy").Where("status = 1")).Take(&row).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			if r.LockVersion != "" && r.LockVersion != "0" {
				return domain.Fail(xerr.CommerceConflict)
			}
			row.DefaultExchangeNotice = notice
			row.StockDisplayMode = StockDisplayExact
			row.LowStockThreshold = DefaultBuyerLowStockThreshold
			row.ShelfDisplayMode = ShelfDisplayFlat
			return tx.Insert(ctx, &row)
		}
		if err != nil {
			return err
		}
		if r.LockVersion == "" || r.LockVersion == "0" {
			return domain.Fail(xerr.CommerceConflict)
		}
		if err := checkCAS(row.LockVersion, r.LockVersion); err != nil {
			return err
		}
		result := tx.Live("shop_policy").Where("id = ? AND status = 1 AND lock_version = ?", row.ID, row.LockVersion).
			Updates(tx.Updates(map[string]any{"default_exchange_notice": notice, "lock_version": row.LockVersion + 1}))
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return domain.Fail(xerr.CommerceConflict)
		}
		row.LockVersion++
		row.DefaultExchangeNotice = notice
		return nil
	})
	if domain.Duplicate(err) {
		err = domain.Fail(xerr.CommerceConflict)
	}
	if err != nil {
		return nil, err
	}
	return shopPolicyVO(row), nil
}

// SaveShopStockDisplayPolicy 按版本保存当前租户买家端库存展示策略。首次保存接受空版本或零版本。
func (c Service) SaveShopStockDisplayPolicy(ctx context.Context, r *v1.SaveShopStockDisplayPolicyRequest) (*v1.ShopPolicy, error) {
	if r == nil {
		return nil, domain.Invalid()
	}
	mode, threshold, err := validateStockDisplayPolicy(r.StockDisplayMode, r.LowStockThreshold)
	if err != nil {
		return nil, err
	}
	s, err := domain.Open(ctx, c.DB, c.Tenant)
	if err != nil {
		return nil, err
	}
	var row model.ShopPolicy
	err = s.Transaction(ctx, func(tx *domain.Session) error {
		row = model.ShopPolicy{}
		err := domain.Lock(tx.Live("shop_policy").Where("status = 1")).Take(&row).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			if r.LockVersion != "" && r.LockVersion != "0" {
				return domain.Fail(xerr.CommerceConflict)
			}
			row.DefaultExchangeNotice = ""
			row.StockDisplayMode = mode
			row.LowStockThreshold = threshold
			row.ShelfDisplayMode = ShelfDisplayFlat
			return tx.Insert(ctx, &row)
		}
		if err != nil {
			return err
		}
		if r.LockVersion == "" || r.LockVersion == "0" {
			return domain.Fail(xerr.CommerceConflict)
		}
		if err := checkCAS(row.LockVersion, r.LockVersion); err != nil {
			return err
		}
		result := tx.Live("shop_policy").Where("id = ? AND status = 1 AND lock_version = ?", row.ID, row.LockVersion).
			Updates(tx.Updates(map[string]any{
				"stock_display_mode":  mode,
				"low_stock_threshold": threshold,
				"lock_version":        row.LockVersion + 1,
			}))
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return domain.Fail(xerr.CommerceConflict)
		}
		row.LockVersion++
		row.StockDisplayMode = mode
		row.LowStockThreshold = threshold
		return nil
	})
	if domain.Duplicate(err) {
		err = domain.Fail(xerr.CommerceConflict)
	}
	if err != nil {
		return nil, err
	}
	return shopPolicyVO(row), nil
}

// SaveShopShelfDisplayPolicy 按版本保存当前租户买家端货架展示模式。首次保存接受空版本或零版本。
func (c Service) SaveShopShelfDisplayPolicy(ctx context.Context, r *v1.SaveShopShelfDisplayPolicyRequest) (*v1.ShopPolicy, error) {
	if r == nil {
		return nil, domain.Invalid()
	}
	mode, err := validateShelfDisplayMode(r.GetShelfDisplayMode())
	if err != nil {
		return nil, err
	}
	s, err := domain.Open(ctx, c.DB, c.Tenant)
	if err != nil {
		return nil, err
	}
	var row model.ShopPolicy
	err = s.Transaction(ctx, func(tx *domain.Session) error {
		row = model.ShopPolicy{}
		err := domain.Lock(tx.Live("shop_policy").Where("status = 1")).Take(&row).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			if r.LockVersion != "" && r.LockVersion != "0" {
				return domain.Fail(xerr.CommerceConflict)
			}
			row.DefaultExchangeNotice = ""
			row.StockDisplayMode = StockDisplayExact
			row.LowStockThreshold = DefaultBuyerLowStockThreshold
			row.ShelfDisplayMode = mode
			return tx.Insert(ctx, &row)
		}
		if err != nil {
			return err
		}
		if r.LockVersion == "" || r.LockVersion == "0" {
			return domain.Fail(xerr.CommerceConflict)
		}
		if err := checkCAS(row.LockVersion, r.LockVersion); err != nil {
			return err
		}
		result := tx.Live("shop_policy").Where("id = ? AND status = 1 AND lock_version = ?", row.ID, row.LockVersion).
			Updates(tx.Updates(map[string]any{
				"shelf_display_mode": mode,
				"lock_version":       row.LockVersion + 1,
			}))
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return domain.Fail(xerr.CommerceConflict)
		}
		row.LockVersion++
		row.ShelfDisplayMode = mode
		return nil
	})
	if domain.Duplicate(err) {
		err = domain.Fail(xerr.CommerceConflict)
	}
	if err != nil {
		return nil, err
	}
	return shopPolicyVO(row), nil
}

// CoverURL 返回当前租户封面的稳定逻辑引用路径（由前端解析为 S3/MinIO 预签名直链）。
func CoverURL(id snowflake.ID) string {
	return "/blade-commerce/shop/cover?id=" + id.String()
}
