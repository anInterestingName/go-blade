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

const systemExchangeNotice = "请在兑换前核对商品、所需积分和使用条件。\n请按商品说明使用。遇到交付问题，请保留订单号并联系平台。"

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
	return &v1.ShopPolicy{DefaultExchangeNotice: row.DefaultExchangeNotice,
		LockVersion: strconv.FormatInt(row.LockVersion, 10), EffectiveExchangeNotice: effective}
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

// CoverURL 返回当前租户封面的网关读取路径。
func CoverURL(id snowflake.ID) string {
	return "/blade-commerce/shop/cover?id=" + id.String()
}
