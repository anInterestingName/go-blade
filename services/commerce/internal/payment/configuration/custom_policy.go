// Package configuration 管理当前经营租户的自定义金额充值规则。
package configuration

import (
	"context"
	"encoding/json"
	"errors"
	"slices"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"gorm.io/gorm"
)

const (
	minCustomPointsPerYuan     int64 = 1
	maxCustomPointsPerYuan     int64 = 10_000_000
	minCustomAmountFen         int64 = 100
	maxCustomAmountFen         int64 = maxPackageAmountFen
	defaultCustomPointsPerYuan int64 = 100
	defaultCustomMinAmountFen  int64 = 500
	defaultCustomMaxAmountFen  int64 = 500_000
	maxCustomQuickAmounts            = 6
)

var defaultCustomQuickAmounts = []string{"2000", "5000", "20000"}

type customPolicyRecord struct {
	ConfigRecord
	// PointsPerYuan 是每 1 元（100 分）对应的基础积分。
	PointsPerYuan int64
	// MinAmountFen 是单笔自定义最低起充金额（人民币整数分）。
	MinAmountFen int64
	// MaxAmountFen 是单笔自定义最高限额（人民币整数分）。
	MaxAmountFen int64
	// IntegerYuanOnly 控制是否仅允许整数元充值（amount_fen % 100 == 0）。
	IntegerYuanOnly bool
	// ApplyTierBonus 控制是否按满足门槛的最高推荐档位加赠比例计算加赠积分。
	ApplyTierBonus bool
	// QuickAmountsFen 保存快捷金额胶囊的 JSON 整数分数组。
	QuickAmountsFen string
}

func defaultCustomPolicyView() *v1.CustomRechargePolicy {
	return &v1.CustomRechargePolicy{
		Enabled:         false,
		PointsPerYuan:   decimal(defaultCustomPointsPerYuan),
		MinAmountFen:    decimal(defaultCustomMinAmountFen),
		MaxAmountFen:    decimal(defaultCustomMaxAmountFen),
		IntegerYuanOnly: true,
		ApplyTierBonus:  true,
		QuickAmountsFen: append([]string(nil), defaultCustomQuickAmounts...),
		Revision:        "0",
	}
}

func customPolicyView(row customPolicyRecord) (*v1.CustomRechargePolicy, error) {
	var amounts []int64
	if row.QuickAmountsFen != "" {
		if err := json.Unmarshal([]byte(row.QuickAmountsFen), &amounts); err != nil {
			return nil, err
		}
	}
	quick := make([]string, 0, len(amounts))
	for _, amount := range amounts {
		quick = append(quick, decimal(amount))
	}
	return &v1.CustomRechargePolicy{
		Enabled: row.Status == statusEnabled,
		// P0-3：屏蔽库内历史浮动汇率，读路径统一锁死为 1 元 = 100 积分（1:1）。
		PointsPerYuan:   decimal(defaultCustomPointsPerYuan),
		MinAmountFen:    decimal(row.MinAmountFen),
		MaxAmountFen:    decimal(row.MaxAmountFen),
		IntegerYuanOnly: row.IntegerYuanOnly,
		ApplyTierBonus:  row.ApplyTierBonus,
		QuickAmountsFen: quick,
		Revision:        decimal(row.Revision),
	}, nil
}

// CustomPolicy 返回当前租户的自定义金额充值规则；尚未保存过时返回默认未启用视图。
func (s Service) CustomPolicy(ctx context.Context, session *domain.Session) (*v1.CustomRechargePolicy, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if session == nil || session.Tenant != s.Tenant {
		return nil, domain.Invalid()
	}
	var row customPolicyRecord
	// 保留 session.DB 上下文中由 domain.Open 注入的 DataScopeAll 与敏感 SQL 标记。
	err := session.Live("custom_recharge_policy").Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return defaultCustomPolicyView(), nil
	}
	if err != nil {
		return nil, err
	}
	return customPolicyView(row)
}

// SaveCustomRechargePolicy 校验并按乐观锁版本保存当前租户的自定义金额充值规则。
func (s Service) SaveCustomRechargePolicy(ctx context.Context, r *v1.SaveCustomRechargePolicyRequest) (*v1.CustomRechargePolicy, error) {
	session, err := domain.Open(ctx, s.DB, s.Tenant)
	if err != nil {
		return nil, err
	}
	if r == nil {
		return nil, domain.Invalid()
	}
	expected, revErr := revision(r.GetRevision())
	pointsPerYuan, rateErr := domain.ParsePositive(r.GetPointsPerYuan())
	minAmountFen, minErr := domain.ParsePositive(r.GetMinAmountFen())
	maxAmountFen, maxErr := domain.ParsePositive(r.GetMaxAmountFen())
	if revErr != nil || rateErr != nil || minErr != nil || maxErr != nil ||
		pointsPerYuan != defaultCustomPointsPerYuan ||
		minAmountFen < minCustomAmountFen || maxAmountFen < minAmountFen || maxAmountFen > maxCustomAmountFen {
		return nil, domain.Invalid()
	}
	if r.IntegerYuanOnly && (minAmountFen%100 != 0 || maxAmountFen%100 != 0) {
		return nil, domain.Invalid()
	}
	quickJSON, err := normalizeQuickAmounts(r.GetQuickAmountsFen(), minAmountFen, maxAmountFen, r.IntegerYuanOnly)
	if err != nil {
		return nil, err
	}

	var saved customPolicyRecord
	err = configError(session.Transaction(ctx, func(tx *domain.Session) error {
		var row customPolicyRecord
		err := domain.Lock(tx.Live("custom_recharge_policy")).Take(&row).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			if expected != 0 {
				return domain.Fail(xerr.CommerceConflict)
			}
			row = customPolicyRecord{
				ConfigRecord:    newConfigRecord(tx, statusFor(r.Enabled)),
				PointsPerYuan:   pointsPerYuan,
				MinAmountFen:    minAmountFen,
				MaxAmountFen:    maxAmountFen,
				IntegerYuanOnly: r.IntegerYuanOnly,
				ApplyTierBonus:  r.ApplyTierBonus,
				QuickAmountsFen: quickJSON,
			}
			if err := tx.DB.Table("blade_commerce_custom_recharge_policy").Create(&row).Error; err != nil {
				return err
			}
			saved = row
			return nil
		}
		if err != nil {
			return err
		}
		next, err := nextRevision(row.Revision, expected)
		if err != nil {
			return err
		}
		status := statusFor(r.Enabled)
		values := map[string]any{
			"points_per_yuan":   pointsPerYuan,
			"min_amount_fen":    minAmountFen,
			"max_amount_fen":    maxAmountFen,
			"integer_yuan_only": r.IntegerYuanOnly,
			"apply_tier_bonus":  r.ApplyTierBonus,
			"quick_amounts_fen": quickJSON,
			"status":            status,
			"revision":          next,
		}
		if err := updateConfig(tx, "custom_recharge_policy", row.ID, expected, values); err != nil {
			return err
		}
		row.PointsPerYuan = pointsPerYuan
		row.MinAmountFen = minAmountFen
		row.MaxAmountFen = maxAmountFen
		row.IntegerYuanOnly = r.IntegerYuanOnly
		row.ApplyTierBonus = r.ApplyTierBonus
		row.QuickAmountsFen = quickJSON
		row.Status = status
		row.Revision = next
		saved = row
		return nil
	}))
	if err != nil {
		return nil, err
	}
	return customPolicyView(saved)
}

// LockCustomPolicy 在事务内以共享锁（FOR SHARE）读取已启用且版本匹配的自定义充值规则。
func (s Service) LockCustomPolicy(ctx context.Context, tx *domain.Session, expected int64) (*v1.CustomRechargePolicy, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if tx == nil || tx.Tenant != s.Tenant || expected <= 0 {
		return nil, domain.Invalid()
	}
	var row customPolicyRecord
	err := applyLock(tx.Live("custom_recharge_policy"), lockShare).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) || (err == nil && (row.Status != statusEnabled || row.Revision != expected)) {
		return nil, domain.Fail(xerr.CommerceConflict)
	}
	if err != nil {
		return nil, err
	}
	return customPolicyView(row)
}

// LockEnabledPackages 在事务内以共享锁（FOR SHARE）读取当前租户全部已启用的推荐档位，供满额阶梯加赠计算使用。
func (s Service) LockEnabledPackages(ctx context.Context, tx *domain.Session) ([]*v1.RechargePackage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if tx == nil || tx.Tenant != s.Tenant {
		return nil, domain.Invalid()
	}
	var rows []packageRecord
	if err := applyLock(tx.Live("recharge_package").Where("status = ?", statusEnabled), lockShare).
		Order("sort,id").Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]*v1.RechargePackage, 0, len(rows))
	for _, row := range rows {
		out = append(out, packageView(row))
	}
	return out, nil
}

func normalizeQuickAmounts(raw []string, minFen, maxFen int64, integerYuanOnly bool) (string, error) {
	if len(raw) > maxCustomQuickAmounts {
		return "", domain.Invalid()
	}
	parsed := make([]int64, 0, len(raw))
	for _, item := range raw {
		amount, err := domain.ParsePositive(item)
		if err != nil || amount < minFen || amount > maxFen {
			return "", domain.Invalid()
		}
		if integerYuanOnly && amount%100 != 0 {
			return "", domain.Invalid()
		}
		parsed = append(parsed, amount)
	}
	slices.Sort(parsed)
	parsed = slices.Compact(parsed)
	encoded, err := json.Marshal(parsed)
	if err != nil {
		return "", err
	}
	return string(encoded), nil
}
