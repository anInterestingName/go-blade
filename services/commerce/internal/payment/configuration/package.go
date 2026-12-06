// Package configuration 管理租户充值档位及可购买金额。
package configuration

import (
	"context"
	"strings"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
)

const (
	// maxPackageAmountFen 是单档位允许的最大人民币金额（100 万元，远低于通联 15 位整数分上限）。
	maxPackageAmountFen int64 = 100_000_000
	// maxPackagePoints 是单档位允许的最大积分，兼容大于 2^53 的 64 位整数校验同时避免累加立即溢出 int64。
	maxPackagePoints int64 = 10_000_000_000_000_000
	// maxPackageBadgeRunes 与 maxPackageBadgeBytes 共同约束运营角标长度。
	maxPackageBadgeRunes = 12
	maxPackageBadgeBytes = 32
)

func packageView(row packageRecord) *v1.RechargePackage {
	return &v1.RechargePackage{
		Id: row.ID.String(), Name: row.Name, AmountFen: decimal(row.AmountFen), Points: decimal(row.Points),
		Sort: row.Sort, Enabled: row.Status == statusEnabled, Revision: decimal(row.Revision), Badge: row.Badge,
	}
}

// SaveRechargePackage 创建档位，或按版本保存价格、积分、排序、角标和状态。
func (s Service) SaveRechargePackage(ctx context.Context, r *v1.SaveRechargePackageRequest) (*v1.RechargePackage, error) {
	session, err := domain.Open(ctx, s.DB, s.Tenant)
	if err != nil {
		return nil, err
	}
	amount, amountErr := domain.ParsePositive(r.GetAmountFen())
	points, pointsErr := domain.ParsePositive(r.GetPoints())
	expected, revisionErr := revision(r.GetRevision())
	badge := strings.TrimSpace(r.GetBadge())
	if r == nil || amountErr != nil || pointsErr != nil || revisionErr != nil ||
		amount > maxPackageAmountFen || points > maxPackagePoints || points < amount || r.Sort < 0 ||
		!validText(r.Name, 100, false) || !validText(badge, maxPackageBadgeRunes, true) || len(badge) > maxPackageBadgeBytes {
		return nil, domain.Invalid()
	}
	id, err := domain.OptionalID(r.Id)
	if err != nil {
		return nil, err
	}
	if id == nil {
		if expected != 0 {
			return nil, domain.Fail(xerr.CommerceConflict)
		}
		row := packageRecord{ConfigRecord: newConfigRecord(session, statusFor(r.Enabled)), Name: r.Name, AmountFen: amount, Points: points, Sort: r.Sort, Badge: badge}
		if err := session.DB.Table("blade_commerce_recharge_package").Create(&row).Error; err != nil {
			return nil, configError(err)
		}
		return packageView(row), nil
	}
	var row packageRecord
	err = session.Transaction(ctx, func(tx *domain.Session) error {
		if err := domain.Lock(tx.Live("recharge_package").Where("id = ?", *id)).Take(&row).Error; err != nil {
			return err
		}
		next, err := nextRevision(row.Revision, expected)
		if err != nil {
			return err
		}
		values := map[string]any{"name": r.Name, "amount_fen": amount, "points": points, "sort": r.Sort, "badge": badge, "status": statusFor(r.Enabled), "revision": next}
		if err := updateConfig(tx, "recharge_package", row.ID, expected, values); err != nil {
			return err
		}
		row.Name, row.AmountFen, row.Points, row.Sort, row.Badge, row.Status, row.Revision = r.Name, amount, points, r.Sort, badge, statusFor(r.Enabled), next
		return nil
	})
	if err != nil {
		return nil, configError(err)
	}
	return packageView(row), nil
}
