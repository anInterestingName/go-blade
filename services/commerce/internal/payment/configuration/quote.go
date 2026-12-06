// Package configuration 提供自定义金额充值纯整数计价与满额阶梯加赠计算引擎。
package configuration

import (
	"context"
	"errors"
	"math/big"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"gorm.io/gorm"
)

// CustomQuote 保存自定义金额充值经纯整数计算得到的权威积分明细。
type CustomQuote struct {
	// BasePoints 是按基础汇率折算并向下取整得到的基础积分。
	BasePoints int64
	// BonusPoints 是命中最高满足门槛推荐档位加赠比例后向下取整得到的加赠积分。
	BonusPoints int64
	// TotalPoints 是最终应入账的总积分（BasePoints + BonusPoints）。
	TotalPoints int64
}

// CalculateCustomQuote 使用 math/big.Int 纯整数算术计算自定义金额充值的基础积分、满额阶梯加赠与总积分。
func CalculateCustomQuote(amountFen int64, policy *v1.CustomRechargePolicy, enabledPackages []*v1.RechargePackage) (CustomQuote, error) {
	if policy == nil || !policy.Enabled {
		return CustomQuote{}, domain.Fail(xerr.CommerceSaleChanged)
	}
	pointsPerYuan, rateErr := domain.ParsePositive(policy.GetPointsPerYuan())
	minAmountFen, minErr := domain.ParsePositive(policy.GetMinAmountFen())
	maxAmountFen, maxErr := domain.ParsePositive(policy.GetMaxAmountFen())
	if rateErr != nil || minErr != nil || maxErr != nil ||
		amountFen <= 0 || amountFen < minAmountFen || amountFen > maxAmountFen {
		return CustomQuote{}, domain.Invalid()
	}
	if policy.IntegerYuanOnly && amountFen%100 != 0 {
		return CustomQuote{}, domain.Invalid()
	}

	hundred := big.NewInt(100)
	maxPoints := big.NewInt(maxPackagePoints)
	rateBig := big.NewInt(pointsPerYuan)

	baseBig := new(big.Int).Mul(big.NewInt(amountFen), rateBig)
	baseBig.Quo(baseBig, hundred)
	if baseBig.Sign() <= 0 || baseBig.Cmp(maxPoints) > 0 {
		return CustomQuote{}, domain.Invalid()
	}

	var bestNum, bestDen *big.Int
	if policy.ApplyTierBonus {
		for _, pkg := range enabledPackages {
			if pkg == nil || !pkg.Enabled {
				continue
			}
			pkgAmount, errA := domain.ParsePositive(pkg.GetAmountFen())
			pkgPoints, errP := domain.ParsePositive(pkg.GetPoints())
			if errA != nil || errP != nil || pkgAmount > amountFen {
				continue
			}
			tierBase := new(big.Int).Mul(big.NewInt(pkgAmount), rateBig)
			tierBase.Quo(tierBase, hundred)
			if tierBase.Sign() <= 0 {
				continue
			}
			pkgPointsBig := big.NewInt(pkgPoints)
			if pkgPointsBig.Cmp(tierBase) <= 0 {
				continue
			}
			num := new(big.Int).Sub(pkgPointsBig, tierBase)
			den := tierBase
			if bestNum == nil {
				bestNum, bestDen = num, den
				continue
			}
			// 严格交叉乘法 num * bestDen > bestNum * den，零浮点误差。
			left := new(big.Int).Mul(num, bestDen)
			right := new(big.Int).Mul(bestNum, den)
			if left.Cmp(right) > 0 {
				bestNum, bestDen = num, den
			}
		}
	}

	bonusBig := big.NewInt(0)
	if bestNum != nil {
		bonusBig = new(big.Int).Mul(baseBig, bestNum)
		bonusBig.Quo(bonusBig, bestDen)
	}
	totalBig := new(big.Int).Add(baseBig, bonusBig)
	if totalBig.Sign() <= 0 || totalBig.Cmp(maxPoints) > 0 {
		return CustomQuote{}, domain.Invalid()
	}
	return CustomQuote{
		BasePoints:  baseBig.Int64(),
		BonusPoints: bonusBig.Int64(),
		TotalPoints: totalBig.Int64(),
	}, nil
}

// EnabledPackages 以只读方式返回当前租户全部已启用的推荐档位（不加行锁，供试算预览使用）。
func (s Service) EnabledPackages(ctx context.Context, session *domain.Session) ([]*v1.RechargePackage, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if session == nil || session.Tenant != s.Tenant {
		return nil, domain.Invalid()
	}
	return listPackages(session, true)
}

// BoundChannel 以只读方式查询指定支付方式当前绑定且启用的渠道名；未绑定或未启用时返回空串。
func (s Service) BoundChannel(ctx context.Context, session *domain.Session, method string) (string, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return "", err
		}
	}
	if session == nil || session.Tenant != s.Tenant || !validMethod(method) {
		return "", domain.Invalid()
	}
	binding, err := loadBinding(session, method, lockNone)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if binding.Status != statusEnabled {
		return "", nil
	}
	return binding.Channel, nil
}
