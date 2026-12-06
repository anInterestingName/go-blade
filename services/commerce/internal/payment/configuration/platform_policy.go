// Package configuration 管理当前租户统一支付平台策略及跨方式原子排序。
package configuration

import (
	"context"
	"errors"
	"slices"
	"strings"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"gorm.io/gorm"
)

const (
	// DefaultMethodAuto 表示由收银台按默认优先级自动推荐支付方式。
	DefaultMethodAuto = "AUTO"
	// DefaultMethodBalance 表示默认选中站内余额支付。
	DefaultMethodBalance = "BALANCE"
	// DefaultMethodWeChat 表示默认选中微信支付。
	DefaultMethodWeChat = "WECHAT"
	// DefaultMethodAlipay 表示默认选中支付宝。
	DefaultMethodAlipay = "ALIPAY"
)

type paymentPolicyRecord struct {
	ConfigRecord
	// BalancePayEnabled 控制当前租户是否允许使用站内余额购买商品。
	BalancePayEnabled bool
	// BalancePaySort 控制站内余额在统一收银台中的展示顺序权重（升序）。
	BalancePaySort int32
	// ComboPayEnabled 控制当前租户是否允许余额+在线组合抵扣。
	ComboPayEnabled bool
	// DefaultMethod 指定买家收银台默认推荐支付方式（AUTO / BALANCE / WECHAT / ALIPAY）。
	DefaultMethod string
}

func defaultPlatformPolicyView() *v1.PaymentPlatformPolicy {
	return &v1.PaymentPlatformPolicy{
		BalancePayEnabled: true,
		BalancePaySort:    0,
		ComboPayEnabled:   true,
		DefaultMethod:     DefaultMethodAuto,
		Revision:          "0",
	}
}

func platformPolicyView(row paymentPolicyRecord) *v1.PaymentPlatformPolicy {
	return &v1.PaymentPlatformPolicy{
		BalancePayEnabled: row.BalancePayEnabled,
		BalancePaySort:    row.BalancePaySort,
		ComboPayEnabled:   row.ComboPayEnabled,
		DefaultMethod:     row.DefaultMethod,
		Revision:          decimal(row.Revision),
	}
}

func validDefaultMethod(method string) bool {
	switch method {
	case DefaultMethodAuto, DefaultMethodBalance, DefaultMethodWeChat, DefaultMethodAlipay:
		return true
	default:
		return false
	}
}

func validCheckoutMethod(method string) bool {
	switch method {
	case DefaultMethodBalance, DefaultMethodWeChat, DefaultMethodAlipay:
		return true
	default:
		return false
	}
}

func checkoutMethodRank(method string) int {
	switch method {
	case DefaultMethodBalance:
		return 0
	case DefaultMethodAlipay:
		return 1
	case DefaultMethodWeChat:
		return 2
	default:
		return 3
	}
}

// PlatformPolicy 返回当前租户统一支付平台策略；尚未保存过时返回默认策略（revision="0"）。
func (s Service) PlatformPolicy(ctx context.Context, session *domain.Session) (*v1.PaymentPlatformPolicy, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if session == nil || session.Tenant != s.Tenant {
		return nil, domain.Invalid()
	}
	if session.DB.Dialector.Name() == "sqlite" && !session.DB.Migrator().HasTable("blade_commerce_payment_policy") {
		return defaultPlatformPolicyView(), nil
	}
	var row paymentPolicyRecord
	err := session.Live("payment_policy").Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return defaultPlatformPolicyView(), nil
	}
	if err != nil {
		return nil, err
	}
	return platformPolicyView(row), nil
}

// SavePlatformPolicy 校验并按乐观锁版本保存当前租户统一支付平台策略。
func (s Service) SavePlatformPolicy(ctx context.Context, session *domain.Session, r *v1.PaymentPlatformPolicy) (*v1.PaymentPlatformPolicy, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if session == nil || session.Tenant != s.Tenant || r == nil {
		return nil, domain.Invalid()
	}
	expected, revErr := revision(r.GetRevision())
	if revErr != nil || r.BalancePaySort < 0 || !validDefaultMethod(r.GetDefaultMethod()) {
		return nil, domain.Invalid()
	}
	if r.DefaultMethod == DefaultMethodBalance && !r.BalancePayEnabled {
		return nil, domain.Invalid()
	}

	var saved paymentPolicyRecord
	err := configError(session.Transaction(ctx, func(tx *domain.Session) error {
		var row paymentPolicyRecord
		loadErr := domain.Lock(tx.Live("payment_policy")).Take(&row).Error
		if loadErr != nil && !errors.Is(loadErr, gorm.ErrRecordNotFound) {
			return loadErr
		}
		if r.DefaultMethod == DefaultMethodWeChat || r.DefaultMethod == DefaultMethodAlipay {
			if err := s.validateDefaultOnlineMethod(tx, r.DefaultMethod); err != nil {
				return err
			}
		}
		if errors.Is(loadErr, gorm.ErrRecordNotFound) {
			if expected != 0 {
				return domain.Fail(xerr.CommerceConflict)
			}
			row = paymentPolicyRecord{
				ConfigRecord:      newConfigRecord(tx, statusEnabled),
				BalancePayEnabled: r.BalancePayEnabled,
				BalancePaySort:    r.BalancePaySort,
				ComboPayEnabled:   r.ComboPayEnabled,
				DefaultMethod:     r.DefaultMethod,
			}
			if err := tx.DB.Table("blade_commerce_payment_policy").Create(&row).Error; err != nil {
				return err
			}
			saved = row
			return nil
		}
		next, err := nextRevision(row.Revision, expected)
		if err != nil {
			return err
		}
		values := map[string]any{
			"balance_pay_enabled": r.BalancePayEnabled,
			"balance_pay_sort":    r.BalancePaySort,
			"combo_pay_enabled":   r.ComboPayEnabled,
			"default_method":      r.DefaultMethod,
			"revision":            next,
		}
		if err := updateConfig(tx, "payment_policy", row.ID, expected, values); err != nil {
			return err
		}
		row.BalancePayEnabled = r.BalancePayEnabled
		row.BalancePaySort = r.BalancePaySort
		row.ComboPayEnabled = r.ComboPayEnabled
		row.DefaultMethod = r.DefaultMethod
		row.Revision = next
		saved = row
		return nil
	}))
	if err != nil {
		return nil, err
	}
	return platformPolicyView(saved), nil
}

// ReorderPaymentMethods 在单事务内按固定锁序（payment_policy -> payment_binding 按 method 字典序）原子更新排序权重。
func (s Service) ReorderPaymentMethods(ctx context.Context, r *v1.ReorderPaymentMethodsRequest) (*v1.ReorderPaymentMethodsReply, error) {
	session, err := domain.Open(ctx, s.DB, s.Tenant)
	if err != nil {
		return nil, err
	}
	if r == nil || len(r.GetItems()) == 0 || len(r.GetItems()) > 3 {
		return nil, domain.Invalid()
	}

	seen := make(map[string]struct{}, len(r.GetItems()))
	var balanceItem *v1.PaymentMethodOrderItem
	bindingItems := make([]*v1.PaymentMethodOrderItem, 0, 2)
	for _, item := range r.GetItems() {
		if item == nil || !validCheckoutMethod(item.GetMethod()) || item.GetSort() < 0 {
			return nil, domain.Invalid()
		}
		if _, revErr := revision(item.GetRevision()); revErr != nil {
			return nil, domain.Invalid()
		}
		if _, dup := seen[item.GetMethod()]; dup {
			return nil, domain.Invalid()
		}
		seen[item.GetMethod()] = struct{}{}
		if item.GetMethod() == DefaultMethodBalance {
			balanceItem = item
		} else {
			bindingItems = append(bindingItems, item)
		}
	}
	// 严格按支付方式字典序加锁，防止多窗口并发重排发生锁顺序反转死锁。
	slices.SortFunc(bindingItems, func(a, b *v1.PaymentMethodOrderItem) int {
		return strings.Compare(a.GetMethod(), b.GetMethod())
	})

	var policyView *v1.PaymentPlatformPolicy
	var bindingViews []*v1.PaymentBinding
	err = configError(session.Transaction(ctx, func(tx *domain.Session) error {
		if balanceItem != nil {
			expected, _ := revision(balanceItem.GetRevision())
			var row paymentPolicyRecord
			loadErr := domain.Lock(tx.Live("payment_policy")).Take(&row).Error
			switch {
			case errors.Is(loadErr, gorm.ErrRecordNotFound):
				if expected != 0 {
					return domain.Fail(xerr.CommerceConflict)
				}
				row = paymentPolicyRecord{
					ConfigRecord:      newConfigRecord(tx, statusEnabled),
					BalancePayEnabled: true,
					BalancePaySort:    balanceItem.GetSort(),
					ComboPayEnabled:   true,
					DefaultMethod:     DefaultMethodAuto,
				}
				if err := tx.DB.Table("blade_commerce_payment_policy").Create(&row).Error; err != nil {
					return err
				}
				policyView = platformPolicyView(row)
			case loadErr != nil:
				return loadErr
			default:
				next, err := nextRevision(row.Revision, expected)
				if err != nil {
					return err
				}
				values := map[string]any{
					"balance_pay_sort": balanceItem.GetSort(),
					"revision":         next,
				}
				if err := updateConfig(tx, "payment_policy", row.ID, expected, values); err != nil {
					return err
				}
				row.BalancePaySort = balanceItem.GetSort()
				row.Revision = next
				policyView = platformPolicyView(row)
			}
		} else {
			var readErr error
			policyView, readErr = s.PlatformPolicy(ctx, tx)
			if readErr != nil {
				return readErr
			}
		}

		for _, item := range bindingItems {
			expected, _ := revision(item.GetRevision())
			row, loadErr := loadBinding(tx, item.GetMethod(), lockUpdate)
			if errors.Is(loadErr, gorm.ErrRecordNotFound) {
				if expected != 0 {
					return domain.Fail(xerr.CommerceConflict)
				}
				return domain.Fail(xerr.CommerceNotFound)
			}
			if loadErr != nil {
				return loadErr
			}
			next, err := nextRevision(row.Revision, expected)
			if err != nil {
				return err
			}
			values := map[string]any{
				"sort":     item.GetSort(),
				"revision": next,
			}
			if err := updateConfig(tx, "payment_binding", row.ID, expected, values); err != nil {
				return err
			}
		}

		var rows []bindingRecord
		if err := tx.Live("payment_binding").Order("sort ASC, method ASC").Find(&rows).Error; err != nil {
			return err
		}
		bindingViews = make([]*v1.PaymentBinding, 0, len(rows))
		for _, row := range rows {
			bindingViews = append(bindingViews, bindingView(row))
		}
		return nil
	}))
	if err != nil {
		return nil, err
	}
	return &v1.ReorderPaymentMethodsReply{
		PlatformPolicy: policyView,
		Bindings:       bindingViews,
	}, nil
}

func (s Service) validateDefaultOnlineMethod(tx *domain.Session, method string) error {
	binding, err := loadBinding(tx, method, lockShare)
	if errors.Is(err, gorm.ErrRecordNotFound) || (err == nil && binding.Status != statusEnabled) {
		return domain.Invalid()
	}
	if err != nil {
		return err
	}
	if !s.supportsMethod(binding.Channel, method) {
		return domain.Invalid()
	}
	merchant, err := loadMerchant(tx, binding.MerchantID, lockShare)
	if errors.Is(err, gorm.ErrRecordNotFound) || (err == nil && merchant.Status != statusEnabled) {
		return domain.Invalid()
	}
	if err != nil {
		return err
	}
	fields, err := s.merchantFeatures(tx, merchant)
	if errors.Is(err, errNoRoute) {
		return domain.Invalid()
	}
	if err != nil {
		return err
	}
	defer clear(fields)
	if !channel.SupportsMerchant(merchant.Channel, method, channel.Desktop, fields) &&
		!channel.SupportsMerchant(merchant.Channel, method, channel.Mobile, fields) {
		return domain.Invalid()
	}
	return nil
}

func lockPolicyIfPresent(tx *domain.Session) (*paymentPolicyRecord, error) {
	if tx.DB.Dialector.Name() == "sqlite" && !tx.DB.Migrator().HasTable("blade_commerce_payment_policy") {
		return nil, nil
	}
	var row paymentPolicyRecord
	err := domain.Lock(tx.Live("payment_policy")).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &row, nil
}

func fallbackPolicyDefaultMethod(tx *domain.Session, policy *paymentPolicyRecord, methods ...string) error {
	if policy == nil || len(methods) == 0 || !slices.Contains(methods, policy.DefaultMethod) {
		return nil
	}
	next, err := nextRevision(policy.Revision, policy.Revision)
	if err != nil {
		return err
	}
	return updateConfig(tx, "payment_policy", policy.ID, policy.Revision, map[string]any{
		"default_method": DefaultMethodAuto,
		"revision":       next,
	})
}
