// Package configuration 按当前绑定或历史商户身份解析支付凭据。
package configuration

import (
	"context"
	"errors"
	"strings"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type lockMode int

const (
	lockNone lockMode = iota
	lockShare
	lockUpdate
)

func applyLock(q *gorm.DB, mode lockMode) *gorm.DB {
	switch mode {
	case lockShare:
		return q.Clauses(clause.Locking{Strength: "SHARE"})
	case lockUpdate:
		return domain.Lock(q)
	default:
		return q
	}
}

var errNoRoute = errors.New("payment route is disabled or unavailable")

// Route 包含渠道调用需要的已验证商户身份和配置快照。
type Route struct {
	// MerchantID 是原租户商户实例的雪花 ID。
	MerchantID snowflake.ID
	// Channel 是原支付渠道。
	Channel string
	// MerchantRef 是渠道侧商户标识。
	MerchantRef string
	// AppRef 是渠道侧应用标识。
	AppRef string
	// GatewayURL 是原易支付商户的 API 地址。
	GatewayURL string
	// NotifyURL 是商户可选覆盖的 HTTPS 支付异步通知地址。
	NotifyURL string
	// MerchantRevision 是解析时的商户配置版本。
	MerchantRevision int64
	// CredentialVersion 是已解析的加密凭据版本。
	CredentialVersion int64
	// Fields 是短期驻留内存的渠道凭据，调用完成后清理。
	Fields map[string]string `json:"-"`
}

// ActiveRouteMeta 包含无解密事务内校验所需的活跃商户路由元数据快照。
type ActiveRouteMeta struct {
	// MerchantID 是原租户商户实例的雪花 ID。
	MerchantID snowflake.ID
	// Channel 是原支付渠道。
	Channel string
	// MerchantRevision 是锁定时的商户配置版本。
	MerchantRevision int64
	// CredentialVersion 是最新凭据版本。
	CredentialVersion int64
	// NotifyURL 是商户可选覆盖的 HTTPS 支付异步通知地址。
	NotifyURL string
}

// SavePaymentBinding 以租户内支付方式为键创建或修改绑定。
func (s Service) SavePaymentBinding(ctx context.Context, r *v1.SavePaymentBindingRequest) (*v1.PaymentBinding, error) {
	session, err := domain.Open(ctx, s.DB, s.Tenant)
	if err != nil {
		return nil, err
	}
	merchantID, idErr := domain.ID(r.GetMerchantId())
	expected, versionErr := revision(r.GetRevision())
	if r == nil || idErr != nil || versionErr != nil || !validMethod(r.Method) || r.Sort < 0 {
		return nil, domain.Invalid()
	}
	var row bindingRecord
	err = session.Transaction(ctx, func(tx *domain.Session) error {
		var policyRow *paymentPolicyRecord
		if !r.Enabled {
			// 严格遵循 payment_policy -> payment_binding -> payment_merchant 全局锁序，防止与策略/重排事务死锁。
			var lockErr error
			policyRow, lockErr = lockPolicyIfPresent(tx)
			if lockErr != nil {
				return lockErr
			}
		}
		existing, loadErr := loadBinding(tx, r.Method, lockUpdate)
		row = existing
		create := errors.Is(loadErr, gorm.ErrRecordNotFound)
		if loadErr != nil && !create {
			return loadErr
		}
		next, err := nextRevision(row.Revision, expected)
		if err != nil {
			return err
		}
		merchant, err := loadMerchant(tx, merchantID, lockUpdate)
		if err != nil {
			return err
		}
		if !s.supportsMethod(merchant.Channel, r.Method) {
			return domain.Invalid()
		}
		if r.Enabled {
			if merchant.Status != statusEnabled {
				return domain.Invalid()
			}
			fields, err := s.merchantFeatures(tx, merchant)
			if errors.Is(err, errNoRoute) {
				return domain.Invalid()
			} else if err != nil {
				return err
			}
			defer clear(fields)
			if !channel.SupportsMerchant(merchant.Channel, r.Method, channel.Desktop, fields) &&
				!channel.SupportsMerchant(merchant.Channel, r.Method, channel.Mobile, fields) {
				return domain.Invalid()
			}
		}
		status := statusFor(r.Enabled)
		if create {
			row = bindingRecord{ConfigRecord: newConfigRecord(tx, status), Method: r.Method, MerchantID: merchantID, Channel: merchant.Channel, Sort: r.Sort}
			if err := tx.DB.Table("blade_commerce_payment_binding").Create(&row).Error; err != nil {
				return err
			}
		} else {
			values := map[string]any{"merchant_id": merchantID, "channel": merchant.Channel, "sort": r.Sort, "revision": next, "status": status}
			if err := updateConfig(tx, "payment_binding", row.ID, expected, values); err != nil {
				return err
			}
			row.MerchantID, row.Channel, row.Sort, row.Revision, row.Status = merchantID, merchant.Channel, r.Sort, next, status
		}
		if !r.Enabled {
			return fallbackPolicyDefaultMethod(tx, policyRow, r.Method)
		}
		return nil
	})
	if err != nil {
		return nil, configError(err)
	}
	return bindingView(row), nil
}

// ListRechargeOptions 列出已开启且支持对应终端的支付方式、推荐档位及自定义充值规则。
func (s Service) ListRechargeOptions(ctx context.Context, r *v1.RechargeOptionsRequest) (*v1.RechargeOptions, error) {
	terminal := r.GetTerminal()
	if !validTerminal(terminal) {
		return nil, domain.Invalid()
	}
	session, err := domain.Open(ctx, s.DB, s.Tenant)
	if err != nil {
		return nil, err
	}
	enabled, err := s.CheckoutEnabled(ctx)
	if err != nil {
		return nil, err
	}
	out := &v1.RechargeOptions{
		Enabled:      enabled,
		Packages:     []*v1.RechargePackage{},
		Methods:      []string{},
		CustomPolicy: defaultCustomPolicyView(),
	}
	if !enabled {
		return out, nil
	}
	addresses, err := s.Addresses(ctx, session)
	if err != nil {
		return nil, err
	}
	packages, err := listPackages(session, true)
	if err != nil {
		return nil, err
	}
	out.Packages = packages
	customPolicy, err := s.CustomPolicy(ctx, session)
	if err != nil {
		return nil, err
	}
	out.CustomPolicy = customPolicy
	var bindings []bindingRecord
	if err := session.Live("payment_binding").Where("status = ?", statusEnabled).Order("sort ASC, method ASC").Find(&bindings).Error; err != nil {
		return nil, err
	}
	for _, binding := range bindings {
		method := binding.Method
		if !validMethod(method) || s.Supports == nil || !s.Supports(binding.Channel, method, terminal) {
			continue
		}
		merchant, err := loadMerchant(session, binding.MerchantID, lockNone)
		if errors.Is(err, gorm.ErrRecordNotFound) || (err == nil && merchant.Status != statusEnabled) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if ResolveMerchantNotifyURL(addresses.NotifyOrigin, merchant.NotifyURL, merchant.Channel, merchant.ID.String()) == "" {
			continue
		}
		fields, err := s.merchantFeatures(session, merchant)
		switch {
		case err == nil:
			if channel.SupportsMerchant(merchant.Channel, method, terminal, fields) {
				out.Methods = append(out.Methods, method)
			}
			clear(fields)
		case errors.Is(err, errNoRoute):
		default:
			return nil, err
		}
	}
	if strings.TrimSpace(addresses.NotifyOrigin) == "" && len(out.Methods) == 0 {
		return &v1.RechargeOptions{
			Enabled:      false,
			Packages:     []*v1.RechargePackage{},
			Methods:      []string{},
			CustomPolicy: defaultCustomPolicyView(),
			PromoEnabled: false,
		}, nil
	}
	out.PromoEnabled = s.PromoOptionsEnabled(ctx)
	return out, nil
}

// ResolveRoute 以共享行锁锁定新单使用的当前绑定及商户，允许并发买家无互斥下单并与管理端更新串行。
func (s Service) ResolveRoute(ctx context.Context, tx *domain.Session, method, terminal string) (Route, error) {
	if tx == nil || !validMethod(method) || !validTerminal(terminal) {
		return Route{}, domain.Invalid()
	}
	if _, err := domain.Open(ctx, tx.DB, s.Tenant); err != nil || tx.Tenant != s.Tenant {
		return Route{}, domain.Fail(xerr.Unauthorized)
	}
	merchant, err := s.boundMerchant(tx, method, terminal, lockShare)
	if errors.Is(err, errNoRoute) {
		return Route{}, domain.Fail(xerr.CommerceUnavailable)
	}
	if err != nil {
		return Route{}, err
	}
	route, err := s.routeFor(tx, merchant, 0)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return Route{}, domain.Fail(xerr.CommerceUnavailable)
	}
	if err != nil {
		return Route{}, err
	}
	if !channel.SupportsMerchant(route.Channel, method, terminal, route.Fields) {
		clear(route.Fields)
		return Route{}, domain.Fail(xerr.CommerceUnavailable)
	}
	return route, nil
}

// LockActiveRouteMeta 以共享行锁锁定当前绑定与商户并读取最新版本元数据，跳过 AES-GCM 凭据解密与校验。
func (s Service) LockActiveRouteMeta(ctx context.Context, tx *domain.Session, method, terminal string) (ActiveRouteMeta, error) {
	if tx == nil || !validMethod(method) || !validTerminal(terminal) {
		return ActiveRouteMeta{}, domain.Invalid()
	}
	if _, err := domain.Open(ctx, tx.DB, s.Tenant); err != nil || tx.Tenant != s.Tenant {
		return ActiveRouteMeta{}, domain.Fail(xerr.Unauthorized)
	}
	merchant, err := s.boundMerchant(tx, method, terminal, lockShare)
	if errors.Is(err, errNoRoute) {
		return ActiveRouteMeta{}, domain.Fail(xerr.CommerceUnavailable)
	}
	if err != nil {
		return ActiveRouteMeta{}, err
	}
	var cred credentialRecord
	err = tx.Table("payment_credential").Select("version").Where("merchant_id = ?", merchant.ID).Order("version DESC").Take(&cred).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return ActiveRouteMeta{}, domain.Fail(xerr.CommerceUnavailable)
	}
	if err != nil {
		return ActiveRouteMeta{}, err
	}
	return ActiveRouteMeta{
		MerchantID:        merchant.ID,
		Channel:           merchant.Channel,
		MerchantRevision:  merchant.Revision,
		CredentialVersion: cred.Version,
		NotifyURL:         merchant.NotifyURL,
	}, nil
}

// ReadMerchantCredential 使用原商户历史版本或当前版本，不依赖新单绑定和启停。
func (s Service) ReadMerchantCredential(ctx context.Context, session *domain.Session, merchantID snowflake.ID, version int64) (Route, error) {
	if err := ctx.Err(); err != nil {
		return Route{}, err
	}
	if session == nil || session.Tenant != s.Tenant || merchantID <= 0 || version < 0 {
		return Route{}, domain.Invalid()
	}
	merchant, err := loadMerchant(session, merchantID, lockNone)
	if err != nil {
		return Route{}, err
	}
	return s.routeFor(session, merchant, version)
}

// LockPackage 以共享行锁读取已启用、版本匹配的档位，允许并发买家下单并与管理端修改串行。
func (s Service) LockPackage(ctx context.Context, tx *domain.Session, packageID snowflake.ID, expected int64) (*v1.RechargePackage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if tx == nil || tx.Tenant != s.Tenant || packageID <= 0 || expected <= 0 {
		return nil, domain.Invalid()
	}
	var row packageRecord
	err := applyLock(tx.Live("recharge_package").Where("id = ?", packageID), lockShare).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) || (err == nil && (row.Status != statusEnabled || row.Revision != expected)) {
		return nil, domain.Fail(xerr.CommerceConflict)
	}
	if err != nil {
		return nil, err
	}
	return packageView(row), nil
}

func loadBinding(session *domain.Session, method string, mode lockMode) (bindingRecord, error) {
	var row bindingRecord
	q := applyLock(session.Live("payment_binding").Where("method = ?", method), mode)
	err := q.Take(&row).Error
	return row, err
}

func bindingView(row bindingRecord) *v1.PaymentBinding {
	return &v1.PaymentBinding{Method: row.Method, MerchantId: row.MerchantID.String(), Enabled: row.Status == statusEnabled, Revision: decimal(row.Revision), Sort: row.Sort}
}

func validMethod(method string) bool {
	return method == "ALIPAY" || method == "WECHAT"
}

func validTerminal(terminal string) bool {
	return terminal == "DESKTOP" || terminal == "MOBILE"
}

func (s Service) boundMerchant(session *domain.Session, method, terminal string, mode lockMode) (MerchantRecord, error) {
	binding, err := loadBinding(session, method, mode)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return MerchantRecord{}, errNoRoute
	}
	if err != nil {
		return MerchantRecord{}, err
	}
	if binding.Status != statusEnabled || s.Supports == nil || !s.Supports(binding.Channel, method, terminal) {
		return MerchantRecord{}, errNoRoute
	}
	merchant, err := loadMerchant(session, binding.MerchantID, mode)
	if errors.Is(err, gorm.ErrRecordNotFound) || (err == nil && merchant.Status != statusEnabled) {
		return MerchantRecord{}, errNoRoute
	}
	return merchant, err
}

func (s Service) merchantFeatures(session *domain.Session, merchant MerchantRecord) (map[string]string, error) {
	record, err := loadCredential(session, merchant.ID, 0)
	if errors.Is(err, gorm.ErrRecordNotFound) || s.Keys == nil {
		return nil, errNoRoute
	}
	if err != nil {
		return nil, err
	}
	// 已认证的密文只能来自凭据校验后的写入路径。此处只读取终端开关。
	fields, err := s.Keys.open(record)
	if err != nil {
		return nil, errNoRoute
	}
	return fields, nil
}

func (s Service) routeFor(session *domain.Session, merchant MerchantRecord, version int64) (Route, error) {
	row, err := loadCredential(session, merchant.ID, version)
	if err != nil {
		return Route{}, err
	}
	fields, err := s.decryptValidated(merchant, row)
	if err != nil {
		return Route{}, err
	}
	return Route{
		MerchantID: merchant.ID, Channel: merchant.Channel, MerchantRef: merchant.MerchantRef, AppRef: merchant.AppRef,
		GatewayURL: merchant.GatewayURL, NotifyURL: merchant.NotifyURL,
		MerchantRevision: merchant.Revision, CredentialVersion: row.Version, Fields: fields,
	}, nil
}
