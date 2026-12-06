// Package configuration 以权威运行时设置及事务记录管理支付能力。
package configuration

import (
	"context"
	"errors"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"gorm.io/gorm"
)

// SettingsClient 提供权威读取、运营查询和并发版本更新。
type SettingsClient interface {
	GetBool(context.Context, settings.Definition, settings.ReadMode) (settings.BoolResult, error)
	GetManagedBool(context.Context, settings.Definition, settings.ReadMode) (settings.BoolResult, error)
	UpdateManagedBool(context.Context, settings.Definition, bool, int64) (settings.BoolResult, error)
}

// Service 管理支付配置并为充值流程解析渠道路由。
type Service struct {
	// DB 是支付配置数据库。
	DB *gorm.DB
	// Tenant 是经过服务配置的唯一经营租户。
	Tenant string
	// Keys 是显式注入的支付专用密钥环。
	Keys *Keyring
	// Settings 通过 System 读取或保存支付总开关。
	Settings SettingsClient
	// DefaultNotifyOrigin 是尚未保存地址时采用的部署回调源站。
	DefaultNotifyOrigin string
	// DefaultReturnURL 是尚未保存地址时采用的支付结果页。
	DefaultReturnURL string
	// Supports 检查渠道、支付方式和终端的组合能力。
	Supports func(channel, method, terminal string) bool
	// ValidateCredentials 验证凭据格式与不可变商户身份。
	ValidateCredentials func(channel, merchantRef, appRef string, fields map[string]string) error
}

// CheckoutEnabled 使用权威值判断新单是否可创建。
func (s Service) CheckoutEnabled(ctx context.Context) (bool, error) {
	if _, err := domain.Open(ctx, s.DB, s.Tenant); err != nil {
		return false, err
	}
	if s.Keys == nil {
		return false, nil
	}
	if s.Settings == nil {
		return false, domain.Fail(xerr.SettingsUnavailable)
	}
	result, err := s.Settings.GetBool(ctx, v1.PaymentRechargeEnabled, settings.ReadAuthoritative)
	return result.Value, settingError(err)
}

// DirectPayEnabled 使用权威值判断当前租户是否允许商品在线直付。
func (s Service) DirectPayEnabled(ctx context.Context) (bool, error) {
	if _, err := domain.Open(ctx, s.DB, s.Tenant); err != nil {
		return false, err
	}
	if s.Keys == nil {
		return false, nil
	}
	if s.Settings == nil {
		return false, domain.Fail(xerr.SettingsUnavailable)
	}
	result, err := s.Settings.GetBool(ctx, v1.PaymentDirectPayEnabled, settings.ReadAuthoritative)
	return result.Value, settingError(err)
}

// PromoOptionsEnabled 以短缓存模式读取充值优惠码总开关，供买家收银台控制优惠码入口显隐（故障时 fail-closed 返回 false）。
func (s Service) PromoOptionsEnabled(ctx context.Context) bool {
	if s.Settings == nil {
		return false
	}
	result, err := s.Settings.GetBool(ctx, v1.PromoRechargeEnabled, settings.ReadCached)
	if err != nil {
		return false
	}
	return result.Value
}

// GetPaymentSettings 返回当前租户可公开的配置及修订（并行读取充值与直付两项受管开关）。
func (s Service) GetPaymentSettings(ctx context.Context) (*v1.PaymentSettings, error) {
	session, err := domain.Open(ctx, s.DB, s.Tenant)
	if err != nil {
		return nil, err
	}
	if s.Settings == nil {
		return nil, domain.Fail(xerr.SettingsUnavailable)
	}
	rechargeRes, directPayRes, err := s.readManagedSwitchPair(ctx)
	if err != nil {
		return nil, err
	}
	view, err := s.readConfiguration(session)
	if err != nil {
		return nil, err
	}
	view.Enabled, view.Revision = rechargeRes.Value, decimal(rechargeRes.Version)
	view.DirectPayEnabled, view.DirectPayRevision = directPayRes.Value, decimal(directPayRes.Version)
	if err := s.populateReadiness(ctx, session, view); err != nil {
		return nil, err
	}
	if err := s.populatePlatformPolicy(ctx, session, view); err != nil {
		return nil, err
	}
	view.DirectPayReadinessIssues = computeDirectPayReadinessIssues(view)
	return view, nil
}

// SavePaymentSettings 按 scope（RECHARGE / DIRECT_PAY / PLATFORM_POLICY / ADDRESSES）正交更新支付设置，互不覆盖。
func (s Service) SavePaymentSettings(ctx context.Context, r *v1.SavePaymentSettingsRequest) (*v1.PaymentSettings, error) {
	session, err := domain.Open(ctx, s.DB, s.Tenant)
	if err != nil {
		return nil, err
	}
	if r == nil {
		return nil, domain.Invalid()
	}
	scope := r.GetScope()
	switch scope {
	case "":
		if r.GetAddresses() != nil {
			return s.savePaymentAddresses(ctx, session, r)
		}
		if r.DirectPayEnabled || r.DirectPayRevision != "" || r.GetPlatformPolicy() != nil {
			return nil, domain.Invalid()
		}
		return s.saveRechargeSwitch(ctx, session, r)
	case "ADDRESSES":
		if r.GetAddresses() == nil {
			return nil, domain.Invalid()
		}
		return s.savePaymentAddresses(ctx, session, r)
	case "RECHARGE":
		if r.GetAddresses() != nil || r.DirectPayEnabled || r.DirectPayRevision != "" || r.GetPlatformPolicy() != nil {
			return nil, domain.Invalid()
		}
		return s.saveRechargeSwitch(ctx, session, r)
	case "DIRECT_PAY":
		if r.GetAddresses() != nil || r.Enabled || r.Revision != "" || r.GetPlatformPolicy() != nil {
			return nil, domain.Invalid()
		}
		return s.saveDirectPaySwitch(ctx, session, r)
	case "PLATFORM_POLICY":
		if r.GetPlatformPolicy() == nil || r.GetAddresses() != nil || r.Enabled || r.Revision != "" || r.DirectPayEnabled || r.DirectPayRevision != "" {
			return nil, domain.Invalid()
		}
		return s.savePlatformPolicySettings(ctx, session, r.GetPlatformPolicy())
	default:
		return nil, domain.Invalid()
	}
}

func (s Service) populatePlatformPolicy(ctx context.Context, session *domain.Session, view *v1.PaymentSettings) error {
	policy, err := s.PlatformPolicy(ctx, session)
	if err != nil {
		return err
	}
	view.PlatformPolicy = policy
	return nil
}

func (s Service) savePlatformPolicySettings(ctx context.Context, session *domain.Session, policy *v1.PaymentPlatformPolicy) (*v1.PaymentSettings, error) {
	if s.Settings == nil {
		return nil, domain.Fail(xerr.SettingsUnavailable)
	}
	if _, _, err := s.readManagedSwitchPair(ctx); err != nil {
		return nil, err
	}
	if _, err := s.SavePlatformPolicy(ctx, session, policy); err != nil {
		return nil, err
	}
	return s.GetPaymentSettings(ctx)
}

func (s Service) readManagedSwitchPair(ctx context.Context) (settings.BoolResult, settings.BoolResult, error) {
	var (
		rechargeRes  settings.BoolResult
		directPayRes settings.BoolResult
		rechargeErr  error
		directPayErr error
		wg           sync.WaitGroup
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		rechargeRes, rechargeErr = s.Settings.GetManagedBool(ctx, v1.PaymentRechargeEnabled, settings.ReadAuthoritative)
	}()
	go func() {
		defer wg.Done()
		directPayRes, directPayErr = s.Settings.GetManagedBool(ctx, v1.PaymentDirectPayEnabled, settings.ReadAuthoritative)
	}()
	wg.Wait()
	if rechargeErr != nil {
		return settings.BoolResult{}, settings.BoolResult{}, settingError(rechargeErr)
	}
	if directPayErr != nil {
		return settings.BoolResult{}, settings.BoolResult{}, settingError(directPayErr)
	}
	return rechargeRes, directPayRes, nil
}

func (s Service) savePaymentAddresses(ctx context.Context, session *domain.Session, r *v1.SavePaymentSettingsRequest) (*v1.PaymentSettings, error) {
	if r.Enabled || r.Revision != "" || r.DirectPayEnabled || r.DirectPayRevision != "" || r.GetPlatformPolicy() != nil {
		return nil, domain.Invalid()
	}
	if s.Settings == nil {
		return nil, domain.Fail(xerr.SettingsUnavailable)
	}
	// 先确认设置读链路可用，再执行地址写入。
	view, err := s.GetPaymentSettings(ctx)
	if err != nil {
		return nil, err
	}
	if err := saveAddresses(ctx, session, r.Addresses); err != nil {
		return nil, err
	}
	view.ReadinessIssues = nil
	if err := s.populateReadiness(ctx, session, view); err != nil {
		return nil, err
	}
	view.DirectPayReadinessIssues = computeDirectPayReadinessIssues(view)
	return view, nil
}

func (s Service) saveRechargeSwitch(ctx context.Context, session *domain.Session, r *v1.SavePaymentSettingsRequest) (*v1.PaymentSettings, error) {
	rev, err := revision(r.GetRevision())
	if err != nil {
		return nil, domain.Invalid()
	}
	if s.Settings == nil || (r.Enabled && s.Keys == nil) {
		return nil, domain.Fail(xerr.SettingsUnavailable)
	}
	view, err := s.readConfiguration(session)
	if err != nil {
		return nil, err
	}
	if err := s.populateReadiness(ctx, session, view); err != nil {
		return nil, err
	}
	if err := s.populatePlatformPolicy(ctx, session, view); err != nil {
		return nil, err
	}
	view.DirectPayReadinessIssues = computeDirectPayReadinessIssues(view)
	if r.Enabled && len(view.ReadinessIssues) != 0 {
		return nil, domain.Fail(xerr.CommerceRechargeUnavailable)
	}
	result, err := s.Settings.UpdateManagedBool(ctx, v1.PaymentRechargeEnabled, r.Enabled, rev)
	if err != nil {
		return nil, settingError(err)
	}
	directRes, directErr := s.Settings.GetManagedBool(ctx, v1.PaymentDirectPayEnabled, settings.ReadAuthoritative)
	if directErr != nil {
		return nil, settingError(directErr)
	}
	view.Enabled, view.Revision = result.Value, decimal(result.Version)
	view.DirectPayEnabled, view.DirectPayRevision = directRes.Value, decimal(directRes.Version)
	return view, nil
}

func (s Service) saveDirectPaySwitch(ctx context.Context, session *domain.Session, r *v1.SavePaymentSettingsRequest) (*v1.PaymentSettings, error) {
	rev, err := revision(r.GetDirectPayRevision())
	if err != nil {
		return nil, domain.Invalid()
	}
	if s.Settings == nil || (r.DirectPayEnabled && s.Keys == nil) {
		return nil, domain.Fail(xerr.SettingsUnavailable)
	}
	view, err := s.readConfiguration(session)
	if err != nil {
		return nil, err
	}
	if err := s.populateReadiness(ctx, session, view); err != nil {
		return nil, err
	}
	if err := s.populatePlatformPolicy(ctx, session, view); err != nil {
		return nil, err
	}
	view.DirectPayReadinessIssues = computeDirectPayReadinessIssues(view)
	if r.DirectPayEnabled && len(view.DirectPayReadinessIssues) != 0 {
		return nil, domain.Fail(xerr.CommerceDirectPayUnavailable)
	}
	result, err := s.Settings.UpdateManagedBool(ctx, v1.PaymentDirectPayEnabled, r.DirectPayEnabled, rev)
	if err != nil {
		return nil, settingError(err)
	}
	rechargeRes, rechargeErr := s.Settings.GetManagedBool(ctx, v1.PaymentRechargeEnabled, settings.ReadAuthoritative)
	if rechargeErr != nil {
		return nil, settingError(rechargeErr)
	}
	view.Enabled, view.Revision = rechargeRes.Value, decimal(rechargeRes.Version)
	view.DirectPayEnabled, view.DirectPayRevision = result.Value, decimal(result.Version)
	return view, nil
}

func computeDirectPayReadinessIssues(view *v1.PaymentSettings) []string {
	var issues []string
	if !view.EncryptionReady {
		issues = append(issues, "ENCRYPTION")
	}
	activeMerchant := make(map[string]bool, len(view.Merchants))
	hasCustomNotify := make(map[string]bool, len(view.Merchants))
	for _, merchant := range view.Merchants {
		activeMerchant[merchant.Id] = merchant.Enabled && merchant.CredentialConfigured
		hasCustomNotify[merchant.Id] = strings.TrimSpace(merchant.NotifyUrl) != ""
	}
	hasGlobalOrigin := view.Addresses != nil && strings.TrimSpace(view.Addresses.NotifyOrigin) != ""
	activeBinding := false
	missingBoundNotify := false
	for _, binding := range view.Bindings {
		if binding.Enabled && activeMerchant[binding.MerchantId] {
			activeBinding = true
			if !hasGlobalOrigin && !hasCustomNotify[binding.MerchantId] {
				missingBoundNotify = true
			}
		}
	}
	if !hasGlobalOrigin && (!activeBinding || missingBoundNotify) {
		issues = append(issues, "NOTIFY_ORIGIN")
	}
	if !activeBinding {
		issues = append(issues, "PAYMENT_METHOD")
	}
	return issues
}

// ListDirectPayOptions 列出当前租户商品在线直付可用性、统一支付策略、按 sort 升序的支付方式及固定汇率边界。
func (s Service) ListDirectPayOptions(ctx context.Context, r *v1.RechargeOptionsRequest) (*v1.DirectPayOptions, error) {
	terminal := r.GetTerminal()
	if !validTerminal(terminal) {
		return nil, domain.Invalid()
	}
	session, err := domain.Open(ctx, s.DB, s.Tenant)
	if err != nil {
		return nil, err
	}
	policy, err := s.PlatformPolicy(ctx, session)
	if err != nil {
		return nil, err
	}
	enabled, err := s.DirectPayEnabled(ctx)
	if err != nil {
		return nil, err
	}
	out := &v1.DirectPayOptions{
		Enabled:           enabled,
		Methods:           []string{},
		MinAmountFen:      decimal(model.DirectPayMinCashAmountFen),
		MaxAmountFen:      decimal(model.DirectPayMaxCashAmountFen),
		PointsPerYuan:     decimal(model.DirectPayPointsPerYuan),
		BalancePayEnabled: policy.BalancePayEnabled,
		ComboPayEnabled:   policy.ComboPayEnabled,
		DefaultMethod:     policy.DefaultMethod,
		OrderedMethods:    make([]*v1.CheckoutPaymentMethod, 0, 3),
	}
	var bindings []bindingRecord
	if err := session.Live("payment_binding").Order("sort ASC, method ASC").Find(&bindings).Error; err != nil {
		return nil, err
	}
	var addresses *v1.PaymentAddresses
	if enabled {
		addresses, err = s.Addresses(ctx, session)
		if err != nil {
			return nil, err
		}
	}
	out.OrderedMethods = append(out.OrderedMethods, &v1.CheckoutPaymentMethod{
		Method:  DefaultMethodBalance,
		Sort:    policy.BalancePaySort,
		Enabled: policy.BalancePayEnabled,
	})
	for _, binding := range bindings {
		method := binding.Method
		if !validMethod(method) {
			continue
		}
		methodReady := false
		if enabled && binding.Status == statusEnabled && s.Supports != nil && s.Supports(binding.Channel, method, terminal) {
			merchant, mErr := loadMerchant(session, binding.MerchantID, lockNone)
			if mErr != nil && !errors.Is(mErr, gorm.ErrRecordNotFound) {
				return nil, mErr
			}
			if mErr == nil && merchant.Status == statusEnabled &&
				ResolveMerchantNotifyURL(addresses.NotifyOrigin, merchant.NotifyURL, merchant.Channel, merchant.ID.String()) != "" {
				fields, fErr := s.merchantFeatures(session, merchant)
				switch {
				case fErr == nil:
					if channel.SupportsMerchant(merchant.Channel, method, terminal, fields) {
						methodReady = true
						out.Methods = append(out.Methods, method)
					}
					clear(fields)
				case errors.Is(fErr, errNoRoute):
				default:
					return nil, fErr
				}
			}
		}
		out.OrderedMethods = append(out.OrderedMethods, &v1.CheckoutPaymentMethod{
			Method:  method,
			Sort:    binding.Sort,
			Enabled: methodReady,
		})
	}
	slices.SortStableFunc(out.OrderedMethods, func(a, b *v1.CheckoutPaymentMethod) int {
		if a.Sort != b.Sort {
			if a.Sort < b.Sort {
				return -1
			}
			return 1
		}
		return checkoutMethodRank(a.Method) - checkoutMethodRank(b.Method)
	})
	if enabled && strings.TrimSpace(addresses.NotifyOrigin) == "" && len(out.Methods) == 0 {
		out.Enabled = false
	}
	return out, nil
}

func settingError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, settings.ErrVersionConflict):
		return domain.Fail(xerr.SettingsConflict)
	case errors.Is(err, settings.ErrPermissionDenied):
		return domain.Fail(xerr.Forbidden)
	case errors.Is(err, settings.ErrUnauthenticated):
		return domain.Fail(xerr.Unauthorized)
	default:
		return domain.Fail(xerr.SettingsUnavailable)
	}
}

func (s Service) readConfiguration(session *domain.Session) (*v1.PaymentSettings, error) {
	// 只投影最新凭据版本号与身份锁定标记，避免管理端查询直接暴露密文。
	type merchantSummary struct {
		MerchantRecord
		// CredentialVersion 是商户最新凭据版本号，未配置时为 0。
		CredentialVersion int64
		// IdentityLocked 表示商户已产生支付单或对账差异。
		IdentityLocked bool
	}
	var merchants []merchantSummary
	err := session.DB.Table("blade_commerce_payment_merchant AS merchant").
		Select("merchant.*, COALESCE((SELECT MAX(credential.version) FROM blade_commerce_payment_credential AS credential WHERE credential.tenant_id = merchant.tenant_id AND credential.merchant_id = merchant.id), 0) AS credential_version, (EXISTS (SELECT 1 FROM blade_commerce_payment_order AS ord WHERE ord.tenant_id = merchant.tenant_id AND ord.merchant_id = merchant.id) OR EXISTS (SELECT 1 FROM blade_commerce_payment_discrepancy AS disc WHERE disc.tenant_id = merchant.tenant_id AND disc.merchant_id = merchant.id)) AS identity_locked").
		Where("merchant.tenant_id = ? AND merchant.is_deleted = 0", session.Tenant).
		Order("merchant.id").Find(&merchants).Error
	if err != nil {
		return nil, err
	}
	var bindings []bindingRecord
	if err := session.Live("payment_binding").Order("sort ASC, method ASC").Find(&bindings).Error; err != nil {
		return nil, err
	}
	packages, err := listPackages(session, false)
	if err != nil {
		return nil, err
	}
	view := &v1.PaymentSettings{Packages: packages, Merchants: make([]*v1.PaymentMerchant, 0, len(merchants)), Bindings: make([]*v1.PaymentBinding, 0, len(bindings))}
	for _, item := range merchants {
		wapEnabled := false
		if item.CredentialVersion > 0 {
			wapEnabled = s.readAlipayWapEnabled(session, item.MerchantRecord)
		}
		view.Merchants = append(view.Merchants, merchantView(item.MerchantRecord, item.CredentialVersion, wapEnabled, item.IdentityLocked))
	}
	for _, item := range bindings {
		view.Bindings = append(view.Bindings, bindingView(item))
	}
	return view, nil
}

func listPackages(session *domain.Session, enabledOnly bool) ([]*v1.RechargePackage, error) {
	q := session.Live("recharge_package")
	if enabledOnly {
		q = q.Where("status = ?", statusEnabled)
	}
	var rows []packageRecord
	if err := q.Order("sort,id").Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]*v1.RechargePackage, 0, len(rows))
	for _, row := range rows {
		out = append(out, packageView(row))
	}
	return out, nil
}

func decimal(v int64) string {
	return strconv.FormatInt(v, 10)
}

func revision(raw string) (int64, error) {
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n < 0 || decimal(n) != raw {
		return 0, domain.Invalid()
	}
	return n, nil
}

func nextRevision(current, expected int64) (int64, error) {
	if current != expected || current == math.MaxInt64 {
		return 0, domain.Fail(xerr.CommerceConflict)
	}
	return current + 1, nil
}

func validText(raw string, max int, optional bool) bool {
	return (optional || raw != "") && raw == strings.TrimSpace(raw) && utf8.ValidString(raw) &&
		utf8.RuneCountInString(raw) <= max && strings.IndexFunc(raw, unicode.IsControl) == -1
}

func configError(err error) error {
	if domain.Duplicate(err) {
		return domain.Fail(xerr.CommerceConflict)
	}
	return err
}
