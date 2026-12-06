// Package configuration 以权威运行时设置及事务记录管理支付能力。
package configuration

import (
	"context"
	"errors"
	"math"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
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

// GetPaymentSettings 返回当前租户可公开的配置及修订。
func (s Service) GetPaymentSettings(ctx context.Context) (*v1.PaymentSettings, error) {
	session, err := domain.Open(ctx, s.DB, s.Tenant)
	if err != nil {
		return nil, err
	}
	if s.Settings == nil {
		return nil, domain.Fail(xerr.SettingsUnavailable)
	}
	result, err := s.Settings.GetManagedBool(ctx, v1.PaymentRechargeEnabled, settings.ReadAuthoritative)
	if err != nil {
		return nil, settingError(err)
	}
	view, err := s.readConfiguration(session)
	if err != nil {
		return nil, err
	}
	view.Enabled, view.Revision = result.Value, decimal(result.Version)
	return view, s.populateReadiness(ctx, session, view)
}

// SavePaymentSettings 以期望版本号提交充值总开关。
func (s Service) SavePaymentSettings(ctx context.Context, r *v1.SavePaymentSettingsRequest) (*v1.PaymentSettings, error) {
	session, err := domain.Open(ctx, s.DB, s.Tenant)
	if err != nil {
		return nil, err
	}
	if r.GetAddresses() != nil {
		if r.Enabled || r.Revision != "" {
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
		return view, s.populateReadiness(ctx, session, view)
	}
	rev, err := revision(r.GetRevision())
	if err != nil || r == nil {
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
	if r.Enabled && len(view.ReadinessIssues) != 0 {
		return nil, domain.Fail(xerr.CommerceRechargeUnavailable)
	}
	result, err := s.Settings.UpdateManagedBool(ctx, v1.PaymentRechargeEnabled, r.Enabled, rev)
	if err != nil {
		return nil, settingError(err)
	}
	view.Enabled, view.Revision = result.Value, decimal(result.Version)
	return view, nil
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
