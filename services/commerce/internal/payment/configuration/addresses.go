// Package configuration 管理当前经营租户的公网支付地址。
package configuration

import (
	"context"
	"errors"
	"net/netip"
	"net/url"
	"strings"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"gorm.io/gorm"
)

const (
	// maxNotifyOriginLen 限制回调源站长度，确保拼接通知路径和商户雪花 ID 后不超过 256 字节。
	maxNotifyOriginLen = 192
	// maxMerchantNotifyURLLen 限制商户可选自定义异步通知地址的最大长度，对齐下游渠道（如通联）256 字节上限。
	maxMerchantNotifyURLLen = 256
	// maxReturnURLLen 限制支付结果页回跳地址长度。
	maxReturnURLLen = 1024
)

type addressRecord struct {
	ConfigRecord
	NotifyOrigin string
	ReturnURL    string
}

// ValidateAddresses 检查回调源站及支付结果页的 HTTPS 地址。
func ValidateAddresses(notifyOrigin, returnURL string) error {
	if notifyOrigin != "" {
		u, err := parseAddress(notifyOrigin, maxNotifyOriginLen)
		if err != nil || u.RawQuery != "" || u.ForceQuery || (u.EscapedPath() != "" && u.EscapedPath() != "/") {
			return errors.New("invalid payment notification origin")
		}
	}
	if returnURL != "" {
		if _, err := parseAddress(returnURL, maxReturnURLLen); err != nil {
			return errors.New("invalid payment return URL")
		}
	}
	return nil
}

// ValidateMerchantNotifyURL 校验并规范化商户可选的 HTTPS 支付异步通知地址（空值表示沿用全局回调域名）。
func ValidateMerchantNotifyURL(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", nil
	}
	u, err := parseAddress(trimmed, maxMerchantNotifyURLLen)
	if err != nil || u.RawQuery != "" || u.ForceQuery {
		return "", errors.New("invalid merchant payment notify URL")
	}
	return trimmed, nil
}

// ResolveMerchantNotifyURL 解析商户实际生效的异步通知地址；优先使用商户自定义地址，否则使用全局回调域名拼接默认路径。
func ResolveMerchantNotifyURL(notifyOrigin, customNotifyURL, channelName, merchantID string) string {
	if custom := strings.TrimSpace(customNotifyURL); custom != "" {
		return custom
	}
	origin := strings.TrimRight(strings.TrimSpace(notifyOrigin), "/")
	if origin == "" || channelName == "" || merchantID == "" {
		return ""
	}
	return origin + "/blade-commerce/payment/notify/" + channelName + "/" + merchantID
}

func parseAddress(raw string, max int) (*url.URL, error) {
	u, err := url.Parse(raw)
	if !validText(raw, max, false) || len(raw) > max || err != nil || u.Scheme != "https" || u.Hostname() == "" ||
		u.Port() != "" || strings.Contains(u.Host, ":") || u.User != nil || u.Opaque != "" || strings.ContainsAny(raw, "#\\") {
		return nil, errors.New("invalid HTTPS address")
	}
	host := u.Hostname()
	if !strings.Contains(host, ".") || strings.HasPrefix(host, ".") || strings.HasSuffix(host, ".") || strings.Contains(host, "..") {
		return nil, errors.New("invalid HTTPS address")
	}
	if _, err := netip.ParseAddr(host); err == nil {
		return nil, errors.New("invalid HTTPS address")
	}
	if _, err := url.ParseQuery(u.RawQuery); err != nil {
		return nil, err
	}
	return u, nil
}

// Addresses 返回数据库配置或部署初始值，供运营和新订单读取。
func (s Service) Addresses(ctx context.Context, session *domain.Session) (*v1.PaymentAddresses, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if session == nil || session.Tenant != s.Tenant {
		return nil, domain.Invalid()
	}
	var row addressRecord
	// 保留 session.DB 上下文中由 domain.Open 注入的 DataScopeAll 与敏感 SQL 标记，避免被调用方 ctx 覆盖。
	err := session.Live("payment_address").Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return &v1.PaymentAddresses{NotifyOrigin: strings.TrimSuffix(s.DefaultNotifyOrigin, "/"), ReturnUrl: s.DefaultReturnURL, Revision: "0"}, nil
	}
	if err != nil {
		return nil, err
	}
	return &v1.PaymentAddresses{NotifyOrigin: row.NotifyOrigin, ReturnUrl: row.ReturnURL, Revision: decimal(row.Revision)}, nil
}

func saveAddresses(ctx context.Context, session *domain.Session, input *v1.PaymentAddresses) error {
	origin, target := strings.TrimSpace(input.NotifyOrigin), strings.TrimSpace(input.ReturnUrl)
	expected, err := revision(input.Revision)
	if err != nil || ValidateAddresses(origin, target) != nil || origin == "" {
		return domain.Invalid()
	}
	origin = strings.TrimSuffix(origin, "/")
	return configError(session.Transaction(ctx, func(tx *domain.Session) error {
		var row addressRecord
		err := domain.Lock(tx.Live("payment_address")).Take(&row).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			if expected != 0 {
				return domain.Fail(xerr.CommerceConflict)
			}
			row = addressRecord{ConfigRecord: newConfigRecord(tx, statusEnabled), NotifyOrigin: origin, ReturnURL: target}
			return tx.DB.Table("blade_commerce_payment_address").Create(&row).Error
		}
		if err != nil {
			return err
		}
		next, err := nextRevision(row.Revision, expected)
		if err != nil {
			return err
		}
		return updateConfig(tx, "payment_address", row.ID, expected, map[string]any{
			"notify_origin": origin, "return_url": target, "revision": next,
		})
	}))
}

func (s Service) populateReadiness(ctx context.Context, session *domain.Session, view *v1.PaymentSettings) error {
	addresses, err := s.Addresses(ctx, session)
	if err != nil {
		return err
	}
	customPolicy, err := s.CustomPolicy(ctx, session)
	if err != nil {
		return err
	}
	view.Addresses, view.EncryptionReady, view.CustomPolicy = addresses, s.Keys != nil, customPolicy
	if !view.EncryptionReady {
		view.ReadinessIssues = append(view.ReadinessIssues, "ENCRYPTION")
	}
	activeMerchant := make(map[string]bool, len(view.Merchants))
	hasCustomNotify := make(map[string]bool, len(view.Merchants))
	for _, merchant := range view.Merchants {
		activeMerchant[merchant.Id] = merchant.Enabled && merchant.CredentialConfigured
		hasCustomNotify[merchant.Id] = strings.TrimSpace(merchant.NotifyUrl) != ""
	}
	hasGlobalOrigin := strings.TrimSpace(addresses.NotifyOrigin) != ""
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
		view.ReadinessIssues = append(view.ReadinessIssues, "NOTIFY_ORIGIN")
	}
	if !activeBinding {
		view.ReadinessIssues = append(view.ReadinessIssues, "PAYMENT_METHOD")
	}
	if customPolicy.Enabled {
		return nil
	}
	for _, pack := range view.Packages {
		if pack.Enabled {
			return nil
		}
	}
	view.ReadinessIssues = append(view.ReadinessIssues, "RECHARGE_PACKAGE")
	return nil
}
