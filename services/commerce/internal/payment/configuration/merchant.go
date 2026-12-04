// Package configuration 保存商户身份、配置版本与加密凭据。
package configuration

import (
	"context"
	"errors"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"gorm.io/gorm"
)

func merchantView(row MerchantRecord, credentialVersion int64, wapEnabled bool) *v1.PaymentMerchant {
	return &v1.PaymentMerchant{
		Id: row.ID.String(), Channel: row.Channel, MerchantRef: row.MerchantRef, AppRef: row.AppRef, Name: row.Name,
		Enabled: row.Status == statusEnabled, Revision: decimal(row.Revision), CredentialConfigured: credentialVersion > 0,
		GatewayUrl: row.GatewayURL, CredentialVersion: decimal(credentialVersion), WapEnabled: wapEnabled,
	}
}

func alipayWapFromFields(provider string, fields map[string]string) bool {
	return provider == channel.Alipay && channel.SupportsMerchant(channel.Alipay, channel.Alipay, channel.Mobile, fields)
}

func (s Service) readAlipayWapEnabled(session *domain.Session, merchant MerchantRecord) bool {
	if merchant.Channel != channel.Alipay || s.Keys == nil {
		return false
	}
	fields, err := s.merchantFeatures(session, merchant)
	if err != nil {
		return false
	}
	defer clear(fields)
	return alipayWapFromFields(merchant.Channel, fields)
}

// SavePaymentMerchant 创建商户，或按版本更新名称和启停。
func (s Service) SavePaymentMerchant(ctx context.Context, r *v1.SavePaymentMerchantRequest) (*v1.PaymentMerchant, error) {
	session, err := domain.Open(ctx, s.DB, s.Tenant)
	if err != nil {
		return nil, err
	}
	expected, err := revision(r.GetRevision())
	if err != nil || r == nil || !supportedChannel(r.Channel) ||
		!validText(r.Name, 100, false) {
		return nil, domain.Invalid()
	}
	appRef, gateway := r.AppRef, r.GatewayUrl
	if r.Channel == channel.Epay {
		gateway, err = channel.NormalizeEpayGateway(gateway)
		if err != nil {
			return nil, domain.Invalid()
		}
		appRef = domain.Digest(gateway)
	} else if gateway != "" {
		return nil, domain.Invalid()
	}
	if !channel.ValidMerchantIdentity(r.MerchantRef, appRef) {
		return nil, domain.Invalid()
	}
	replacing := len(r.CredentialFields) > 0
	if replacing {
		if s.Keys == nil || s.ValidateCredentials == nil {
			return nil, domain.Fail(xerr.SettingsUnavailable)
		}
		if !validCredentialSize(r.CredentialFields) || s.ValidateCredentials(r.Channel, r.MerchantRef, appRef, r.CredentialFields) != nil {
			return nil, domain.Invalid()
		}
	}
	id, err := domain.OptionalID(r.Id)
	if err != nil {
		return nil, err
	}
	if id == nil {
		if expected != 0 {
			return nil, domain.Fail(xerr.CommerceConflict)
		}
		if r.Enabled && (!replacing || !s.merchantSupported(r.Channel)) {
			return nil, domain.Invalid()
		}
		row := MerchantRecord{ConfigRecord: newConfigRecord(session, statusFor(r.Enabled)), Channel: r.Channel, MerchantRef: r.MerchantRef, AppRef: appRef, Name: r.Name, GatewayURL: gateway}
		err := session.Transaction(ctx, func(tx *domain.Session) error {
			if err := tx.DB.Table("blade_commerce_payment_merchant").Create(&row).Error; err != nil {
				return err
			}
			if replacing {
				return s.appendCredential(tx, row, row.Revision, r.CredentialFields)
			}
			return nil
		})
		if err != nil {
			return nil, configError(err)
		}
		var credVersion int64
		var wapEnabled bool
		if replacing {
			credVersion = row.Revision
			wapEnabled = alipayWapFromFields(row.Channel, r.CredentialFields)
		}
		return merchantView(row, credVersion, wapEnabled), nil
	}

	var view *v1.PaymentMerchant
	err = session.Transaction(ctx, func(tx *domain.Session) error {
		row, err := loadMerchant(tx, *id, lockUpdate)
		if err != nil {
			return err
		}
		next, err := nextRevision(row.Revision, expected)
		if err != nil {
			return err
		}
		if row.Channel != r.Channel || row.MerchantRef != r.MerchantRef || row.AppRef != appRef || row.GatewayURL != gateway {
			return domain.Invalid()
		}
		credentials, err := loadCredential(tx, row.ID, 0)
		configured := err == nil
		if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		if r.Enabled {
			if (!configured && !replacing) || !s.merchantSupported(row.Channel) {
				return domain.Invalid()
			}
		}
		wapEnabled := false
		if r.Enabled && !replacing {
			fields, err := s.decryptValidated(row, credentials)
			if err != nil {
				return err
			}
			wapEnabled = alipayWapFromFields(row.Channel, fields)
			clear(fields)
		} else if !replacing && configured {
			wapEnabled = s.readAlipayWapEnabled(tx, row)
		}
		credVersion := credentials.Version
		if replacing {
			if err := s.appendCredential(tx, row, next, r.CredentialFields); err != nil {
				return err
			}
			credVersion = next
			wapEnabled = alipayWapFromFields(row.Channel, r.CredentialFields)
		}
		if err := updateConfig(tx, "payment_merchant", row.ID, expected, map[string]any{"name": r.Name, "status": statusFor(r.Enabled), "revision": next}); err != nil {
			return err
		}
		row.Name, row.Status, row.Revision = r.Name, statusFor(r.Enabled), next
		view = merchantView(row, credVersion, wapEnabled)
		return nil
	})
	return view, configError(err)
}

// ReplacePaymentCredential 追加新凭据版本并递增其商户配置版本。
func (s Service) ReplacePaymentCredential(ctx context.Context, r *v1.ReplacePaymentCredentialRequest) (*v1.PaymentMerchant, error) {
	session, err := domain.Open(ctx, s.DB, s.Tenant)
	if err != nil {
		return nil, err
	}
	if s.Keys == nil || s.ValidateCredentials == nil {
		return nil, domain.Fail(xerr.SettingsUnavailable)
	}
	id, err := domain.ID(r.GetId())
	if err != nil {
		return nil, err
	}
	expected, err := domain.ParsePositive(r.GetRevision())
	if err != nil || !validCredentialSize(r.GetCredentialFields()) {
		return nil, domain.Invalid()
	}
	var view *v1.PaymentMerchant
	err = session.Transaction(ctx, func(tx *domain.Session) error {
		row, err := loadMerchant(tx, id, lockUpdate)
		if err != nil {
			return err
		}
		next, err := nextRevision(row.Revision, expected)
		if err != nil {
			return err
		}
		if err := s.ValidateCredentials(row.Channel, row.MerchantRef, row.AppRef, r.CredentialFields); err != nil {
			return domain.Invalid()
		}
		if err := s.appendCredential(tx, row, next, r.CredentialFields); err != nil {
			return err
		}
		if err := updateConfig(tx, "payment_merchant", row.ID, expected, map[string]any{"revision": next}); err != nil {
			return err
		}
		row.Revision = next
		view = merchantView(row, next, alipayWapFromFields(row.Channel, r.CredentialFields))
		return nil
	})
	return view, configError(err)
}

func (s Service) appendCredential(tx *domain.Session, merchant MerchantRecord, version int64, fields map[string]string) error {
	record := credentialRecord{
		ID: snowflake.NextID(), MerchantID: merchant.ID, Channel: merchant.Channel, Version: version,
		TenantID: tx.Tenant, CreateUser: tx.Actor.UserID, CreateTime: domain.Now(),
	}
	if err := s.Keys.seal(&record, fields); err != nil {
		return domain.Fail(xerr.SettingsUnavailable)
	}
	return tx.DB.Table("blade_commerce_payment_credential").Create(&record).Error
}

func supportedChannel(provider string) bool {
	return provider == channel.Alipay || provider == channel.WeChat || provider == channel.Allinpay || provider == channel.Epay
}

func (s Service) merchantSupported(channel string) bool {
	return s.supportsMethod(channel, "ALIPAY") || s.supportsMethod(channel, "WECHAT")
}

func (s Service) supportsMethod(channel, method string) bool {
	return s.Supports != nil && (s.Supports(channel, method, "DESKTOP") || s.Supports(channel, method, "MOBILE"))
}

func validCredentialSize(fields map[string]string) bool {
	if len(fields) == 0 || len(fields) > 16 {
		return false
	}
	total := 0
	for key, value := range fields {
		if len(key) == 0 || len(key) > 64 || len(value) == 0 || len(value) > 12<<10 {
			return false
		}
		total += len(key) + len(value)
	}
	return total <= 24<<10
}

// InspectMerchant 按当前经营租户只读加载未删除的商户元信息，不要求已配置凭据或密钥环就绪。
func (s Service) InspectMerchant(ctx context.Context, session *domain.Session, merchantID snowflake.ID) (MerchantRecord, error) {
	if err := ctx.Err(); err != nil {
		return MerchantRecord{}, err
	}
	if session == nil || session.Tenant != s.Tenant || merchantID <= 0 {
		return MerchantRecord{}, domain.Invalid()
	}
	return loadMerchant(session, merchantID, lockNone)
}

func loadMerchant(session *domain.Session, id snowflake.ID, mode lockMode) (MerchantRecord, error) {
	var row MerchantRecord
	q := applyLock(session.Live("payment_merchant").Where("id = ?", id), mode)
	err := q.Take(&row).Error
	return row, err
}

func loadCredential(session *domain.Session, id snowflake.ID, version int64) (credentialRecord, error) {
	var row credentialRecord
	q := session.Table("payment_credential").Where("merchant_id = ?", id)
	if version > 0 {
		q = q.Where("version = ?", version)
	}
	err := q.Order("version DESC").Take(&row).Error
	return row, err
}

func (s Service) decryptValidated(merchant MerchantRecord, row credentialRecord) (map[string]string, error) {
	if s.Keys == nil || s.ValidateCredentials == nil {
		return nil, domain.Fail(xerr.SettingsUnavailable)
	}
	fields, err := s.Keys.open(row)
	if err != nil || s.ValidateCredentials(merchant.Channel, merchant.MerchantRef, merchant.AppRef, fields) != nil {
		clear(fields)
		return nil, domain.Fail(xerr.SettingsUnavailable)
	}
	return fields, nil
}

func updateConfig(tx *domain.Session, table string, id snowflake.ID, expected int64, values map[string]any) error {
	updated := tx.Live(table).Where("id = ? AND revision = ?", id, expected).Updates(tx.Updates(values))
	if updated.Error != nil {
		return updated.Error
	}
	if updated.RowsAffected != 1 {
		return domain.Fail(xerr.CommerceConflict)
	}
	return nil
}
