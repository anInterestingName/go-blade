package mail

import (
	"context"
	"encoding/json"
	"strings"
	"unicode/utf8"

	mailv1 "github.com/go-blade/api/proto/mail/v1"
	"github.com/go-blade/pkg/logger"
	pkgmail "github.com/go-blade/pkg/mail"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/system/internal/config"
	"gorm.io/gorm"
)

type cachedBrandRecord struct {
	Found           bool   `json:"found"`
	ChannelMode     string `json:"channelMode"`
	BrandName       string `json:"brandName"`
	LogoURL         string `json:"logoUrl"`
	PrimaryColor    string `json:"primaryColor"`
	DefaultFromName string `json:"defaultFromName"`
	FooterText      string `json:"footerText"`
	SupportEmail    string `json:"supportEmail"`
	SupportURL      string `json:"supportUrl"`
	Revision        int64  `json:"revision"`
	UpdateTime      string `json:"updateTime"`
}

// GetBrandProfile 查询当前租户的全局邮件品牌外观配置（命中 Redis ≤30s 缓存，未配置时返回系统默认值）。
func (s *Service) GetBrandProfile(ctx context.Context, tenantID string) (*mailv1.MailBrandProfile, error) {
	if err := s.requireDB(); err != nil {
		return nil, err
	}
	tid := strings.TrimSpace(tenantID)
	if !tenant.IsValidTenantID(tid) {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "租户标识无效")
	}

	rec, err := s.loadTenantBrandRecord(ctx, tid)
	if err != nil {
		return nil, err
	}
	return brandRecordToProto(rec, tid), nil
}

// SaveBrandProfile 校验并保存当前租户的全局邮件品牌外观配置，执行行锁与 revision 乐观锁（48410）并立即失效缓存。
func (s *Service) SaveBrandProfile(ctx context.Context, tenantID string, req *mailv1.SaveMailBrandProfileRequest) (*mailv1.MailBrandProfile, error) {
	if err := s.requireDB(); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "品牌外观保存请求不能为空")
	}
	tid := strings.TrimSpace(tenantID)
	if !tenant.IsValidTenantID(tid) {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "租户标识无效")
	}
	if req.GetRevision() < 0 {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "期望版本号不能为负数")
	}

	profile, err := normalizeAndValidateBrandRequest(req)
	if err != nil {
		return nil, err
	}

	userID, deptID, _ := extractActor(ctx)
	now := s.now()
	writeCtx := mailDBCtx(ctx, tid)

	var saved BrandProfileModel
	err = s.db.WithContext(writeCtx).Transaction(func(tx *gorm.DB) error {
		var rows []BrandProfileModel
		if err := withForUpdate(tx.Model(&BrandProfileModel{})).
			Where("tenant_id = ? AND is_deleted = 0", tid).
			Limit(2).
			Find(&rows).Error; err != nil {
			return xerr.NewCode(xerr.MailUnavailable)
		}

		if len(rows) == 0 {
			if req.GetRevision() != 0 {
				return xerr.NewCode(xerr.MailTemplateConflict)
			}
			row := BrandProfileModel{
				ID:              snowflake.NextID(),
				ChannelMode:     defaultChannelModeForTenant(tid),
				BrandName:       profile.BrandName,
				LogoURL:         profile.LogoURL,
				PrimaryColor:    profile.PrimaryColor,
				DefaultFromName: profile.DefaultFromName,
				FooterText:      profile.FooterText,
				SupportEmail:    profile.SupportEmail,
				SupportURL:      profile.SupportURL,
				Revision:        1,
				TenantID:        tid,
				CreateUser:      userID,
				CreateDept:      deptID,
				CreateTime:      now,
				UpdateUser:      userID,
				UpdateTime:      now,
				Status:          1,
				IsDeleted:       0,
			}
			if err := tx.Create(&row).Error; err != nil {
				if isUniqueConstraintErr(err) {
					return xerr.NewCode(xerr.MailTemplateConflict)
				}
				return xerr.NewCode(xerr.MailUnavailable)
			}
			saved = row
			return nil
		}

		existing := rows[0]
		if existing.Revision != req.GetRevision() {
			return xerr.NewCode(xerr.MailTemplateConflict)
		}

		nextRev := existing.Revision + 1
		res := tx.Model(&BrandProfileModel{}).
			Where("id = ? AND tenant_id = ? AND is_deleted = 0 AND revision = ?", existing.ID, tid, existing.Revision).
			Updates(map[string]any{
				"brand_name":        profile.BrandName,
				"logo_url":          profile.LogoURL,
				"primary_color":     profile.PrimaryColor,
				"default_from_name": profile.DefaultFromName,
				"footer_text":       profile.FooterText,
				"support_email":     profile.SupportEmail,
				"support_url":       profile.SupportURL,
				"revision":          nextRev,
				"update_user":       userID,
				"update_time":       now,
			})
		if res.Error != nil {
			return xerr.NewCode(xerr.MailUnavailable)
		}
		if res.RowsAffected != 1 {
			return xerr.NewCode(xerr.MailTemplateConflict)
		}

		existing.BrandName = profile.BrandName
		existing.LogoURL = profile.LogoURL
		existing.PrimaryColor = profile.PrimaryColor
		existing.DefaultFromName = profile.DefaultFromName
		existing.FooterText = profile.FooterText
		existing.SupportEmail = profile.SupportEmail
		existing.SupportURL = profile.SupportURL
		existing.Revision = nextRev
		existing.UpdateUser = userID
		existing.UpdateTime = now
		saved = existing
		return nil
	})
	if err != nil {
		return nil, err
	}

	// 品牌配置与租户发信策略共用 blade_mail_brand_profile.revision，提交后同步失效品牌与策略解析缓存。
	s.InvalidateBrandCache(ctx, tid)
	s.InvalidateTenantCache(ctx, tid)

	return brandRecordToProto(cachedBrandRecord{
		Found:           true,
		ChannelMode:     normalizeStoredChannelMode(tid, saved.ChannelMode),
		BrandName:       saved.BrandName,
		LogoURL:         saved.LogoURL,
		PrimaryColor:    saved.PrimaryColor,
		DefaultFromName: saved.DefaultFromName,
		FooterText:      saved.FooterText,
		SupportEmail:    saved.SupportEmail,
		SupportURL:      saved.SupportURL,
		Revision:        saved.Revision,
		UpdateTime:      formatRFC3339(saved.UpdateTime),
	}, tid), nil
}

func normalizeAndValidateBrandRequest(req *mailv1.SaveMailBrandProfileRequest) (pkgmail.BrandProfile, error) {
	// 在 TrimSpace 之前执行邮件头控制字符校验，避免首尾 \r\n 被静默吞掉。
	for _, field := range []struct {
		name string
		val  string
	}{
		{"brand_name", req.GetBrandName()},
		{"default_from_name", req.GetDefaultFromName()},
		{"logo_url", req.GetLogoUrl()},
		{"primary_color", req.GetPrimaryColor()},
		{"support_email", req.GetSupportEmail()},
		{"support_url", req.GetSupportUrl()},
	} {
		if err := pkgmail.ValidateHeaderValue(field.name, field.val); err != nil {
			return pkgmail.BrandProfile{}, err
		}
	}

	profile := pkgmail.BrandProfile{
		BrandName:       strings.TrimSpace(req.GetBrandName()),
		LogoURL:         strings.TrimSpace(req.GetLogoUrl()),
		PrimaryColor:    strings.ToUpper(strings.TrimSpace(req.GetPrimaryColor())),
		DefaultFromName: strings.TrimSpace(req.GetDefaultFromName()),
		FooterText:      strings.TrimSpace(req.GetFooterText()),
		SupportEmail:    strings.TrimSpace(req.GetSupportEmail()),
		SupportURL:      strings.TrimSpace(req.GetSupportUrl()),
	}
	if err := pkgmail.ValidateBrandProfile(profile); err != nil {
		return pkgmail.BrandProfile{}, err
	}
	if len(profile.LogoURL) > 512 {
		return pkgmail.BrandProfile{}, xerr.NewCodeError(xerr.RequestParamError, "品牌 Logo 链接不能超过 512 字符")
	}
	if len(profile.SupportURL) > 512 {
		return pkgmail.BrandProfile{}, xerr.NewCodeError(xerr.RequestParamError, "帮助中心链接不能超过 512 字符")
	}
	if utf8.RuneCountInString(profile.FooterText) > 500 {
		return pkgmail.BrandProfile{}, xerr.NewCodeError(xerr.RequestParamError, "页脚说明不能超过 500 字符")
	}
	return profile, nil
}

func (s *Service) loadTenantBrandRecord(ctx context.Context, tenantID string) (cachedBrandRecord, error) {
	cacheKey := BrandCacheKey(tenantID)
	if s.redis != nil {
		if raw, err := s.redis.GetCtx(ctx, cacheKey); err == nil && raw != "" {
			var cached cachedBrandRecord
			if jsonErr := json.Unmarshal([]byte(raw), &cached); jsonErr == nil {
				return cached, nil
			}
			_, _ = s.redis.DelCtx(ctx, cacheKey)
		}
	}

	row, found, err := s.findBrandProfileRow(ctx, tenantID)
	if err != nil {
		return cachedBrandRecord{}, err
	}

	var rec cachedBrandRecord
	if found {
		rec = cachedBrandRecord{
			Found:           true,
			ChannelMode:     normalizeStoredChannelMode(tenantID, row.ChannelMode),
			BrandName:       strings.TrimSpace(row.BrandName),
			LogoURL:         strings.TrimSpace(row.LogoURL),
			PrimaryColor:    strings.TrimSpace(row.PrimaryColor),
			DefaultFromName: strings.TrimSpace(row.DefaultFromName),
			FooterText:      row.FooterText,
			SupportEmail:    strings.TrimSpace(row.SupportEmail),
			SupportURL:      strings.TrimSpace(row.SupportURL),
			Revision:        row.Revision,
			UpdateTime:      formatRFC3339(row.UpdateTime),
		}
	} else {
		def := pkgmail.DefaultBrandProfile()
		rec = cachedBrandRecord{
			Found:        false,
			ChannelMode:  defaultChannelModeForTenant(tenantID),
			BrandName:    def.BrandName,
			PrimaryColor: def.PrimaryColor,
			Revision:     0,
		}
	}

	if s.redis != nil {
		if encoded, marshalErr := json.Marshal(rec); marshalErr == nil {
			ttlSec := s.cacheTTLSeconds()
			if setErr := s.redis.SetexCtx(ctx, cacheKey, string(encoded), ttlSec); setErr != nil {
				logger.Component("system.mail").Warn(ctx, "cache brand profile failed",
					logger.Event("system.mail.brand_cache.set_failed"),
					logger.String("target_tenant_id", tenantID),
					logger.Err(setErr),
				)
			}
		}
	}
	return rec, nil
}

// loadEffectiveBrandProfileForSend 在真实投递场景按「本租户覆盖 -> (继承平台模式下的 000000 品牌) -> 系统默认」解析生效品牌外观。
func (s *Service) loadEffectiveBrandProfileForSend(ctx context.Context, tenantID, effectiveSource string) pkgmail.BrandProfile {
	def := pkgmail.DefaultBrandProfile()
	if s == nil || s.db == nil {
		return def
	}
	rec, err := s.loadTenantBrandRecord(ctx, tenantID)
	if err == nil && rec.Found {
		return brandRecordToDomain(rec)
	}
	if effectiveSource == pkgmail.SourceInheritPlatform && tenantID != tenant.DefaultTenantID {
		platRec, platErr := s.loadTenantBrandRecord(ctx, tenant.DefaultTenantID)
		if platErr == nil && platRec.Found {
			return brandRecordToDomain(platRec)
		}
	}
	return def
}

func brandRecordToDomain(rec cachedBrandRecord) pkgmail.BrandProfile {
	def := pkgmail.DefaultBrandProfile()
	out := pkgmail.BrandProfile{
		BrandName:       strings.TrimSpace(rec.BrandName),
		LogoURL:         strings.TrimSpace(rec.LogoURL),
		PrimaryColor:    strings.TrimSpace(rec.PrimaryColor),
		DefaultFromName: strings.TrimSpace(rec.DefaultFromName),
		FooterText:      rec.FooterText,
		SupportEmail:    strings.TrimSpace(rec.SupportEmail),
		SupportURL:      strings.TrimSpace(rec.SupportURL),
	}
	if out.BrandName == "" {
		out.BrandName = def.BrandName
	}
	if out.PrimaryColor == "" {
		out.PrimaryColor = def.PrimaryColor
	}
	return out
}

func brandRecordToProto(rec cachedBrandRecord, tenantID string) *mailv1.MailBrandProfile {
	dom := brandRecordToDomain(rec)
	mode := normalizeStoredChannelMode(tenantID, rec.ChannelMode)
	return &mailv1.MailBrandProfile{
		ChannelMode:     mode,
		BrandName:       dom.BrandName,
		LogoUrl:         dom.LogoURL,
		PrimaryColor:    dom.PrimaryColor,
		DefaultFromName: dom.DefaultFromName,
		FooterText:      dom.FooterText,
		SupportEmail:    dom.SupportEmail,
		SupportUrl:      dom.SupportURL,
		Revision:        rec.Revision,
		IsCustomized:    rec.Found,
		UpdateTime:      rec.UpdateTime,
	}
}

func normalizeStoredChannelMode(tenantID, mode string) string {
	trimmed := strings.TrimSpace(mode)
	if !isValidChannelMode(trimmed) {
		return defaultChannelModeForTenant(tenantID)
	}
	if tenantID == tenant.DefaultTenantID && trimmed == pkgmail.ChannelModeInheritPlatform {
		return pkgmail.ChannelModeCustom
	}
	return trimmed
}

func (s *Service) cacheTTLSeconds() int {
	ttlSec := int(s.cacheTTL.Seconds())
	if ttlSec <= 0 {
		ttlSec = 1
	}
	maxSec := int(config.MaxMailCacheTTL.Seconds())
	if ttlSec > maxSec {
		ttlSec = maxSec
	}
	return ttlSec
}
