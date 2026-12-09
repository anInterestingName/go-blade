package mail

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	mailv1 "github.com/go-blade/api/proto/mail/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/logger"
	pkgmail "github.com/go-blade/pkg/mail"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/system/internal/config"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"gorm.io/gorm"
)

const (
	mailPlatformVersionKey      = "blade:system:mail:platform_ver"
	mailResolvedCacheKeyPrefix  = "blade:system:mail:resolved:"
	mailBrandCacheKeyPrefix     = "blade:system:mail:brand:"
	mailTemplateCacheKeyPrefix  = "blade:system:mail:template:"
	mailTestRateLimitKeyPrefix  = "blade:system:mail:test_rl:"
	mailCacheInvalidationWindow = 2 * time.Second
)

// RedisStore 抽象邮件配置缓存与诊断试发频控所需的最小 Redis 操作集（*zeroredis.Redis 原生满足）。
type RedisStore interface {
	GetCtx(ctx context.Context, key string) (string, error)
	SetexCtx(ctx context.Context, key, value string, seconds int) error
	DelCtx(ctx context.Context, keys ...string) (int, error)
	IncrCtx(ctx context.Context, key string) (int64, error)
	ScriptRunCtx(ctx context.Context, script *zeroredis.Script, keys []string, args ...any) (any, error)
}

// ServiceOptions 装配系统邮件领域服务的运行依赖与测试注入点。
type ServiceOptions struct {
	DB              *gorm.DB
	Redis           RedisStore
	Keyring         *Keyring
	Config          config.MailConfig
	DialOptions     *pkgmail.DialOptions
	ProviderFactory func(providerName string) (pkgmail.Provider, error)
	Now             func() time.Time
}

type rateLimitWindow struct {
	count    int
	expireAt time.Time
}

// Service 封装系统微服务的邮件通道管理、两级租户策略解析、Redis ≤30s 非敏感缓存失效与四段诊断核心逻辑。
type Service struct {
	db              *gorm.DB
	redis           RedisStore
	keyring         *Keyring
	cfg             config.MailConfig
	cacheTTL        time.Duration
	dialOpts        pkgmail.DialOptions
	providerFactory func(providerName string) (pkgmail.Provider, error)
	testRateLimit   int
	nowFn           func() time.Time

	rlMu      sync.Mutex
	rlWindows map[string]rateLimitWindow
}

// NewService 构造系统邮件领域服务实例。
func NewService(opts ServiceOptions) *Service {
	dialOpts := pkgmail.DialOptions{
		AllowLocalDebugHost: opts.Config.AllowLocalDebugHost,
	}
	if opts.DialOptions != nil {
		dialOpts = *opts.DialOptions
	}
	providerFactory := opts.ProviderFactory
	if providerFactory == nil {
		providerFactory = pkgmail.NewProvider
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	return &Service{
		db:              opts.DB,
		redis:           opts.Redis,
		keyring:         opts.Keyring,
		cfg:             opts.Config,
		cacheTTL:        opts.Config.ResolveCacheTTL(),
		dialOpts:        dialOpts,
		providerFactory: providerFactory,
		testRateLimit:   opts.Config.ResolveTestRateLimitPerMinute(),
		nowFn:           nowFn,
		rlWindows:       make(map[string]rateLimitWindow),
	}
}

// KeyringReady 报告当前进程邮件凭据加密密钥环是否已就绪。
func (s *Service) KeyringReady() bool {
	return s != nil && s.keyring != nil && s.keyring.Ready()
}

// DialOptions 返回生效的 SSRF 拨号护栏与超时配置副本。
func (s *Service) DialOptions() pkgmail.DialOptions {
	if s == nil {
		return pkgmail.DialOptions{}
	}
	return s.dialOpts
}

func (s *Service) now() time.Time {
	if s != nil && s.nowFn != nil {
		return s.nowFn().UTC()
	}
	return time.Now().UTC()
}

func (s *Service) requireDB() error {
	if s == nil || s.db == nil {
		return xerr.NewCode(xerr.MailUnavailable)
	}
	return nil
}

// mailDBCtx 构造严格绑定目标租户并豁免部门级 DataScope 的数据库上下文，同时保留原始操作者 JWT Claims。
func mailDBCtx(ctx context.Context, targetTenantID string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return database.WithDataScope(tenant.WithTenant(ctx, targetTenantID), database.DataScope{Type: database.DataScopeAll})
}

// ResolvedChannel 表示当前租户最终生效发信路径的非敏感元数据快照（绝不包含任何凭据明文或密文）。
type ResolvedChannel struct {
	TenantID              string       `json:"tenantId"`
	ChannelMode           string       `json:"channelMode"`
	PolicyRevision        int64        `json:"policyRevision"`
	EffectiveSource       string       `json:"effectiveSource"`
	Available             bool         `json:"available"`
	OwnerTenantID         string       `json:"ownerTenantId"`
	ChannelID             snowflake.ID `json:"channelId"`
	ChannelName           string       `json:"channelName"`
	Provider              string       `json:"provider"`
	Preset                string       `json:"preset"`
	Host                  string       `json:"host"`
	Port                  int          `json:"port"`
	SecurityMode          string       `json:"securityMode"`
	Username              string       `json:"username"`
	FromAddress           string       `json:"fromAddress"`
	FromName              string       `json:"fromName"`
	ReplyTo               string       `json:"replyTo"`
	CredentialVersion     int64        `json:"credentialVersion"`
	ReadOnly              bool         `json:"readOnly"`
	EnvFallbackConfigured bool         `json:"envFallbackConfigured"`
}

func defaultChannelModeForTenant(tenantID string) string {
	if tenantID == tenant.DefaultTenantID {
		return pkgmail.ChannelModeCustom
	}
	return pkgmail.ChannelModeInheritPlatform
}

func isValidChannelMode(mode string) bool {
	return mode == pkgmail.ChannelModeInheritPlatform ||
		mode == pkgmail.ChannelModeCustom ||
		mode == pkgmail.ChannelModeDisabled
}

// ResolveEffectiveChannel 按两级租户策略解析指定租户最终生效发信通道元数据（命中 Redis ≤30s 非敏感缓存，未命中回源 DB）。
func (s *Service) ResolveEffectiveChannel(ctx context.Context, tenantID string) (ResolvedChannel, error) {
	if err := s.requireDB(); err != nil {
		return ResolvedChannel{}, err
	}
	tid := strings.TrimSpace(tenantID)
	if !tenant.IsValidTenantID(tid) {
		return ResolvedChannel{}, xerr.NewCodeError(xerr.RequestParamError, "租户标识无效")
	}

	platformVer := s.readPlatformVersion(ctx)
	cacheKey := resolvedCacheKey(tid, platformVer)
	if s.redis != nil {
		if raw, err := s.redis.GetCtx(ctx, cacheKey); err == nil && raw != "" {
			var cached ResolvedChannel
			if jsonErr := json.Unmarshal([]byte(raw), &cached); jsonErr == nil && cached.TenantID == tid {
				return cached, nil
			}
			_, _ = s.redis.DelCtx(ctx, cacheKey)
		}
	}

	resolved, err := s.resolveEffectiveChannelFromDB(ctx, tid)
	if err != nil {
		return ResolvedChannel{}, err
	}

	if s.redis != nil {
		if encoded, err := json.Marshal(resolved); err == nil {
			ttlSec := int(s.cacheTTL.Seconds())
			if ttlSec <= 0 {
				ttlSec = 1
			}
			if ttlSec > int(config.MaxMailCacheTTL.Seconds()) {
				ttlSec = int(config.MaxMailCacheTTL.Seconds())
			}
			if setErr := s.redis.SetexCtx(ctx, cacheKey, string(encoded), ttlSec); setErr != nil {
				logger.Component("system.mail").Warn(ctx, "cache resolved channel failed",
					logger.Event("system.mail.resolved_cache.set_failed"),
					logger.String("target_tenant_id", tid),
					logger.Err(setErr),
				)
			}
		}
	}
	return resolved, nil
}

func (s *Service) resolveEffectiveChannelFromDB(ctx context.Context, tenantID string) (ResolvedChannel, error) {
	profile, found, err := s.findBrandProfileRow(ctx, tenantID)
	if err != nil {
		return ResolvedChannel{}, err
	}
	mode := defaultChannelModeForTenant(tenantID)
	var policyRevision int64
	if found {
		mode = strings.TrimSpace(profile.ChannelMode)
		if !isValidChannelMode(mode) {
			mode = defaultChannelModeForTenant(tenantID)
		}
		if tenantID == tenant.DefaultTenantID && mode == pkgmail.ChannelModeInheritPlatform {
			mode = pkgmail.ChannelModeCustom
		}
		policyRevision = profile.Revision
	}

	envCfg, envOK := s.cfg.ResolveEnvFallback()
	base := ResolvedChannel{
		TenantID:              tenantID,
		ChannelMode:           mode,
		PolicyRevision:        policyRevision,
		EnvFallbackConfigured: envOK,
	}

	switch mode {
	case pkgmail.ChannelModeDisabled:
		base.EffectiveSource = pkgmail.SourceDisabled
		base.Available = false
		return base, nil

	case pkgmail.ChannelModeCustom:
		ch, hasActive, err := s.findActiveChannelRow(ctx, tenantID)
		if err != nil {
			return ResolvedChannel{}, err
		}
		if hasActive {
			applyDBChannelToResolved(&base, ch, pkgmail.SourceCustom, tenantID, false)
			return base, nil
		}
		// 平台管理租户 000000 在无数据库活跃通道时只读回退部署环境变量 SMTP_*；
		// 非管理租户在 CUSTOM 模式下严格 Fail-Closed，绝不静默回退到平台或环境变量。
		if tenantID == tenant.DefaultTenantID && envOK {
			applyEnvFallbackToResolved(&base, envCfg, pkgmail.SourceEnvFallback)
			return base, nil
		}
		base.EffectiveSource = pkgmail.SourceUnconfigured
		base.Available = false
		return base, nil

	case pkgmail.ChannelModeInheritPlatform:
		plat, err := s.resolvePlatformChannelFromDB(ctx, envCfg, envOK)
		if err != nil {
			return ResolvedChannel{}, err
		}
		if !plat.Available {
			base.EffectiveSource = pkgmail.SourceUnconfigured
			base.Available = false
			return base, nil
		}
		base.EffectiveSource = pkgmail.SourceInheritPlatform
		base.Available = true
		base.OwnerTenantID = tenant.DefaultTenantID
		base.ChannelID = plat.ChannelID
		base.ChannelName = plat.ChannelName
		base.Provider = plat.Provider
		base.Preset = plat.Preset
		base.Host = plat.Host
		base.Port = plat.Port
		base.SecurityMode = plat.SecurityMode
		base.Username = plat.Username
		base.FromAddress = plat.FromAddress
		base.FromName = plat.FromName
		base.ReplyTo = plat.ReplyTo
		base.CredentialVersion = plat.CredentialVersion
		base.ReadOnly = true
		return base, nil

	default:
		base.EffectiveSource = pkgmail.SourceUnconfigured
		base.Available = false
		return base, nil
	}
}

func (s *Service) resolvePlatformChannelFromDB(ctx context.Context, envCfg pkgmail.ChannelConfig, envOK bool) (ResolvedChannel, error) {
	platID := tenant.DefaultTenantID
	profile, found, err := s.findBrandProfileRow(ctx, platID)
	if err != nil {
		return ResolvedChannel{}, err
	}
	mode := pkgmail.ChannelModeCustom
	var revision int64
	if found {
		mode = strings.TrimSpace(profile.ChannelMode)
		if mode == "" || mode == pkgmail.ChannelModeInheritPlatform {
			mode = pkgmail.ChannelModeCustom
		}
		revision = profile.Revision
	}
	res := ResolvedChannel{
		TenantID:              platID,
		ChannelMode:           mode,
		PolicyRevision:        revision,
		EnvFallbackConfigured: envOK,
	}
	if mode == pkgmail.ChannelModeDisabled {
		res.EffectiveSource = pkgmail.SourceDisabled
		res.Available = false
		return res, nil
	}
	ch, hasActive, err := s.findActiveChannelRow(ctx, platID)
	if err != nil {
		return ResolvedChannel{}, err
	}
	if hasActive {
		applyDBChannelToResolved(&res, ch, pkgmail.SourceCustom, platID, false)
		return res, nil
	}
	if envOK {
		applyEnvFallbackToResolved(&res, envCfg, pkgmail.SourceEnvFallback)
		return res, nil
	}
	res.EffectiveSource = pkgmail.SourceUnconfigured
	res.Available = false
	return res, nil
}

func applyDBChannelToResolved(dst *ResolvedChannel, ch ChannelModel, source, ownerTenantID string, readOnly bool) {
	dst.EffectiveSource = source
	dst.Available = true
	dst.OwnerTenantID = ownerTenantID
	dst.ChannelID = ch.ID
	dst.ChannelName = ch.Name
	dst.Provider = ch.Provider
	dst.Preset = ch.Preset
	dst.Host = ch.Host
	dst.Port = ch.Port
	dst.SecurityMode = ch.SecurityMode
	dst.Username = ch.Username
	dst.FromAddress = ch.FromAddress
	dst.FromName = ch.FromName
	dst.ReplyTo = ch.ReplyTo
	dst.CredentialVersion = ch.CredentialVersion
	dst.ReadOnly = readOnly
}

func applyEnvFallbackToResolved(dst *ResolvedChannel, cfg pkgmail.ChannelConfig, source string) {
	dst.EffectiveSource = source
	dst.Available = true
	dst.OwnerTenantID = tenant.DefaultTenantID
	dst.ChannelID = 0
	dst.ChannelName = "ENV_FALLBACK"
	dst.Provider = cfg.Provider
	dst.Preset = "env_fallback"
	dst.Host = cfg.Host
	dst.Port = cfg.Port
	dst.SecurityMode = cfg.SecurityMode
	dst.Username = cfg.Username
	dst.FromAddress = cfg.FromAddress
	dst.FromName = cfg.FromName
	dst.ReplyTo = cfg.ReplyTo
	dst.CredentialVersion = 0
	dst.ReadOnly = true
}

func (s *Service) findBrandProfileRow(ctx context.Context, tenantID string) (BrandProfileModel, bool, error) {
	var row BrandProfileModel
	err := s.db.WithContext(mailDBCtx(ctx, tenantID)).
		Where("tenant_id = ? AND is_deleted = 0", tenantID).
		Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return BrandProfileModel{}, false, nil
	}
	if err != nil {
		return BrandProfileModel{}, false, xerr.NewCode(xerr.MailUnavailable)
	}
	return row, true, nil
}

func (s *Service) findActiveChannelRow(ctx context.Context, tenantID string) (ChannelModel, bool, error) {
	var row ChannelModel
	err := s.db.WithContext(mailDBCtx(ctx, tenantID)).
		Where("tenant_id = ? AND is_deleted = 0 AND is_active = ?", tenantID, true).
		Order("id DESC").
		Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return ChannelModel{}, false, nil
	}
	if err != nil {
		return ChannelModel{}, false, xerr.NewCode(xerr.MailUnavailable)
	}
	return row, true, nil
}

// GetMailOverview 查询当前租户发信策略、生效渠道脱敏摘要、密钥环就绪态与服务商预设清单。
func (s *Service) GetMailOverview(ctx context.Context, tenantID, locale string) (*mailv1.MailOverview, error) {
	resolved, err := s.ResolveEffectiveChannel(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	return s.buildOverviewProto(resolved, pkgmail.NormalizeLocale(locale)), nil
}

// UpdateMailPolicy 在事务内使用行锁与 revision 乐观锁更新当前租户邮件发信策略，并立即失效缓存。
func (s *Service) UpdateMailPolicy(ctx context.Context, tenantID, channelMode string, expectedRevision int64, locale string) (*mailv1.MailOverview, error) {
	if err := s.requireDB(); err != nil {
		return nil, err
	}
	tid := strings.TrimSpace(tenantID)
	if !tenant.IsValidTenantID(tid) {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "租户标识无效")
	}
	targetMode := strings.TrimSpace(channelMode)
	if !isValidChannelMode(targetMode) {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "无效的邮件发信策略，仅支持 INHERIT_PLATFORM、CUSTOM 或 DISABLED")
	}
	if tid == tenant.DefaultTenantID && targetMode == pkgmail.ChannelModeInheritPlatform {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "平台管理租户不支持继承平台默认通道")
	}
	if expectedRevision < 0 {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "期望版本号不能为负数")
	}

	userID, deptID, _ := extractActor(ctx)
	now := s.now()
	writeCtx := mailDBCtx(ctx, tid)

	err := s.db.WithContext(writeCtx).Transaction(func(tx *gorm.DB) error {
		var rows []BrandProfileModel
		if err := withForUpdate(tx.Model(&BrandProfileModel{})).
			Where("tenant_id = ? AND is_deleted = 0", tid).
			Limit(2).
			Find(&rows).Error; err != nil {
			return xerr.NewCode(xerr.MailUnavailable)
		}

		if len(rows) == 0 {
			if expectedRevision != 0 {
				return xerr.NewCode(xerr.MailChannelConflict)
			}
			defBrand := pkgmail.DefaultBrandProfile()
			row := BrandProfileModel{
				ID:           snowflake.NextID(),
				ChannelMode:  targetMode,
				BrandName:    defBrand.BrandName,
				PrimaryColor: defBrand.PrimaryColor,
				Revision:     1,
				TenantID:     tid,
				CreateUser:   userID,
				CreateDept:   deptID,
				CreateTime:   now,
				UpdateUser:   userID,
				UpdateTime:   now,
				Status:       1,
				IsDeleted:    0,
			}
			if err := tx.Create(&row).Error; err != nil {
				if isUniqueConstraintErr(err) {
					return xerr.NewCode(xerr.MailChannelConflict)
				}
				return xerr.NewCode(xerr.MailUnavailable)
			}
			return nil
		}

		existing := rows[0]
		if existing.Revision != expectedRevision {
			return xerr.NewCode(xerr.MailChannelConflict)
		}
		if existing.ChannelMode == targetMode {
			return nil
		}

		res := tx.Model(&BrandProfileModel{}).
			Where("id = ? AND tenant_id = ? AND is_deleted = 0 AND revision = ?", existing.ID, tid, expectedRevision).
			Updates(map[string]any{
				"channel_mode": targetMode,
				"revision":     existing.Revision + 1,
				"update_user":  userID,
				"update_time":  now,
			})
		if res.Error != nil {
			return xerr.NewCode(xerr.MailUnavailable)
		}
		if res.RowsAffected != 1 {
			return xerr.NewCode(xerr.MailChannelConflict)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	s.InvalidateTenantCache(ctx, tid)
	s.InvalidateBrandCache(ctx, tid)
	return s.GetMailOverview(ctx, tid, locale)
}

func (s *Service) buildOverviewProto(resolved ResolvedChannel, locale string) *mailv1.MailOverview {
	isPlatform := resolved.TenantID == tenant.DefaultTenantID
	presets := pkgmail.Presets()
	presetProtos := make([]*mailv1.MailProviderPreset, 0, len(presets))
	for _, p := range presets {
		label := p.LabelZH
		hint := p.HintZH
		if locale == pkgmail.LocaleENUS {
			label = p.LabelEN
			hint = p.HintEN
		}
		presetProtos = append(presetProtos, &mailv1.MailProviderPreset{
			Code:         p.Code,
			Label:        label,
			Provider:     p.Provider,
			Host:         p.Host,
			Port:         int32(p.Port),
			SecurityMode: p.SecurityMode,
			Hint:         hint,
		})
	}

	return &mailv1.MailOverview{
		TenantId:              resolved.TenantID,
		IsPlatformTenant:      isPlatform,
		ChannelMode:           resolved.ChannelMode,
		PolicyRevision:        resolved.PolicyRevision,
		EffectiveSource:       resolved.EffectiveSource,
		Ready:                 resolved.Available,
		KeyringReady:          s.KeyringReady(),
		EnvFallbackConfigured: isPlatform && resolved.EnvFallbackConfigured,
		EffectiveSummary:      buildEffectiveSummaryProto(resolved, locale),
		Presets:               presetProtos,
	}
}

func buildEffectiveSummaryProto(resolved ResolvedChannel, locale string) *mailv1.MailEffectiveSummary {
	en := locale == pkgmail.LocaleENUS
	switch resolved.EffectiveSource {
	case pkgmail.SourceCustom:
		summary := fmt.Sprintf("当前使用租户自定义通道「%s」(%s)", resolved.ChannelName, resolved.Provider)
		if en {
			summary = fmt.Sprintf("Using tenant custom channel '%s' (%s)", resolved.ChannelName, resolved.Provider)
		}
		return &mailv1.MailEffectiveSummary{
			Source:       pkgmail.SourceCustom,
			Available:    true,
			ChannelId:    resolved.ChannelID.Int64(),
			ChannelName:  resolved.ChannelName,
			Provider:     resolved.Provider,
			Host:         resolved.Host,
			Port:         int32(resolved.Port),
			SecurityMode: resolved.SecurityMode,
			FromAddress:  resolved.FromAddress,
			FromName:     resolved.FromName,
			ReadOnly:     false,
			Summary:      summary,
		}

	case pkgmail.SourceInheritPlatform:
		// 非管理租户继承平台默认通道时严禁暴露平台 000000 的通道 ID、主机地址、端口或发件账号细节。
		channelLabel := "平台默认发信通道"
		summary := "当前继承平台默认发信通道（只读）；如需独立域名与发信额度，可切换为租户自定义模式"
		if en {
			channelLabel = "Platform default mail channel"
			summary = "Inheriting platform default mail channel (read-only). Switch to Custom mode to configure a tenant-specific channel."
		}
		return &mailv1.MailEffectiveSummary{
			Source:       pkgmail.SourceInheritPlatform,
			Available:    true,
			ChannelId:    0,
			ChannelName:  channelLabel,
			Provider:     resolved.Provider,
			Host:         "",
			Port:         0,
			SecurityMode: resolved.SecurityMode,
			FromAddress:  "",
			FromName:     "",
			ReadOnly:     true,
			Summary:      summary,
		}

	case pkgmail.SourceEnvFallback:
		summary := "当前由部署环境变量 SMTP_* 提供只读兜底；新增并启用数据库发信通道后将自动接管"
		if en {
			summary = "Using read-only SMTP_* environment fallback. Create and activate a database channel to take over."
		}
		return &mailv1.MailEffectiveSummary{
			Source:       pkgmail.SourceEnvFallback,
			Available:    true,
			ChannelId:    0,
			ChannelName:  "ENV_FALLBACK",
			Provider:     resolved.Provider,
			Host:         resolved.Host,
			Port:         int32(resolved.Port),
			SecurityMode: resolved.SecurityMode,
			FromAddress:  resolved.FromAddress,
			FromName:     resolved.FromName,
			ReadOnly:     true,
			Summary:      summary,
		}

	case pkgmail.SourceDisabled:
		summary := "当前租户已显式停用邮件发信能力"
		if en {
			summary = "Mail delivery is explicitly disabled for this tenant."
		}
		return &mailv1.MailEffectiveSummary{
			Source:    pkgmail.SourceDisabled,
			Available: false,
			Summary:   summary,
		}

	default:
		summary := "当前未配置可用的邮件发信通道"
		if resolved.ChannelMode == pkgmail.ChannelModeCustom {
			summary = "当前租户处于自定义模式但未启用任何通道，邮件发信已按安全策略拒绝"
			if en {
				summary = "Custom mode is enabled without an active channel; mail delivery is fail-closed."
			}
		} else if resolved.ChannelMode == pkgmail.ChannelModeInheritPlatform {
			summary = "平台管理租户当前尚未配置可用发信通道，请先在平台侧完成配置或切换为租户自定义模式"
			if en {
				summary = "Platform default mail channel is not available yet."
			}
		} else if en {
			summary = "No available mail channel is configured."
		}
		return &mailv1.MailEffectiveSummary{
			Source:    pkgmail.SourceUnconfigured,
			Available: false,
			Summary:   summary,
		}
	}
}

// OpenCredential 查询并解密指定通道版本的凭据明文字节切片，调用方必须负责 defer pkgmail.ClearBytes(secret)。
func (s *Service) OpenCredential(ctx context.Context, ownerTenantID string, channelID snowflake.ID, version int64) ([]byte, error) {
	if err := s.requireDB(); err != nil {
		return nil, err
	}
	if s.keyring == nil {
		return nil, xerr.NewCode(xerr.MailKeyringUnavailable)
	}
	var cred CredentialModel
	err := s.db.WithContext(mailDBCtx(ctx, ownerTenantID)).
		Where("tenant_id = ? AND channel_id = ? AND version = ?", ownerTenantID, channelID, version).
		Take(&cred).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, xerr.NewCode(xerr.MailCredentialRequired)
	}
	if err != nil {
		return nil, xerr.NewCode(xerr.MailUnavailable)
	}
	return s.keyring.Open(cred)
}

// OpenResolvedChannelConfig 根据已解析通道元数据打开运行期发信配置与明文字节切片；
// 调用方必须负责 defer pkgmail.ClearBytes(secretBytes)。
func (s *Service) OpenResolvedChannelConfig(ctx context.Context, resolved ResolvedChannel) (pkgmail.ChannelConfig, []byte, error) {
	if !resolved.Available {
		return pkgmail.ChannelConfig{}, nil, xerr.NewCode(xerr.MailUnavailable)
	}
	if resolved.ChannelID == 0 && resolved.Preset == "env_fallback" {
		envCfg, ok := s.cfg.ResolveEnvFallback()
		if !ok {
			return pkgmail.ChannelConfig{}, nil, xerr.NewCode(xerr.MailUnavailable)
		}
		secretBytes := []byte(envCfg.Secret)
		return envCfg, secretBytes, nil
	}
	secretBytes, err := s.OpenCredential(ctx, resolved.OwnerTenantID, resolved.ChannelID, resolved.CredentialVersion)
	if err != nil {
		return pkgmail.ChannelConfig{}, nil, err
	}
	cfg := pkgmail.ChannelConfig{
		Provider:     resolved.Provider,
		Preset:       resolved.Preset,
		Host:         resolved.Host,
		Port:         resolved.Port,
		SecurityMode: resolved.SecurityMode,
		Username:     resolved.Username,
		Secret:       string(secretBytes),
		FromAddress:  resolved.FromAddress,
		FromName:     resolved.FromName,
		ReplyTo:      resolved.ReplyTo,
	}
	return cfg, secretBytes, nil
}

// InvalidateTenantCache 在通道或策略变更提交后立即失效对应租户缓存；
// 若变更发生在平台管理租户 000000，则原子递增全局平台版本号，使全部继承租户立即失效而无需扫描键空间。
func (s *Service) InvalidateTenantCache(ctx context.Context, tenantID string) {
	if s == nil || s.redis == nil {
		return
	}
	tid := strings.TrimSpace(tenantID)
	if tid == "" {
		return
	}
	invCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), mailCacheInvalidationWindow)
	defer cancel()

	curVer := s.readPlatformVersion(invCtx)
	if _, err := s.redis.DelCtx(invCtx, resolvedCacheKey(tid, curVer)); err != nil {
		logger.Component("system.mail").Error(ctx, "invalidate resolved channel cache failed",
			logger.Event("system.mail.resolved_cache.invalidate_failed"),
			logger.String("target_tenant_id", tid),
			logger.Err(err),
		)
	}
	if tid == tenant.DefaultTenantID {
		if nextVer, err := s.redis.IncrCtx(invCtx, mailPlatformVersionKey); err != nil {
			logger.Component("system.mail").Error(ctx, "bump platform mail cache version failed",
				logger.Event("system.mail.platform_version.bump_failed"),
				logger.Err(err),
			)
		} else {
			_, _ = s.redis.DelCtx(invCtx, resolvedCacheKey(tid, fmt.Sprintf("%d", nextVer)))
		}
	}
}

// BrandCacheKey 返回指定租户品牌外观缓存键名（供 BE-04 复用）。
func BrandCacheKey(tenantID string) string {
	return mailBrandCacheKeyPrefix + strings.TrimSpace(tenantID)
}

// TemplateCacheKey 返回指定租户、场景与语言模板缓存键名（供 BE-04 复用）。
func TemplateCacheKey(tenantID, sceneCode, locale string) string {
	return mailTemplateCacheKeyPrefix + strings.TrimSpace(tenantID) + ":" + strings.TrimSpace(sceneCode) + ":" + pkgmail.NormalizeLocale(locale)
}

// InvalidateBrandCache 立即失效指定租户的品牌外观缓存（供策略更新与 BE-04 品牌保存复用）。
func (s *Service) InvalidateBrandCache(ctx context.Context, tenantID string) {
	if s == nil || s.redis == nil || strings.TrimSpace(tenantID) == "" {
		return
	}
	invCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), mailCacheInvalidationWindow)
	defer cancel()
	if _, err := s.redis.DelCtx(invCtx, BrandCacheKey(tenantID)); err != nil {
		logger.Component("system.mail").Error(ctx, "invalidate brand cache failed",
			logger.Event("system.mail.brand_cache.invalidate_failed"),
			logger.String("target_tenant_id", tenantID),
			logger.Err(err),
		)
	}
}

// InvalidateTemplateCache 立即失效指定租户、场景与语言的模板缓存（供 BE-04 保存/恢复默认复用）。
func (s *Service) InvalidateTemplateCache(ctx context.Context, tenantID, sceneCode, locale string) {
	if s == nil || s.redis == nil || strings.TrimSpace(tenantID) == "" {
		return
	}
	invCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), mailCacheInvalidationWindow)
	defer cancel()
	if _, err := s.redis.DelCtx(invCtx, TemplateCacheKey(tenantID, sceneCode, locale)); err != nil {
		logger.Component("system.mail").Error(ctx, "invalidate template cache failed",
			logger.Event("system.mail.template_cache.invalidate_failed"),
			logger.String("target_tenant_id", tenantID),
			logger.String("scene_code", sceneCode),
			logger.String("locale", locale),
			logger.Err(err),
		)
	}
}

func (s *Service) readPlatformVersion(ctx context.Context) string {
	if s == nil || s.redis == nil {
		return "0"
	}
	v, err := s.redis.GetCtx(ctx, mailPlatformVersionKey)
	if err != nil || strings.TrimSpace(v) == "" {
		return "0"
	}
	return strings.TrimSpace(v)
}

func resolvedCacheKey(tenantID, platformVer string) string {
	return mailResolvedCacheKeyPrefix + tenantID + ":pv" + platformVer
}

// loadEffectiveBrandProfile 读取租户生效品牌外观（命中 Redis ≤30s 缓存，未配置时返回系统默认值）。
func (s *Service) loadEffectiveBrandProfile(ctx context.Context, tenantID string) pkgmail.BrandProfile {
	def := pkgmail.DefaultBrandProfile()
	if s == nil || s.db == nil {
		return def
	}
	rec, err := s.loadTenantBrandRecord(ctx, tenantID)
	if err != nil || !rec.Found {
		return def
	}
	return brandRecordToDomain(rec)
}

// loadEffectiveTemplate 读取租户自定义场景模板（命中 Redis ≤30s 缓存，未自定义时自动回退系统内置默认模板）。
func (s *Service) loadEffectiveTemplate(ctx context.Context, tenantID, sceneCode, locale string) (pkgmail.TemplateSpec, error) {
	normLocale := pkgmail.NormalizeLocale(locale)
	defTpl, err := pkgmail.DefaultTemplate(sceneCode, normLocale)
	if err != nil {
		return pkgmail.TemplateSpec{}, err
	}
	if s == nil || s.db == nil {
		return defTpl, nil
	}
	rec, err := s.loadTenantTemplateRecord(ctx, tenantID, sceneCode, normLocale)
	if err != nil {
		return pkgmail.TemplateSpec{}, err
	}
	if !rec.Found {
		return defTpl, nil
	}
	return cachedTemplateToSpec(rec), nil
}
