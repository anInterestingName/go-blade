// Package server 提供租户结构化设置文档与公开站点配置的共享 Redis 短缓存、慢回填栅栏保护与有界失效重试能力。
package server

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	"github.com/go-blade/pkg/cache"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/services/system/internal/config"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

const (
	settingDocCacheKeyPrefix = "blade:system:settingdoc:"
	publicSiteCacheKeyPrefix = "blade:system:publicsite:"
	settingDocMetricNS       = "setting_doc"
	publicSiteMetricNS       = "public_site"
	publicSiteMetricKey      = "public.site_config"
)

type cachedSettingDocEntry struct {
	Group              string          `json:"group"`
	Source             string          `json:"source"`
	Version            int64           `json:"version"`
	UpdatedAt          string          `json:"updatedAt,omitempty"`
	UpdatedBy          int64           `json:"updatedBy,omitempty"`
	CacheMaxAgeSeconds int32           `json:"cacheMaxAgeSeconds"`
	Payload            json.RawMessage `json:"payload"`
}

type settingDocCache struct {
	store                   settingRedisStore
	ttl                     time.Duration
	docSF                   *cache.Singleflight[*settingsv1.SettingDocRecord]
	publicSF                *cache.Singleflight[*settingsv1.PublicSiteConfig]
	invalidationMaxAttempts int
	invalidationBaseBackoff time.Duration
	nowFn                   func() time.Time
}

func newSettingDocCache(store settingRedisStore, ttl time.Duration, maxAttempts int, baseBackoff time.Duration) *settingDocCache {
	if ttl <= 0 || ttl > config.MaxRuntimeSettingCacheTTL {
		ttl = config.MaxRuntimeSettingCacheTTL
	}
	if maxAttempts <= 0 {
		maxAttempts = defaultInvalidationMaxAttempts
	}
	if baseBackoff <= 0 {
		baseBackoff = defaultInvalidationBaseBackoff
	}
	flightTimeout := 10 * time.Second
	if ttl > flightTimeout {
		flightTimeout = ttl
	}
	return &settingDocCache{
		store:                   store,
		ttl:                     ttl,
		docSF:                   cache.NewSingleflight[*settingsv1.SettingDocRecord](flightTimeout),
		publicSF:                cache.NewSingleflight[*settingsv1.PublicSiteConfig](flightTimeout),
		invalidationMaxAttempts: maxAttempts,
		invalidationBaseBackoff: baseBackoff,
		nowFn:                   func() time.Time { return time.Now().UTC() },
	}
}

func settingDocCacheKeys(tenantID, group string) (dataKey, fenceKey string) {
	dataKey = settingDocCacheKeyPrefix + tenantID + ":" + group
	fenceKey = dataKey + ":inv"
	return dataKey, fenceKey
}

func publicSiteCacheKeys(tenantID string) (dataKey, fenceKey string) {
	dataKey = publicSiteCacheKeyPrefix + tenantID
	fenceKey = dataKey + ":inv"
	return dataKey, fenceKey
}

func (c *settingDocCache) now() time.Time {
	if c != nil && c.nowFn != nil {
		return c.nowFn()
	}
	return time.Now().UTC()
}

func (c *settingDocCache) maxAgeSeconds() int32 {
	ttl := config.MaxRuntimeSettingCacheTTL
	if c != nil && c.ttl > 0 && c.ttl <= config.MaxRuntimeSettingCacheTTL {
		ttl = c.ttl
	}
	sec := int32(ttl / time.Second)
	if sec <= 0 {
		return 1
	}
	return sec
}

// GetDoc 从共享 Redis 缓存读取租户结构化设置文档；未命中时经 Singleflight 回源加载并带版本栅栏回填。
func (c *settingDocCache) GetDoc(
	ctx context.Context,
	tenantID string,
	group string,
	loader func(context.Context) (*settingsv1.SettingDocRecord, error),
) (*settingsv1.SettingDocRecord, error) {
	dataKey, fenceKey := settingDocCacheKeys(tenantID, group)
	metricKey := settingDocAuditKey(group)
	redisReady := c != nil && c.store != nil

	if redisReady {
		if rec, hit, statusLabel := c.tryReadDocRedis(ctx, tenantID, group, dataKey); hit {
			metrics.RecordSettingsRead(settingDocMetricNS, metricKey, "cached", statusLabel)
			return rec, nil
		} else if statusLabel != "miss" {
			metrics.RecordSettingsRead(settingDocMetricNS, metricKey, "cached", statusLabel)
		}
	} else {
		metrics.RecordSettingsRead(settingDocMetricNS, metricKey, "cached", "redis_disabled")
	}

	sf := c.docSF
	if sf == nil {
		sf = cache.NewSingleflight[*settingsv1.SettingDocRecord](config.MaxRuntimeSettingCacheTTL)
	}
	rec, err := sf.Do(ctx, dataKey, func(loadCtx context.Context) (*settingsv1.SettingDocRecord, error) {
		if redisReady {
			if cachedRec, hit, _ := c.tryReadDocRedis(loadCtx, tenantID, group, dataKey); hit {
				metrics.RecordSettingsRead(settingDocMetricNS, metricKey, "cached", "hit")
				return cachedRec, nil
			}
		}

		loadStart := c.now()
		loaded, err := loader(loadCtx)
		if err != nil {
			metrics.RecordSettingsRead(settingDocMetricNS, metricKey, "cached", "db_error")
			return nil, err
		}

		if redisReady {
			remaining := c.ttl - c.now().Sub(loadStart)
			if remaining <= 0 {
				metrics.RecordSettingsRead(settingDocMetricNS, metricKey, "cached", "skip_stale_backfill")
				logger.Component("system.setting_doc_cache").Info(loadCtx, "skip slow setting doc cache backfill",
					logger.Event("system.setting_doc_cache.skip_slow_backfill"),
					logger.String("target_tenant_id", tenantID),
					logger.String("group", group),
					logger.DurationMs(c.now().Sub(loadStart)),
					logger.Int64("ttl_ms", c.ttl.Milliseconds()),
				)
				return cloneSettingDocRecord(loaded), nil
			}
			c.backfillDocRedis(loadCtx, tenantID, group, dataKey, fenceKey, loaded, remaining)
		}

		metrics.RecordSettingsRead(settingDocMetricNS, metricKey, "cached", "miss")
		return cloneSettingDocRecord(loaded), nil
	})
	if err != nil {
		return nil, err
	}
	return cloneSettingDocRecord(rec), nil
}

func (c *settingDocCache) tryReadDocRedis(ctx context.Context, tenantID, group, dataKey string) (*settingsv1.SettingDocRecord, bool, string) {
	raw, err := c.store.GetCtx(ctx, dataKey)
	if err != nil {
		logger.Component("system.setting_doc_cache").Warn(ctx, "setting doc cache redis get failed",
			logger.Event("system.setting_doc_cache.get.failed"),
			logger.String("target_tenant_id", tenantID),
			logger.String("group", group),
			logger.Err(err),
		)
		return nil, false, "redis_error"
	}
	if raw == "" {
		return nil, false, "miss"
	}
	rec, err := decodeCachedSettingDoc(group, raw)
	if err != nil {
		logger.Component("system.setting_doc_cache").Warn(ctx, "corrupt setting doc cache entry detected",
			logger.Event("system.setting_doc_cache.corrupt"),
			logger.String("target_tenant_id", tenantID),
			logger.String("group", group),
			logger.Err(err),
		)
		_, _ = c.store.DelCtx(ctx, dataKey)
		return nil, false, "corrupt_fallback"
	}
	return rec, true, "hit"
}

func (c *settingDocCache) backfillDocRedis(
	ctx context.Context,
	tenantID string,
	group string,
	dataKey string,
	fenceKey string,
	rec *settingsv1.SettingDocRecord,
	remaining time.Duration,
) {
	encoded, err := encodeCachedSettingDoc(rec)
	if err != nil {
		logger.Component("system.setting_doc_cache").Error(ctx, "marshal setting doc cache payload failed",
			logger.Event("system.setting_doc_cache.marshal.failed"),
			logger.String("target_tenant_id", tenantID),
			logger.String("group", group),
			logger.Err(err),
		)
		return
	}
	ttlMs := remaining.Milliseconds()
	if ttlMs <= 0 {
		ttlMs = 1
	}
	if _, err := c.store.EvalCtx(
		ctx,
		settingCacheBackfillLua,
		[]string{dataKey, fenceKey},
		string(encoded),
		strconv.FormatInt(rec.GetVersion(), 10),
		strconv.FormatInt(ttlMs, 10),
	); err != nil {
		logger.Component("system.setting_doc_cache").Warn(ctx, "setting doc cache backfill failed",
			logger.Event("system.setting_doc_cache.backfill.failed"),
			logger.String("target_tenant_id", tenantID),
			logger.String("group", group),
			logger.Err(err),
		)
	}
}

// InvalidateDoc 在数据库事务提交后原子推进文档组失效栅栏并精确删除缓存键。
func (c *settingDocCache) InvalidateDoc(ctx context.Context, tenantID, group string, committedVersion int64) {
	metricKey := settingDocAuditKey(group)
	if c == nil || c.store == nil {
		metrics.RecordSettingsInvalidation(settingDocMetricNS, metricKey, "disabled")
		return
	}
	dataKey, fenceKey := settingDocCacheKeys(tenantID, group)
	c.invalidateWithFence(ctx, tenantID, settingDocMetricNS, metricKey, dataKey, fenceKey, committedVersion)
}

// GetPublicSite 从共享 Redis 缓存读取脱敏后的公开站点配置；未命中时经 Singleflight 回源加载并以起始时间戳栅栏回填。
func (c *settingDocCache) GetPublicSite(
	ctx context.Context,
	tenantID string,
	loader func(context.Context) (*settingsv1.PublicSiteConfig, error),
) (*settingsv1.PublicSiteConfig, error) {
	dataKey, fenceKey := publicSiteCacheKeys(tenantID)
	redisReady := c != nil && c.store != nil

	if redisReady {
		if cfg, hit, statusLabel := c.tryReadPublicSiteRedis(ctx, tenantID, dataKey); hit {
			metrics.RecordSettingsRead(publicSiteMetricNS, publicSiteMetricKey, "cached", statusLabel)
			return cfg, nil
		} else if statusLabel != "miss" {
			metrics.RecordSettingsRead(publicSiteMetricNS, publicSiteMetricKey, "cached", statusLabel)
		}
	} else {
		metrics.RecordSettingsRead(publicSiteMetricNS, publicSiteMetricKey, "cached", "redis_disabled")
	}

	sf := c.publicSF
	if sf == nil {
		sf = cache.NewSingleflight[*settingsv1.PublicSiteConfig](config.MaxRuntimeSettingCacheTTL)
	}
	cfg, err := sf.Do(ctx, dataKey, func(loadCtx context.Context) (*settingsv1.PublicSiteConfig, error) {
		if redisReady {
			if cachedCfg, hit, _ := c.tryReadPublicSiteRedis(loadCtx, tenantID, dataKey); hit {
				metrics.RecordSettingsRead(publicSiteMetricNS, publicSiteMetricKey, "cached", "hit")
				return cachedCfg, nil
			}
		}

		loadStart := c.now()
		loaded, err := loader(loadCtx)
		if err != nil {
			metrics.RecordSettingsRead(publicSiteMetricNS, publicSiteMetricKey, "cached", "db_error")
			return nil, err
		}

		if redisReady {
			remaining := c.ttl - c.now().Sub(loadStart)
			if remaining <= 0 {
				metrics.RecordSettingsRead(publicSiteMetricNS, publicSiteMetricKey, "cached", "skip_stale_backfill")
				return clonePublicSiteConfig(loaded), nil
			}
			c.backfillPublicSiteRedis(loadCtx, tenantID, dataKey, fenceKey, loaded, loadStart.UnixMicro(), remaining)
		}

		metrics.RecordSettingsRead(publicSiteMetricNS, publicSiteMetricKey, "cached", "miss")
		return clonePublicSiteConfig(loaded), nil
	})
	if err != nil {
		return nil, err
	}
	return clonePublicSiteConfig(cfg), nil
}

func (c *settingDocCache) tryReadPublicSiteRedis(ctx context.Context, tenantID, dataKey string) (*settingsv1.PublicSiteConfig, bool, string) {
	raw, err := c.store.GetCtx(ctx, dataKey)
	if err != nil {
		logger.Component("system.setting_doc_cache").Warn(ctx, "public site config cache redis get failed",
			logger.Event("system.setting_doc_cache.public_get.failed"),
			logger.String("target_tenant_id", tenantID),
			logger.Err(err),
		)
		return nil, false, "redis_error"
	}
	if raw == "" {
		return nil, false, "miss"
	}
	cfg := &settingsv1.PublicSiteConfig{}
	if err := (protojson.UnmarshalOptions{DiscardUnknown: false}).Unmarshal([]byte(raw), cfg); err != nil || cfg.GetTenantId() != tenantID {
		logger.Component("system.setting_doc_cache").Warn(ctx, "corrupt public site config cache entry detected",
			logger.Event("system.setting_doc_cache.public_corrupt"),
			logger.String("target_tenant_id", tenantID),
			logger.Err(err),
		)
		_, _ = c.store.DelCtx(ctx, dataKey)
		return nil, false, "corrupt_fallback"
	}
	return cfg, true, "hit"
}

func (c *settingDocCache) backfillPublicSiteRedis(
	ctx context.Context,
	tenantID string,
	dataKey string,
	fenceKey string,
	cfg *settingsv1.PublicSiteConfig,
	loadStartMicros int64,
	remaining time.Duration,
) {
	encoded, err := (protojson.MarshalOptions{EmitDefaultValues: true}).Marshal(cfg)
	if err != nil {
		logger.Component("system.setting_doc_cache").Error(ctx, "marshal public site config cache payload failed",
			logger.Event("system.setting_doc_cache.public_marshal.failed"),
			logger.String("target_tenant_id", tenantID),
			logger.Err(err),
		)
		return
	}
	ttlMs := remaining.Milliseconds()
	if ttlMs <= 0 {
		ttlMs = 1
	}
	if _, err := c.store.EvalCtx(
		ctx,
		settingCacheBackfillLua,
		[]string{dataKey, fenceKey},
		string(encoded),
		strconv.FormatInt(loadStartMicros, 10),
		strconv.FormatInt(ttlMs, 10),
	); err != nil {
		logger.Component("system.setting_doc_cache").Warn(ctx, "public site config cache backfill failed",
			logger.Event("system.setting_doc_cache.public_backfill.failed"),
			logger.String("target_tenant_id", tenantID),
			logger.Err(err),
		)
	}
}

// InvalidatePublicSite 在 general 或 legal 文档写入提交后立即删除租户公开站点缓存并推进时间戳栅栏。
func (c *settingDocCache) InvalidatePublicSite(ctx context.Context, tenantID string) {
	if c == nil || c.store == nil {
		metrics.RecordSettingsInvalidation(publicSiteMetricNS, publicSiteMetricKey, "disabled")
		return
	}
	dataKey, fenceKey := publicSiteCacheKeys(tenantID)
	fenceMicros := c.now().UnixMicro()
	c.invalidateWithFence(ctx, tenantID, publicSiteMetricNS, publicSiteMetricKey, dataKey, fenceKey, fenceMicros)
}

func (c *settingDocCache) invalidateWithFence(
	ctx context.Context,
	tenantID string,
	metricNS string,
	metricKey string,
	dataKey string,
	fenceKey string,
	fenceVersion int64,
) {
	ttlMs := c.ttl.Milliseconds()
	if ttlMs <= 0 {
		ttlMs = config.MaxRuntimeSettingCacheTTL.Milliseconds()
	}

	invCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()

	var lastErr error
	for attempt := 1; attempt <= c.invalidationMaxAttempts; attempt++ {
		_, err := c.store.EvalCtx(
			invCtx,
			settingCacheInvalidateLua,
			[]string{dataKey, fenceKey},
			strconv.FormatInt(fenceVersion, 10),
			strconv.FormatInt(ttlMs, 10),
		)
		if err == nil {
			if attempt == 1 {
				metrics.RecordSettingsInvalidation(metricNS, metricKey, "ok")
			} else {
				metrics.RecordSettingsInvalidation(metricNS, metricKey, "retry_ok")
				logger.Component("system.setting_doc_cache").Info(ctx, "setting doc cache invalidation succeeded after retry",
					logger.Event("system.setting_doc_cache.invalidate.retry_ok"),
					logger.String("target_tenant_id", tenantID),
					logger.String("namespace", metricNS),
					logger.String("key", metricKey),
					logger.Int("attempts", attempt),
				)
			}
			return
		}
		lastErr = err
		if attempt < c.invalidationMaxAttempts {
			wait := c.invalidationBaseBackoff << (attempt - 1)
			timer := time.NewTimer(wait)
			select {
			case <-invCtx.Done():
				timer.Stop()
				lastErr = fmt.Errorf("%w (%v)", err, invCtx.Err())
				attempt = c.invalidationMaxAttempts
			case <-timer.C:
			}
		}
	}

	metrics.RecordSettingsInvalidation(metricNS, metricKey, "failed")
	logger.Component("system.setting_doc_cache").Error(ctx, "setting doc cache invalidation exhausted retries",
		logger.Event("system.setting_doc_cache.invalidate.exhausted"),
		logger.String("target_tenant_id", tenantID),
		logger.String("namespace", metricNS),
		logger.String("key", metricKey),
		logger.Int("attempts", c.invalidationMaxAttempts),
		logger.Err(lastErr),
	)
}

func encodeCachedSettingDoc(rec *settingsv1.SettingDocRecord) ([]byte, error) {
	if rec == nil {
		return nil, fmt.Errorf("nil setting doc record")
	}
	payloadJSON, err := marshalProtoSettingDocPayload(rec)
	if err != nil {
		return nil, err
	}
	return json.Marshal(cachedSettingDocEntry{
		Group:              rec.GetGroup(),
		Source:             rec.GetSource(),
		Version:            rec.GetVersion(),
		UpdatedAt:          rec.GetUpdatedAt(),
		UpdatedBy:          rec.GetUpdatedBy(),
		CacheMaxAgeSeconds: rec.GetCacheMaxAgeSeconds(),
		Payload:            json.RawMessage(payloadJSON),
	})
}

func decodeCachedSettingDoc(group, raw string) (*settingsv1.SettingDocRecord, error) {
	var entry cachedSettingDocEntry
	if err := json.Unmarshal([]byte(raw), &entry); err != nil {
		return nil, err
	}
	if entry.Group != group {
		return nil, fmt.Errorf("cached doc group mismatch: got %q want %q", entry.Group, group)
	}
	switch entry.Source {
	case settingDocSourceDefault:
		if entry.Version != 0 {
			return nil, fmt.Errorf("corrupt default doc version %d", entry.Version)
		}
	case settingDocSourceTenant:
		if entry.Version < 1 {
			return nil, fmt.Errorf("corrupt tenant doc version %d", entry.Version)
		}
	default:
		return nil, fmt.Errorf("unknown cached doc source %q", entry.Source)
	}
	rec, err := buildProtoSettingDocRecord(group, entry.Source, entry.Version, entry.UpdatedAt, entry.UpdatedBy, entry.CacheMaxAgeSeconds, string(entry.Payload))
	if err != nil {
		return nil, err
	}
	return rec, nil
}

func cloneSettingDocRecord(rec *settingsv1.SettingDocRecord) *settingsv1.SettingDocRecord {
	if rec == nil {
		return nil
	}
	cloned, _ := proto.Clone(rec).(*settingsv1.SettingDocRecord)
	return cloned
}

func clonePublicSiteConfig(cfg *settingsv1.PublicSiteConfig) *settingsv1.PublicSiteConfig {
	if cfg == nil {
		return nil
	}
	cloned, _ := proto.Clone(cfg).(*settingsv1.PublicSiteConfig)
	return cloned
}
