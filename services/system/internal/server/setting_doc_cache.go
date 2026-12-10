// Package server 提供租户结构化设置文档与公开站点配置的共享 Redis 短缓存、慢回填栅栏保护与有界失效重试能力。
package server

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	"github.com/go-blade/pkg/cache"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/services/system/internal/config"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

const (
	settingDocMetricNS  = "setting_doc"
	publicSiteMetricNS  = "public_site"
	publicSiteMetricKey = "public.site_config"
	publicSiteLocalL1   = 4 * time.Second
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

type settingDocKeyedCodec struct{}

func (settingDocKeyedCodec) EncodeKey(_ string, rec *settingsv1.SettingDocRecord) ([]byte, error) {
	return encodeCachedSettingDoc(rec)
}

func (settingDocKeyedCodec) DecodeKey(key string, data []byte) (*settingsv1.SettingDocRecord, error) {
	idx := strings.LastIndexByte(key, ':')
	if idx < 0 || idx+1 >= len(key) {
		return nil, fmt.Errorf("invalid setting doc cache key %q", key)
	}
	group := key[idx+1:]
	return decodeCachedSettingDoc(group, string(data))
}

type publicSiteKeyedCodec struct{}

func (publicSiteKeyedCodec) EncodeKey(_ string, cfg *settingsv1.PublicSiteConfig) ([]byte, error) {
	if cfg == nil {
		return nil, fmt.Errorf("nil public site config")
	}
	return (protojson.MarshalOptions{EmitDefaultValues: true}).Marshal(cfg)
}

func (publicSiteKeyedCodec) DecodeKey(key string, data []byte) (*settingsv1.PublicSiteConfig, error) {
	start := strings.IndexByte(key, '{')
	end := strings.IndexByte(key, '}')
	if start < 0 || end <= start+1 {
		return nil, fmt.Errorf("invalid public site cache key %q", key)
	}
	tenantID := key[start+1 : end]
	cfg := &settingsv1.PublicSiteConfig{}
	if err := (protojson.UnmarshalOptions{DiscardUnknown: false}).Unmarshal(data, cfg); err != nil {
		return nil, err
	}
	if cfg.GetTenantId() != tenantID {
		return nil, fmt.Errorf("public site tenant mismatch: got %q want %q", cfg.GetTenantId(), tenantID)
	}
	return cfg, nil
}

type settingDocCache struct {
	store      settingRedisStore
	ttl        time.Duration
	docCache   *cache.Cache[*settingsv1.SettingDocRecord]
	publicSite *cache.Cache[*settingsv1.PublicSiteConfig]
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
	var remote cache.RemoteStore
	publicL1 := publicSiteLocalL1
	publicDisableLocal := false
	if store != nil {
		remote = &settingsCountingRemoteStore{inner: store}
	} else {
		publicL1 = 0
		publicDisableLocal = true
	}

	return &settingDocCache{
		store: store,
		ttl:   ttl,
		docCache: cache.NewCache[*settingsv1.SettingDocRecord](cache.Options{
			Service:                 "system",
			Domain:                  "setting_doc",
			Namespace:               "system:setting_doc",
			DefaultTTL:              ttl,
			MaxTTL:                  config.MaxRuntimeSettingCacheTTL,
			NegativeTTL:             -1,
			DisableLocalMemory:      true,
			LocalL1TTL:              0,
			MaxValueBytes:           64 * 1024,
			InvalidationMaxAttempts: maxAttempts,
			InvalidationBaseBackoff: baseBackoff,
			Remote:                  remote,
			KeyedCodec:              settingDocKeyedCodec{},
			Clone:                   cloneSettingDocRecord,
		}),
		publicSite: cache.NewCache[*settingsv1.PublicSiteConfig](cache.Options{
			Service:                 "system",
			Domain:                  "public_site",
			Namespace:               "system:public_site",
			DefaultTTL:              ttl,
			MaxTTL:                  config.MaxRuntimeSettingCacheTTL,
			NegativeTTL:             -1,
			LocalL1TTL:              publicL1,
			DisableLocalMemory:      publicDisableLocal,
			MaxValueBytes:           32 * 1024,
			InvalidationMaxAttempts: maxAttempts,
			InvalidationBaseBackoff: baseBackoff,
			Remote:                  remote,
			KeyedCodec:              publicSiteKeyedCodec{},
			Clone:                   clonePublicSiteConfig,
		}),
	}
}

func settingDocCacheKeys(tenantID, group string) (dataKey, fenceKey string) {
	dataKey, err := cache.FormatKey("system", "setting_doc", tenantID, group)
	if err != nil {
		dataKey = "blade:system:setting_doc:{" + tenantID + "}:" + group
	}
	fenceKey = dataKey + ":rev"
	return dataKey, fenceKey
}

func publicSiteCacheKeys(tenantID string) (dataKey, fenceKey string) {
	dataKey, err := cache.FormatKey("system", "public_site", tenantID, "cfg")
	if err != nil {
		dataKey = "blade:system:public_site:{" + tenantID + "}:cfg"
	}
	fenceKey = dataKey + ":gen"
	return dataKey, fenceKey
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
	metricKey := settingDocAuditKey(group)
	if c == nil || c.store == nil || c.docCache == nil {
		metrics.RecordSettingsRead(settingDocMetricNS, metricKey, "cached", "redis_disabled")
		loaded, err := loader(ctx)
		if err != nil {
			metrics.RecordSettingsRead(settingDocMetricNS, metricKey, "cached", "db_error")
			return nil, err
		}
		metrics.RecordSettingsRead(settingDocMetricNS, metricKey, "cached", "miss")
		return cloneSettingDocRecord(loaded), nil
	}

	dataKey, _ := settingDocCacheKeys(tenantID, group)
	tracker := &settingsOpTracker{}
	opCtx := withSettingsOpTracker(ctx, tracker)

	rec, err := c.docCache.GetOrLoadWithRevision(opCtx, dataKey, c.ttl, func(loadCtx context.Context) (cache.RevisionedValue[*settingsv1.SettingDocRecord], error) {
		tracker.loaderRan.Store(true)
		start := time.Now()
		loaded, loadErr := loader(loadCtx)
		if loadErr != nil {
			tracker.loaderErr.Store(true)
			return cache.RevisionedValue[*settingsv1.SettingDocRecord]{}, loadErr
		}
		if c.ttl-time.Since(start) <= 0 {
			tracker.staleSkip.Store(true)
		}
		return cache.RevisionedValue[*settingsv1.SettingDocRecord]{
			Value:   loaded,
			Version: loaded.GetVersion(),
		}, nil
	})
	if err != nil {
		metrics.RecordSettingsRead(settingDocMetricNS, metricKey, "cached", "db_error")
		return nil, err
	}
	recordSettingsReadMetric(settingDocMetricNS, metricKey, tracker)
	return cloneSettingDocRecord(rec), nil
}

// InvalidateDoc 在数据库事务提交后原子推进文档组失效栅栏并精确删除缓存键。
func (c *settingDocCache) InvalidateDoc(ctx context.Context, tenantID, group string, committedVersion int64) {
	metricKey := settingDocAuditKey(group)
	if c == nil || c.store == nil || c.docCache == nil {
		metrics.RecordSettingsInvalidation(settingDocMetricNS, metricKey, "disabled")
		return
	}
	dataKey, _ := settingDocCacheKeys(tenantID, group)
	tracker := &settingsOpTracker{}
	opCtx := withSettingsOpTracker(ctx, tracker)

	if err := c.docCache.InvalidateRevision(opCtx, dataKey, committedVersion); err != nil {
		metrics.RecordSettingsInvalidation(settingDocMetricNS, metricKey, "failed")
		return
	}
	if tracker.invAttempts.Load() > 1 {
		metrics.RecordSettingsInvalidation(settingDocMetricNS, metricKey, "retry_ok")
		return
	}
	metrics.RecordSettingsInvalidation(settingDocMetricNS, metricKey, "ok")
}

// GetPublicSite 从 L1 + 共享 Redis 缓存读取脱敏后的公开站点配置；未命中时经 Singleflight + Generation 栅栏回填。
func (c *settingDocCache) GetPublicSite(
	ctx context.Context,
	tenantID string,
	loader func(context.Context) (*settingsv1.PublicSiteConfig, error),
) (*settingsv1.PublicSiteConfig, error) {
	if c == nil || c.store == nil || c.publicSite == nil {
		metrics.RecordSettingsRead(publicSiteMetricNS, publicSiteMetricKey, "cached", "redis_disabled")
		loaded, err := loader(ctx)
		if err != nil {
			metrics.RecordSettingsRead(publicSiteMetricNS, publicSiteMetricKey, "cached", "db_error")
			return nil, err
		}
		metrics.RecordSettingsRead(publicSiteMetricNS, publicSiteMetricKey, "cached", "miss")
		return clonePublicSiteConfig(loaded), nil
	}

	dataKey, _ := publicSiteCacheKeys(tenantID)
	tracker := &settingsOpTracker{}
	opCtx := withSettingsOpTracker(ctx, tracker)

	cfg, err := c.publicSite.GetOrLoadWithGeneration(opCtx, dataKey, c.ttl, func(loadCtx context.Context) (*settingsv1.PublicSiteConfig, error) {
		tracker.loaderRan.Store(true)
		start := time.Now()
		loaded, loadErr := loader(loadCtx)
		if loadErr != nil {
			tracker.loaderErr.Store(true)
			return nil, loadErr
		}
		if c.ttl-time.Since(start) <= 0 {
			tracker.staleSkip.Store(true)
		}
		return loaded, nil
	})
	if err != nil {
		metrics.RecordSettingsRead(publicSiteMetricNS, publicSiteMetricKey, "cached", "db_error")
		return nil, err
	}
	recordSettingsReadMetric(publicSiteMetricNS, publicSiteMetricKey, tracker)
	return clonePublicSiteConfig(cfg), nil
}

// InvalidatePublicSite 在 general/legal 文档或租户状态变更提交后立即失效 L1 与共享 Redis 公开站点缓存。
func (c *settingDocCache) InvalidatePublicSite(ctx context.Context, tenantID string) {
	if c == nil || c.store == nil || c.publicSite == nil {
		metrics.RecordSettingsInvalidation(publicSiteMetricNS, publicSiteMetricKey, "disabled")
		return
	}
	dataKey, _ := publicSiteCacheKeys(tenantID)
	tracker := &settingsOpTracker{}
	opCtx := withSettingsOpTracker(ctx, tracker)

	if err := c.publicSite.InvalidateKey(opCtx, dataKey); err != nil {
		metrics.RecordSettingsInvalidation(publicSiteMetricNS, publicSiteMetricKey, "failed")
		return
	}
	if tracker.invAttempts.Load() > 1 {
		metrics.RecordSettingsInvalidation(publicSiteMetricNS, publicSiteMetricKey, "retry_ok")
		return
	}
	metrics.RecordSettingsInvalidation(publicSiteMetricNS, publicSiteMetricKey, "ok")
}

func recordSettingsReadMetric(metricNS, metricKey string, tracker *settingsOpTracker) {
	switch {
	case !tracker.loaderRan.Load():
		metrics.RecordSettingsRead(metricNS, metricKey, "cached", "hit")
	case tracker.staleSkip.Load():
		metrics.RecordSettingsRead(metricNS, metricKey, "cached", "skip_stale_backfill")
	case tracker.corruptDel.Load():
		metrics.RecordSettingsRead(metricNS, metricKey, "cached", "corrupt_fallback")
	case tracker.getErr.Load():
		metrics.RecordSettingsRead(metricNS, metricKey, "cached", "redis_error")
	default:
		metrics.RecordSettingsRead(metricNS, metricKey, "cached", "miss")
	}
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
