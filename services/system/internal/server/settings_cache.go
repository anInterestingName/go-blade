// Package server 提供运行时受管配置的共享 Redis 缓存、慢回填保护与有界失效重试能力。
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
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/services/system/internal/config"
)

const (
	settingCacheKeyPrefix          = "blade:system:setting:"
	defaultInvalidationMaxAttempts = 3
	defaultInvalidationBaseBackoff = 50 * time.Millisecond
)

// settingCacheBackfillLua 原子校对失效栅栏版本后写入共享 Redis，防止慢回填覆盖更新后提交的更高版本。
// KEYS[1]: 数据缓存键
// KEYS[2]: 失效栅栏版本键 (:inv)
// ARGV[1]: JSON 序列化载荷
// ARGV[2]: 本次加载记录版本号
// ARGV[3]: 剩余过期毫秒数 (PX)
const settingCacheBackfillLua = `
local fence = tonumber(redis.call("GET", KEYS[2]) or "-1")
local ver = tonumber(ARGV[2])
if fence >= 0 and ver < fence then
	return 0
end
redis.call("SET", KEYS[1], ARGV[1], "PX", tonumber(ARGV[3]))
return 1
`

// settingCacheInvalidateLua 在数据库事务提交后原子推进栅栏版本号并精确删除对应租户和键的缓存项。
// KEYS[1]: 数据缓存键
// KEYS[2]: 失效栅栏版本键 (:inv)
// ARGV[1]: 本次提交后的最新版本号
// ARGV[2]: 栅栏保护保留毫秒数 (PX)
const settingCacheInvalidateLua = `
local cur = tonumber(redis.call("GET", KEYS[2]) or "-1")
local nxt = tonumber(ARGV[1])
if nxt > cur then
	redis.call("SET", KEYS[2], tostring(nxt), "PX", tonumber(ARGV[2]))
else
	redis.call("PEXPIRE", KEYS[2], tonumber(ARGV[2]))
end
redis.call("DEL", KEYS[1])
return 1
`

type settingRedisStore interface {
	GetCtx(ctx context.Context, key string) (string, error)
	DelCtx(ctx context.Context, keys ...string) (int, error)
	EvalCtx(ctx context.Context, script string, keys []string, args ...any) (any, error)
}

type cachedSettingPayload struct {
	Key       string `json:"key"`
	ValueType int32  `json:"valueType"`
	Value     bool   `json:"value"`
	Source    int32  `json:"source"`
	Version   int64  `json:"version"`
	UpdatedAt string `json:"updatedAt,omitempty"`
	UpdatedBy int64  `json:"updatedBy,omitempty"`
}

type settingCache struct {
	store                   settingRedisStore
	ttl                     time.Duration
	sf                      *cache.Singleflight[settings.BoolResult]
	invalidationMaxAttempts int
	invalidationBaseBackoff time.Duration
}

func newSettingCache(store settingRedisStore, ttl time.Duration, maxAttempts int, baseBackoff time.Duration) *settingCache {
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
	return &settingCache{
		store:                   store,
		ttl:                     ttl,
		sf:                      cache.NewSingleflight[settings.BoolResult](flightTimeout),
		invalidationMaxAttempts: maxAttempts,
		invalidationBaseBackoff: baseBackoff,
	}
}

func settingCacheKeys(tenantID string, def settings.Definition) (dataKey, fenceKey string) {
	dataKey = settingCacheKeyPrefix + tenantID + ":" + def.Namespace + ":" + def.Key
	fenceKey = dataKey + ":inv"
	return dataKey, fenceKey
}

func (c *settingCache) Get(
	ctx context.Context,
	tenantID string,
	def settings.Definition,
	loader func(context.Context) (settings.BoolResult, error),
) (settings.BoolResult, error) {
	dataKey, fenceKey := settingCacheKeys(tenantID, def)
	redisReady := c != nil && c.store != nil

	if redisReady {
		if val, hit, status := c.tryReadRedis(ctx, tenantID, def, dataKey); hit {
			metrics.RecordSettingsRead(def.Namespace, def.Key, "cached", status)
			return val, nil
		} else if status != "miss" {
			metrics.RecordSettingsRead(def.Namespace, def.Key, "cached", status)
		}
	} else {
		metrics.RecordSettingsRead(def.Namespace, def.Key, "cached", "redis_disabled")
	}

	sf := c.sf
	if sf == nil {
		sf = cache.NewSingleflight[settings.BoolResult](config.MaxRuntimeSettingCacheTTL)
	}
	return sf.Do(ctx, dataKey, func(loadCtx context.Context) (settings.BoolResult, error) {
		if redisReady {
			if val, hit, _ := c.tryReadRedis(loadCtx, tenantID, def, dataKey); hit {
				metrics.RecordSettingsRead(def.Namespace, def.Key, "cached", "hit")
				return val, nil
			}
		}

		loadStart := time.Now()
		loaded, err := loader(loadCtx)
		if err != nil {
			metrics.RecordSettingsRead(def.Namespace, def.Key, "cached", "db_error")
			return settings.BoolResult{}, err
		}

		if redisReady {
			remaining := c.ttl - time.Since(loadStart)
			if remaining <= 0 {
				metrics.RecordSettingsRead(def.Namespace, def.Key, "cached", "skip_stale_backfill")
				logger.Component("system.settings_cache").Info(loadCtx, "skip slow settings cache backfill",
					logger.Event("system.settings_cache.skip_slow_backfill"),
					logger.String("target_tenant_id", tenantID),
					logger.String("key", def.Key),
					logger.DurationMs(time.Since(loadStart)),
					logger.Int64("ttl_ms", c.ttl.Milliseconds()),
				)
				return loaded, nil
			}
			c.backfillRedis(loadCtx, tenantID, def, dataKey, fenceKey, loaded, remaining)
		}

		metrics.RecordSettingsRead(def.Namespace, def.Key, "cached", "miss")
		return loaded, nil
	})
}

func (c *settingCache) tryReadRedis(ctx context.Context, tenantID string, def settings.Definition, dataKey string) (settings.BoolResult, bool, string) {
	raw, err := c.store.GetCtx(ctx, dataKey)
	if err != nil {
		logger.Component("system.settings_cache").Warn(ctx, "settings cache redis get failed",
			logger.Event("system.settings_cache.get.failed"),
			logger.String("target_tenant_id", tenantID),
			logger.String("key", def.Key),
			logger.Err(err),
		)
		return settings.BoolResult{}, false, "redis_error"
	}
	if raw == "" {
		return settings.BoolResult{}, false, "miss"
	}
	res, err := decodeCachedSetting(def, raw)
	if err != nil {
		logger.Component("system.settings_cache").Warn(ctx, "corrupt settings cache entry detected",
			logger.Event("system.settings_cache.corrupt"),
			logger.String("target_tenant_id", tenantID),
			logger.String("key", def.Key),
			logger.Err(err),
		)
		_, _ = c.store.DelCtx(ctx, dataKey)
		return settings.BoolResult{}, false, "corrupt_fallback"
	}
	return res, true, "hit"
}

func (c *settingCache) backfillRedis(
	ctx context.Context,
	tenantID string,
	def settings.Definition,
	dataKey string,
	fenceKey string,
	res settings.BoolResult,
	remaining time.Duration,
) {
	payload := cachedSettingPayload{
		Key:       res.Key,
		ValueType: int32(def.Type),
		Value:     res.Value,
		Source:    int32(res.Source),
		Version:   res.Version,
		UpdatedAt: res.UpdatedAt,
		UpdatedBy: res.UpdatedBy,
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		logger.Component("system.settings_cache").Error(ctx, "marshal settings cache payload failed",
			logger.Event("system.settings_cache.marshal.failed"),
			logger.String("target_tenant_id", tenantID),
			logger.String("key", def.Key),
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
		strconv.FormatInt(res.Version, 10),
		strconv.FormatInt(ttlMs, 10),
	); err != nil {
		logger.Component("system.settings_cache").Warn(ctx, "settings cache backfill failed",
			logger.Event("system.settings_cache.backfill.failed"),
			logger.String("target_tenant_id", tenantID),
			logger.String("key", def.Key),
			logger.Err(err),
		)
	}
}

// Invalidate 在数据库事务成功提交后精确清理对应租户和配置键的共享缓存，并按有界重试策略保障最终收敛。
func (c *settingCache) Invalidate(ctx context.Context, tenantID string, def settings.Definition, committedVersion int64) {
	if c == nil || c.store == nil {
		metrics.RecordSettingsInvalidation(def.Namespace, def.Key, "disabled")
		return
	}
	dataKey, fenceKey := settingCacheKeys(tenantID, def)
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
			strconv.FormatInt(committedVersion, 10),
			strconv.FormatInt(ttlMs, 10),
		)
		if err == nil {
			if attempt == 1 {
				metrics.RecordSettingsInvalidation(def.Namespace, def.Key, "ok")
			} else {
				metrics.RecordSettingsInvalidation(def.Namespace, def.Key, "retry_ok")
				logger.Component("system.settings_cache").Info(ctx, "settings cache invalidation succeeded after retry",
					logger.Event("system.settings_cache.invalidate.retry_ok"),
					logger.String("target_tenant_id", tenantID),
					logger.String("namespace", def.Namespace),
					logger.String("key", def.Key),
					logger.Int64("setting_version", committedVersion),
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

	metrics.RecordSettingsInvalidation(def.Namespace, def.Key, "failed")
	logger.Component("system.settings_cache").Error(ctx, "settings cache invalidation exhausted retries",
		logger.Event("system.settings_cache.invalidate.exhausted"),
		logger.String("target_tenant_id", tenantID),
		logger.String("namespace", def.Namespace),
		logger.String("key", def.Key),
		logger.Int64("setting_version", committedVersion),
		logger.Int("attempts", c.invalidationMaxAttempts),
		logger.Err(lastErr),
	)
}

func decodeCachedSetting(def settings.Definition, raw string) (settings.BoolResult, error) {
	var payload cachedSettingPayload
	if err := json.Unmarshal([]byte(raw), &payload); err != nil {
		return settings.BoolResult{}, err
	}
	if payload.Key != def.Key || payload.ValueType != int32(def.Type) {
		return settings.BoolResult{}, fmt.Errorf("cached key/type mismatch")
	}
	src := settingsv1.ValueSource(payload.Source)
	switch src {
	case settings.SourceDefault:
		if payload.Version != 0 || payload.Value != def.DefaultBool {
			return settings.BoolResult{}, fmt.Errorf("corrupt default source cache entry")
		}
	case settings.SourceExplicit:
		if payload.Version < 1 {
			return settings.BoolResult{}, fmt.Errorf("corrupt explicit source version")
		}
	default:
		return settings.BoolResult{}, fmt.Errorf("unknown cached source %d", payload.Source)
	}
	return settings.BoolResult{
		Key:       payload.Key,
		Value:     payload.Value,
		Source:    src,
		Version:   payload.Version,
		UpdatedAt: payload.UpdatedAt,
		UpdatedBy: payload.UpdatedBy,
	}, nil
}
