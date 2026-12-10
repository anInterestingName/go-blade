// Package server 提供运行时受管配置的共享 Redis 缓存、慢回填保护与有界失效重试能力。
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	"github.com/go-blade/pkg/cache"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/services/system/internal/config"
	goredis "github.com/redis/go-redis/v9"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
)

const (
	defaultInvalidationMaxAttempts = 3
	defaultInvalidationBaseBackoff = 50 * time.Millisecond
)

type settingRedisStore interface {
	cache.RemoteStore
	ScriptRunCtx(ctx context.Context, script *zeroredis.Script, keys []string, args ...any) (any, error)
}

type settingsOpTracker struct {
	invAttempts atomic.Int32
	getErr      atomic.Bool
	corruptDel  atomic.Bool
	loaderRan   atomic.Bool
	loaderErr   atomic.Bool
	staleSkip   atomic.Bool
}

type settingsOpTrackerKey struct{}

func withSettingsOpTracker(ctx context.Context, tracker *settingsOpTracker) context.Context {
	return context.WithValue(ctx, settingsOpTrackerKey{}, tracker)
}

func settingsOpTrackerFromContext(ctx context.Context) *settingsOpTracker {
	if ctx == nil {
		return nil
	}
	tracker, _ := ctx.Value(settingsOpTrackerKey{}).(*settingsOpTracker)
	return tracker
}

// settingsCountingRemoteStore 包装 settingRedisStore 以精确统计失效重试次数及读路径腐蚀/异常状态，保持既有指标维度不变。
type settingsCountingRemoteStore struct {
	inner settingRedisStore
}

func (s *settingsCountingRemoteStore) GetCtx(ctx context.Context, key string) (string, error) {
	val, err := s.inner.GetCtx(ctx, key)
	if err != nil && !errors.Is(err, goredis.Nil) {
		if tracker := settingsOpTrackerFromContext(ctx); tracker != nil {
			tracker.getErr.Store(true)
		}
	}
	return val, err
}

func (s *settingsCountingRemoteStore) SetexCtx(ctx context.Context, key, value string, seconds int) error {
	return s.inner.SetexCtx(ctx, key, value, seconds)
}

func (s *settingsCountingRemoteStore) DelCtx(ctx context.Context, keys ...string) (int, error) {
	if tracker := settingsOpTrackerFromContext(ctx); tracker != nil && !tracker.loaderRan.Load() {
		tracker.corruptDel.Store(true)
	}
	return s.inner.DelCtx(ctx, keys...)
}

func (s *settingsCountingRemoteStore) ScriptRunCtx(ctx context.Context, script *zeroredis.Script, keys []string, args ...any) (any, error) {
	tracker := settingsOpTrackerFromContext(ctx)
	if tracker != nil && !tracker.loaderRan.Load() {
		tracker.invAttempts.Add(1)
	}
	res, err := s.inner.ScriptRunCtx(ctx, script, keys, args...)
	if err == nil && tracker != nil && tracker.loaderRan.Load() {
		if n, ok := res.(int64); ok && n == 0 {
			tracker.staleSkip.Store(true)
		}
	}
	return res, err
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

type settingKeyedCodec struct {
	reg *settings.Registry
}

func (c settingKeyedCodec) EncodeKey(_ string, res settings.BoolResult) ([]byte, error) {
	payload := cachedSettingPayload{
		Key:       res.Key,
		ValueType: int32(settings.TypeBool),
		Value:     res.Value,
		Source:    int32(res.Source),
		Version:   res.Version,
		UpdatedAt: res.UpdatedAt,
		UpdatedBy: res.UpdatedBy,
	}
	return json.Marshal(payload)
}

func (c settingKeyedCodec) DecodeKey(key string, data []byte) (settings.BoolResult, error) {
	expectedKey := extractSettingKeyFromCacheKey(key)
	if c.reg != nil && expectedKey != "" {
		if def, ok := c.reg.Lookup(expectedKey); ok {
			return decodeCachedSetting(def, string(data))
		}
	}
	var payload cachedSettingPayload
	if err := json.Unmarshal(data, &payload); err != nil {
		return settings.BoolResult{}, err
	}
	if expectedKey != "" && payload.Key != expectedKey {
		return settings.BoolResult{}, fmt.Errorf("cached key mismatch")
	}
	src := settingsv1.ValueSource(payload.Source)
	switch src {
	case settings.SourceDefault:
		if payload.Version != 0 {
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

func extractSettingKeyFromCacheKey(key string) string {
	idx := strings.Index(key, "}:")
	if idx < 0 {
		return ""
	}
	rest := key[idx+2:]
	_, settingKey, ok := strings.Cut(rest, ":")
	if !ok {
		return ""
	}
	return settingKey
}

type settingCache struct {
	store settingRedisStore
	ttl   time.Duration
	cache *cache.Cache[settings.BoolResult]
}

func newSettingCache(reg *settings.Registry, store settingRedisStore, ttl time.Duration, maxAttempts int, baseBackoff time.Duration) *settingCache {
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
	if store != nil {
		remote = &settingsCountingRemoteStore{inner: store}
	}
	return &settingCache{
		store: store,
		ttl:   ttl,
		cache: cache.NewCache[settings.BoolResult](cache.Options{
			Service:                 "system",
			Domain:                  "setting",
			Namespace:               "system:setting",
			DefaultTTL:              ttl,
			MaxTTL:                  config.MaxRuntimeSettingCacheTTL,
			NegativeTTL:             -1,
			DisableLocalMemory:      true,
			LocalL1TTL:              0,
			MaxValueBytes:           4 * 1024,
			InvalidationMaxAttempts: maxAttempts,
			InvalidationBaseBackoff: baseBackoff,
			Remote:                  remote,
			KeyedCodec:              settingKeyedCodec{reg: reg},
		}),
	}
}

func settingCacheKeys(tenantID string, def settings.Definition) (dataKey, fenceKey string) {
	dataKey, err := cache.FormatKey("system", "setting", tenantID, def.Namespace+":"+def.Key)
	if err != nil {
		dataKey = "blade:system:setting:{" + tenantID + "}:" + def.Namespace + ":" + def.Key
	}
	fenceKey = dataKey + ":rev"
	return dataKey, fenceKey
}

func (c *settingCache) Get(
	ctx context.Context,
	tenantID string,
	def settings.Definition,
	loader func(context.Context) (settings.BoolResult, error),
) (settings.BoolResult, error) {
	if c == nil || c.store == nil || c.cache == nil {
		metrics.RecordSettingsRead(def.Namespace, def.Key, "cached", "redis_disabled")
		loaded, err := loader(ctx)
		if err != nil {
			metrics.RecordSettingsRead(def.Namespace, def.Key, "cached", "db_error")
			return settings.BoolResult{}, err
		}
		metrics.RecordSettingsRead(def.Namespace, def.Key, "cached", "miss")
		return loaded, nil
	}

	dataKey, _ := settingCacheKeys(tenantID, def)
	tracker := &settingsOpTracker{}
	opCtx := withSettingsOpTracker(ctx, tracker)

	val, err := c.cache.GetOrLoadWithRevision(opCtx, dataKey, c.ttl, func(loadCtx context.Context) (cache.RevisionedValue[settings.BoolResult], error) {
		tracker.loaderRan.Store(true)
		start := time.Now()
		loaded, loadErr := loader(loadCtx)
		if loadErr != nil {
			tracker.loaderErr.Store(true)
			return cache.RevisionedValue[settings.BoolResult]{}, loadErr
		}
		if c.ttl-time.Since(start) <= 0 {
			tracker.staleSkip.Store(true)
		}
		return cache.RevisionedValue[settings.BoolResult]{
			Value:   loaded,
			Version: loaded.Version,
		}, nil
	})
	if err != nil {
		metrics.RecordSettingsRead(def.Namespace, def.Key, "cached", "db_error")
		return settings.BoolResult{}, err
	}
	switch {
	case !tracker.loaderRan.Load():
		metrics.RecordSettingsRead(def.Namespace, def.Key, "cached", "hit")
	case tracker.staleSkip.Load():
		metrics.RecordSettingsRead(def.Namespace, def.Key, "cached", "skip_stale_backfill")
	case tracker.corruptDel.Load():
		metrics.RecordSettingsRead(def.Namespace, def.Key, "cached", "corrupt_fallback")
	case tracker.getErr.Load():
		metrics.RecordSettingsRead(def.Namespace, def.Key, "cached", "redis_error")
	default:
		metrics.RecordSettingsRead(def.Namespace, def.Key, "cached", "miss")
	}
	return val, nil
}

// Invalidate 在数据库事务成功提交后精确清理对应租户和配置键的共享缓存，并按有界重试策略保障最终收敛。
func (c *settingCache) Invalidate(ctx context.Context, tenantID string, def settings.Definition, committedVersion int64) {
	if c == nil || c.store == nil || c.cache == nil {
		metrics.RecordSettingsInvalidation(def.Namespace, def.Key, "disabled")
		return
	}
	dataKey, _ := settingCacheKeys(tenantID, def)
	tracker := &settingsOpTracker{}
	opCtx := withSettingsOpTracker(ctx, tracker)

	if err := c.cache.InvalidateRevision(opCtx, dataKey, committedVersion); err != nil {
		metrics.RecordSettingsInvalidation(def.Namespace, def.Key, "failed")
		return
	}
	if tracker.invAttempts.Load() > 1 {
		metrics.RecordSettingsInvalidation(def.Namespace, def.Key, "retry_ok")
		return
	}
	metrics.RecordSettingsInvalidation(def.Namespace, def.Key, "ok")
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
