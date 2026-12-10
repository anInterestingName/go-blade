// Package cache 提供基于 Lua 写栅栏（Generation / Monotonic Revision）、O(1) Scope/Global Epoch
// 失效及有界退避重试的并发防撕裂与防慢回填倒灌原语。
package cache

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/metrics"
	goredis "github.com/redis/go-redis/v9"
)

const defaultMaxLocalMetaEntries = 10000

func (c *Cache[T]) localMetaCap() int {
	if c != nil && c.MaxLocalEntries > defaultMaxLocalMetaEntries {
		return c.MaxLocalEntries
	}
	return defaultMaxLocalMetaEntries
}

func (c *Cache[T]) ensureBoundedLocalScopeEpochsLocked(scope string) {
	if c.localScopeEpochs == nil {
		c.localScopeEpochs = make(map[string]int64)
		return
	}
	if _, exists := c.localScopeEpochs[scope]; exists {
		return
	}
	if len(c.localScopeEpochs) >= c.localMetaCap() {
		clear(c.localScopeEpochs)
	}
}

func (c *Cache[T]) ensureBoundedLocalRevFenceLocked(fk string) {
	if c.localRevFence == nil {
		c.localRevFence = make(map[string]int64)
		return
	}
	if _, exists := c.localRevFence[fk]; exists {
		return
	}
	if len(c.localRevFence) >= c.localMetaCap() {
		clear(c.localRevFence)
	}
}

// RevisionedValue 表示携带单调递增修订版本号的缓存回源结果，用于与数据库版本栅栏比对。
type RevisionedValue[T any] struct {
	Value   T
	Version int64
}

func (c *Cache[T]) computeFenceTTL(ttl time.Duration) time.Duration {
	base := c.resolveTTL(ttl)
	if c.MaxTTL > base {
		base = c.MaxTTL
	}
	fence := 3 * base
	if fence < minFenceTTL {
		fence = minFenceTTL
	}
	return fence
}

type backfillWriter func(ctx context.Context, rds RemoteStore, payload string, remaining time.Duration, isNeg bool) (written bool, err error)

// executeLoadNoBackfill 在 Redis epoch/generation 获取失败降级直通数据源时，保留回源耗时与结果指标但不回填任何缓存。
func (c *Cache[T]) executeLoadNoBackfill(runCtx context.Context, loader func(context.Context) (T, error)) (T, error) {
	var zero T
	loadStart := time.Now()
	panicked := true
	defer func() {
		if panicked {
			metrics.ObserveCacheOperation(c.namespace, metrics.CacheOperationLoad, time.Since(loadStart))
			metrics.RecordCacheLoad(c.namespace, metrics.CacheLoadPanic)
		}
	}()

	loadedVal, err := loader(runCtx)
	panicked = false
	metrics.ObserveCacheOperation(c.namespace, metrics.CacheOperationLoad, time.Since(loadStart))

	if err != nil {
		if errors.Is(err, ErrNotFound) {
			metrics.RecordCacheLoad(c.namespace, metrics.CacheLoadNotFound)
			return zero, err
		}
		metrics.RecordCacheLoad(c.namespace, metrics.CacheLoadError)
		return zero, err
	}
	metrics.RecordCacheLoad(c.namespace, metrics.CacheLoadOK)
	return loadedVal, nil
}

func (c *Cache[T]) executeLoadAndBackfill(
	runCtx context.Context,
	dataKey string,
	scope string,
	ttl time.Duration,
	loader func(context.Context) (T, error),
	customWriter backfillWriter,
) (T, error) {
	var zero T
	loadStart := time.Now()
	panicked := true
	defer func() {
		if panicked {
			metrics.ObserveCacheOperation(c.namespace, metrics.CacheOperationLoad, time.Since(loadStart))
			metrics.RecordCacheLoad(c.namespace, metrics.CacheLoadPanic)
		}
	}()

	loadedVal, err := loader(runCtx)
	panicked = false
	metrics.ObserveCacheOperation(c.namespace, metrics.CacheOperationLoad, time.Since(loadStart))

	if err != nil {
		if errors.Is(err, ErrNotFound) {
			metrics.RecordCacheLoad(c.namespace, metrics.CacheLoadNotFound)
			c.backfillNegative(runCtx, dataKey, scope, loadStart, customWriter)
			return zero, err
		}
		metrics.RecordCacheLoad(c.namespace, metrics.CacheLoadError)
		return zero, err
	}

	encoded, encErr := c.encodeValue(dataKey, loadedVal)
	if encErr != nil {
		if errors.Is(encErr, ErrValueTooLarge) {
			metrics.RecordCacheLoad(c.namespace, metrics.CacheLoadOversizeSkip)
			cacheLogger.Warn(runCtx, "cache value exceeds max bytes, skipping backfill",
				logger.Event("cache.backfill.oversize_skip"),
				logger.String("namespace", c.namespace),
				logger.String("key", dataKey),
				logger.Int("max_value_bytes", c.MaxValueBytes),
			)
			return loadedVal, nil
		}
		metrics.RecordCacheLoad(c.namespace, metrics.CacheLoadError)
		cacheLogger.Warn(runCtx, "cache encode failed, skipping backfill",
			logger.Event("cache.backfill.encode_error"),
			logger.String("namespace", c.namespace),
			logger.String("key", dataKey),
			logger.Err(encErr),
		)
		return loadedVal, nil
	}

	ttlToUse := c.applyJitter(c.resolveTTL(ttl))
	remaining := ttlToUse - time.Since(loadStart)
	if remaining <= 0 {
		metrics.RecordCacheLoad(c.namespace, metrics.CacheLoadStaleSkip)
		return loadedVal, nil
	}

	rds := c.remoteStore()
	if rds != nil {
		l2Remaining := c.capRemoteTTLForL1(ttlToUse) - time.Since(loadStart)
		if l2Remaining <= 0 {
			metrics.RecordCacheLoad(c.namespace, metrics.CacheLoadStaleSkip)
			return loadedVal, nil
		}
		writeStart := time.Now()
		writeCtx, cancel := c.withWriteTimeout(runCtx)
		var written bool
		var wErr error
		if customWriter != nil {
			written, wErr = customWriter(writeCtx, rds, string(encoded), l2Remaining, false)
		} else {
			wErr = execSetPX(writeCtx, rds, dataKey, string(encoded), l2Remaining)
			written = wErr == nil
		}
		cancel()
		metrics.ObserveCacheOperation(c.namespace, metrics.CacheOperationSet, time.Since(writeStart))

		if wErr != nil {
			metrics.RecordCacheLoad(c.namespace, metrics.CacheLoadError)
			cacheLogger.Warn(runCtx, "cache backfill failed",
				logger.Event("cache.backfill.error"),
				logger.String("namespace", c.namespace),
				logger.String("key", dataKey),
				logger.Err(wErr),
			)
			return loadedVal, nil
		}
		if !written {
			metrics.RecordCacheLoad(c.namespace, metrics.CacheLoadStaleSkip)
			return loadedVal, nil
		}
		metrics.RecordCacheLoad(c.namespace, metrics.CacheLoadOK)
		if c.LocalL1TTL > 0 {
			l1TTL := c.LocalL1TTL
			if l2Remaining < l1TTL {
				l1TTL = l2Remaining
			}
			c.writeLocal(dataKey, scope, loadedVal, false, l1TTL)
		}
		return loadedVal, nil
	}

	if customWriter != nil {
		written, _ := customWriter(runCtx, nil, string(encoded), remaining, false)
		if !written {
			metrics.RecordCacheLoad(c.namespace, metrics.CacheLoadStaleSkip)
			return loadedVal, nil
		}
	}
	metrics.RecordCacheLoad(c.namespace, metrics.CacheLoadOK)
	if !c.DisableLocalMemory {
		c.writeLocal(dataKey, scope, loadedVal, false, remaining)
	}
	return loadedVal, nil
}

func (c *Cache[T]) backfillNegative(
	runCtx context.Context,
	dataKey string,
	scope string,
	loadStart time.Time,
	customWriter backfillWriter,
) {
	if c.NegativeTTL <= 0 {
		return
	}
	negTTL := c.applyJitter(c.NegativeTTL)
	remaining := negTTL - time.Since(loadStart)
	if remaining <= 0 {
		metrics.RecordCacheLoad(c.namespace, metrics.CacheLoadStaleSkip)
		return
	}

	rds := c.remoteStore()
	if rds != nil {
		l2Remaining := c.capRemoteTTLForL1(negTTL) - time.Since(loadStart)
		if l2Remaining <= 0 {
			metrics.RecordCacheLoad(c.namespace, metrics.CacheLoadStaleSkip)
			return
		}
		writeCtx, cancel := c.withWriteTimeout(runCtx)
		var written bool
		var wErr error
		if customWriter != nil {
			written, wErr = customWriter(writeCtx, rds, negativeSentinel, l2Remaining, true)
		} else {
			wErr = execSetPX(writeCtx, rds, dataKey, negativeSentinel, l2Remaining)
			written = wErr == nil
		}
		cancel()
		if wErr != nil || !written {
			if wErr == nil && !written {
				metrics.RecordCacheLoad(c.namespace, metrics.CacheLoadStaleSkip)
			}
			return
		}
		if c.LocalL1TTL > 0 {
			l1TTL := c.LocalL1TTL
			if l2Remaining < l1TTL {
				l1TTL = l2Remaining
			}
			var zero T
			c.writeLocal(dataKey, scope, zero, true, l1TTL)
		}
		return
	}

	if customWriter != nil {
		written, _ := customWriter(runCtx, nil, negativeSentinel, remaining, true)
		if !written {
			metrics.RecordCacheLoad(c.namespace, metrics.CacheLoadStaleSkip)
			return
		}
	}
	if !c.DisableLocalMemory {
		var zero T
		c.writeLocal(dataKey, scope, zero, true, remaining)
	}
}

// GetOrLoadWithGeneration 基于 Generation 写栅栏执行并发防击穿加载：
// 热命中走 1 次普通 GetCtx（0 Lua）；未命中进入 Singleflight 后在 1 RTT 内执行 Double-Check 并获取 :gen 令牌，
// 回源后仅当 :gen 令牌仍存在且匹配时（Fail-Closed）原子回填正值或负缓存，防止并发删除/更新导致的慢回填脏写。
func (c *Cache[T]) GetOrLoadWithGeneration(ctx context.Context, key string, ttl time.Duration, loader func(ctx context.Context) (T, error)) (T, error) {
	var zero T
	if ctx == nil {
		ctx = context.Background()
	}
	fk := c.fullKey(key)
	if val, ok, err := c.getByFullKey(ctx, fk, ""); err == nil && ok {
		return val, nil
	} else if errors.Is(err, ErrNotFound) {
		return zero, ErrNotFound
	}
	if loader == nil {
		return zero, errors.New("cache loader cannot be nil")
	}

	return c.singleflight().Do(ctx, fk, func(runCtx context.Context) (T, error) {
		return c.runGenerationFlight(runCtx, fk, "", ttl, loader)
	})
}

func (c *Cache[T]) runGenerationFlight(
	runCtx context.Context,
	dataKey string,
	scope string,
	ttl time.Duration,
	loader func(context.Context) (T, error),
) (T, error) {
	var zero T
	if c.LocalL1TTL > 0 && c.hasLocalEntries.Load() {
		if val, hit, neg := c.readLocal(dataKey); hit {
			metrics.RecordCacheRequest(c.namespace, metrics.CacheRequestLocalHit)
			if neg {
				return zero, ErrNotFound
			}
			return val, nil
		}
	}

	rds := c.remoteStore()
	var genToken string
	var acquireFailed bool
	if rds != nil {
		genTTL := c.computeFenceTTL(ttl)
		for attempt := 0; attempt < 2; attempt++ {
			readStart := time.Now()
			readCtx, cancel := c.withReadTimeout(runCtx)
			hit, raw, token, err := execGenAcquire(readCtx, rds, dataKey, genTTL)
			cancel()
			metrics.ObserveCacheOperation(c.namespace, metrics.CacheOperationGet, time.Since(readStart))
			if err != nil {
				acquireFailed = true
				metrics.RecordCacheRequest(c.namespace, metrics.CacheRequestError)
				cacheLogger.Warn(runCtx, "cache generation acquire failed, degrading to loader without backfill",
					logger.Event("cache.generation.acquire_error"),
					logger.String("namespace", c.namespace),
					logger.String("key", dataKey),
					logger.Err(err),
				)
				break
			}
			if hit {
				if raw == negativeSentinel {
					metrics.RecordCacheRequest(c.namespace, metrics.CacheRequestNegHit)
					if c.LocalL1TTL > 0 {
						c.writeLocal(dataKey, scope, zero, true, c.LocalL1TTL)
					}
					return zero, ErrNotFound
				}
				val, dErr := c.decodeRaw(runCtx, rds, dataKey, raw)
				if dErr == nil {
					metrics.RecordCacheRequest(c.namespace, metrics.CacheRequestHit)
					if c.LocalL1TTL > 0 {
						c.writeLocal(dataKey, scope, val, false, c.LocalL1TTL)
					}
					return val, nil
				}
				// 数据损坏已在 decodeRaw 内记录 corrupt 并自愈删除，重试一次获取新的 generation 令牌
				continue
			}
			genToken = token
			break
		}
	} else if !c.DisableLocalMemory && c.hasLocalEntries.Load() {
		if val, hit, neg := c.readLocal(dataKey); hit {
			if neg {
				metrics.RecordCacheRequest(c.namespace, metrics.CacheRequestNegHit)
				return zero, ErrNotFound
			}
			metrics.RecordCacheRequest(c.namespace, metrics.CacheRequestLocalHit)
			return val, nil
		}
	}

	if acquireFailed {
		return c.executeLoadNoBackfill(runCtx, loader)
	}

	var writer backfillWriter
	if rds != nil {
		writer = func(wCtx context.Context, r RemoteStore, payload string, remaining time.Duration, _ bool) (bool, error) {
			if genToken == "" {
				return false, nil
			}
			return execGenBackfill(wCtx, r, dataKey, genToken, payload, remaining)
		}
	}

	return c.executeLoadAndBackfill(runCtx, dataKey, scope, ttl, loader, writer)
}

// InvalidateKey 使用 Generation 轮转 + DEL 原子失效指定键，并按配置执行有界退避重试。
func (c *Cache[T]) InvalidateKey(ctx context.Context, key string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	fk := c.fullKey(key)
	c.deleteLocalKeys(fk)

	rds := c.remoteStore()
	if rds == nil {
		metrics.RecordCacheInvalidation(c.namespace, metrics.CacheInvalidationModeKey, metrics.CacheInvalidationResultOK)
		return nil
	}

	genTTL := c.computeFenceTTL(c.DefaultTTL)
	return c.retryInvalidation(ctx, metrics.CacheInvalidationModeKey, fk, func(attemptCtx context.Context) error {
		return execGenInvalidate(attemptCtx, rds, fk, genTTL)
	})
}

// GetOrLoadWithRevision 基于单调递增修订版本号写栅栏执行并发防击穿加载：
// 若回源期间有更大版本号提交或已有更高版本栅栏，原子跳过慢回填；同时写入当前更大版本号至栅栏防止旧读覆盖新读。
func (c *Cache[T]) GetOrLoadWithRevision(
	ctx context.Context,
	key string,
	ttl time.Duration,
	loader func(ctx context.Context) (RevisionedValue[T], error),
) (T, error) {
	var zero T
	if ctx == nil {
		ctx = context.Background()
	}
	fk := c.fullKey(key)
	if val, ok, err := c.getByFullKey(ctx, fk, ""); err == nil && ok {
		return val, nil
	} else if errors.Is(err, ErrNotFound) {
		return zero, ErrNotFound
	}
	if loader == nil {
		return zero, errors.New("cache loader cannot be nil")
	}

	return c.singleflight().Do(ctx, fk, func(runCtx context.Context) (T, error) {
		if val, ok, err := c.getByFullKey(runCtx, fk, ""); err == nil && ok {
			return val, nil
		} else if errors.Is(err, ErrNotFound) {
			return zero, ErrNotFound
		}

		var loadedRev int64
		fenceTTL := c.computeFenceTTL(ttl)
		wrappedLoader := func(lCtx context.Context) (T, error) {
			revVal, err := loader(lCtx)
			loadedRev = revVal.Version
			return revVal.Value, err
		}

		writer := func(wCtx context.Context, r RemoteStore, payload string, remaining time.Duration, _ bool) (bool, error) {
			if r != nil {
				return execRevBackfill(wCtx, r, fk, payload, loadedRev, remaining, fenceTTL)
			}
			c.mu.Lock()
			defer c.mu.Unlock()
			if cur, exists := c.localRevFence[fk]; exists && loadedRev < cur {
				return false, nil
			}
			c.ensureBoundedLocalRevFenceLocked(fk)
			if cur, exists := c.localRevFence[fk]; !exists || loadedRev > cur {
				c.localRevFence[fk] = loadedRev
			}
			return true, nil
		}

		return c.executeLoadAndBackfill(runCtx, fk, "", ttl, wrappedLoader, writer)
	})
}

// InvalidateRevision 在数据源提交事务后原子推进单调修订版本栅栏并删除缓存键（有界重试 + 脱离请求取消）。
func (c *Cache[T]) InvalidateRevision(ctx context.Context, key string, committedRev int64) error {
	if ctx == nil {
		ctx = context.Background()
	}
	fk := c.fullKey(key)
	c.deleteLocalKeys(fk)

	rds := c.remoteStore()
	if rds == nil {
		c.mu.Lock()
		c.ensureBoundedLocalRevFenceLocked(fk)
		if cur, exists := c.localRevFence[fk]; !exists || committedRev > cur {
			c.localRevFence[fk] = committedRev
		}
		c.mu.Unlock()
		metrics.RecordCacheInvalidation(c.namespace, metrics.CacheInvalidationModeKey, metrics.CacheInvalidationResultOK)
		return nil
	}

	fenceTTL := c.computeFenceTTL(c.DefaultTTL)
	return c.retryInvalidation(ctx, metrics.CacheInvalidationModeKey, fk, func(attemptCtx context.Context) error {
		return execRevInvalidate(attemptCtx, rds, fk, committedRev, fenceTTL)
	})
}

func (c *Cache[T]) scopeEpochKey(scope string) (string, error) {
	return FormatKey(c.Service, c.Domain, scope, "epoch")
}

func (c *Cache[T]) globalEpochKey() (string, error) {
	return FormatKey(c.Service, c.Domain, "global", "epoch")
}

func (c *Cache[T]) scopedDataKey(scope string, g, s int64, key string) (string, error) {
	if c.EnableGlobalEpoch {
		return FormatKey(c.Service, c.Domain, scope, "e"+strconv.FormatInt(g, 10)+"_"+strconv.FormatInt(s, 10)+":"+key)
	}
	return FormatKey(c.Service, c.Domain, scope, "e"+strconv.FormatInt(s, 10)+":"+key)
}

func (c *Cache[T]) readLocalEpochs(scope string) (int64, int64) {
	var g int64
	if c.EnableGlobalEpoch {
		g = c.localGlobalEpoch.Load()
	}
	c.mu.RLock()
	s := c.localScopeEpochs[scope]
	c.mu.RUnlock()
	return g, s
}

func (c *Cache[T]) advanceLocalGlobalEpoch(newG int64) {
	if !c.EnableGlobalEpoch || newG <= 0 {
		return
	}
	for {
		cur := c.localGlobalEpoch.Load()
		if newG <= cur {
			return
		}
		if c.localGlobalEpoch.CompareAndSwap(cur, newG) {
			return
		}
	}
}

func (c *Cache[T]) resolveRemoteEpochs(ctx context.Context, rds RemoteStore, scope string) (int64, int64, error) {
	scopeKey, err := c.scopeEpochKey(scope)
	if err != nil {
		return 0, 0, err
	}
	var globalKey string
	if c.EnableGlobalEpoch {
		globalKey, err = c.globalEpochKey()
		if err != nil {
			return 0, 0, err
		}
	}
	readCtx, cancel := c.withReadTimeout(ctx)
	g, s, rErr := execReadEpochs(readCtx, rds, globalKey, scopeKey, c.EnableGlobalEpoch)
	cancel()
	if rErr != nil {
		return 0, 0, rErr
	}
	return g, s, nil
}

func (c *Cache[T]) tryWriteScopedL1(dataKey, scope string, g, s int64, val T, isNeg bool, ttl time.Duration) {
	if c.LocalL1TTL <= 0 {
		return
	}
	l1TTL := c.LocalL1TTL
	if ttl > 0 && ttl < l1TTL {
		l1TTL = ttl
	}
	c.advanceLocalGlobalEpoch(g)
	if c.EnableGlobalEpoch && g < c.localGlobalEpoch.Load() {
		return
	}
	stored := val
	if !isNeg {
		stored = c.cloneValue(val)
	}
	expiresAt := time.Now().Add(l1TTL)

	c.mu.Lock()
	c.ensureBoundedLocalScopeEpochsLocked(scope)
	curS := c.localScopeEpochs[scope]
	if s < curS {
		c.mu.Unlock()
		return
	}
	if s > curS {
		c.localScopeEpochs[scope] = s
	}
	c.ensureLocalLocked().set(dataKey, scope, stored, isNeg, expiresAt)
	c.syncHasLocalEntriesLocked()
	c.mu.Unlock()
}

// GetInScope 基于 Scope/Global Epoch 版本号从指定隔离域中读取缓存值。
// 启用 LocalL1TTL 时优先命中本地 L1（0 Redis RTT，不计入操作耗时直方图）；未命中再查询 Redis Epoch 与数据键。
func (c *Cache[T]) GetInScope(ctx context.Context, scope, key string) (T, bool, error) {
	var zero T
	if ctx == nil {
		ctx = context.Background()
	}
	if _, err := c.scopeEpochKey(scope); err != nil {
		return zero, false, err
	}
	if _, err := FormatKey(c.Service, c.Domain, scope, key); err != nil {
		return zero, false, err
	}

	// 1. 启用 L1 时优先 0 RTT 读取本地缓存
	if c.LocalL1TTL > 0 && c.hasLocalEntries.Load() {
		localG, localS := c.readLocalEpochs(scope)
		if localKey, kErr := c.scopedDataKey(scope, localG, localS, key); kErr == nil {
			if val, hit, neg := c.readLocal(localKey); hit {
				metrics.RecordCacheRequest(c.namespace, metrics.CacheRequestLocalHit)
				if neg {
					return zero, false, ErrNotFound
				}
				return val, true, nil
			}
		}
	}

	rds := c.remoteStore()
	if rds != nil {
		g, s, eErr := c.resolveRemoteEpochs(ctx, rds, scope)
		if eErr == nil {
			dataKey, kErr := c.scopedDataKey(scope, g, s, key)
			if kErr != nil {
				return zero, false, kErr
			}
			start := time.Now()
			readCtx, cancel := c.withReadTimeout(ctx)
			raw, rErr := rds.GetCtx(readCtx, dataKey)
			cancel()
			metrics.ObserveCacheOperation(c.namespace, metrics.CacheOperationGet, time.Since(start))

			if errors.Is(rErr, goredis.Nil) {
				raw = ""
				rErr = nil
			}
			if rErr == nil {
				if raw == "" {
					metrics.RecordCacheRequest(c.namespace, metrics.CacheRequestMiss)
					return zero, false, nil
				}
				if raw == negativeSentinel {
					metrics.RecordCacheRequest(c.namespace, metrics.CacheRequestNegHit)
					c.tryWriteScopedL1(dataKey, scope, g, s, zero, true, c.LocalL1TTL)
					return zero, false, ErrNotFound
				}
				val, dErr := c.decodeRaw(ctx, rds, dataKey, raw)
				if dErr != nil {
					return zero, false, dErr
				}
				metrics.RecordCacheRequest(c.namespace, metrics.CacheRequestHit)
				c.tryWriteScopedL1(dataKey, scope, g, s, val, false, c.LocalL1TTL)
				return val, true, nil
			}
			metrics.RecordCacheRequest(c.namespace, metrics.CacheRequestError)
			if c.DisableLocalMemory {
				return zero, false, rErr
			}
		} else {
			metrics.RecordCacheRequest(c.namespace, metrics.CacheRequestError)
			if c.DisableLocalMemory {
				return zero, false, eErr
			}
		}
	} else if c.DisableLocalMemory {
		return zero, false, nil
	}

	// 纯内存或故障降级读取本地有界 LRU
	if c.hasLocalEntries.Load() {
		localG, localS := c.readLocalEpochs(scope)
		if localKey, kErr := c.scopedDataKey(scope, localG, localS, key); kErr == nil {
			if val, hit, neg := c.readLocal(localKey); hit {
				if neg {
					metrics.RecordCacheRequest(c.namespace, metrics.CacheRequestNegHit)
					return zero, false, ErrNotFound
				}
				if rds == nil {
					metrics.RecordCacheRequest(c.namespace, metrics.CacheRequestLocalHit)
				}
				return val, true, nil
			}
		}
	}
	if rds == nil {
		metrics.RecordCacheRequest(c.namespace, metrics.CacheRequestMiss)
	}
	return zero, false, nil
}

// GetOrLoadInScope 在指定 scope 隔离域内读取或通过 Singleflight 并发归并回源并按当前 Epoch 键回填。
func (c *Cache[T]) GetOrLoadInScope(ctx context.Context, scope, key string, ttl time.Duration, loader func(ctx context.Context) (T, error)) (T, error) {
	return c.getOrLoadInScope(ctx, scope, key, ttl, loader, false)
}

// GetOrLoadInScopeWithGeneration 在指定 scope 隔离域内结合 Epoch 版本与 Generation 写栅栏执行并发回源与防慢回填保护。
func (c *Cache[T]) GetOrLoadInScopeWithGeneration(ctx context.Context, scope, key string, ttl time.Duration, loader func(ctx context.Context) (T, error)) (T, error) {
	return c.getOrLoadInScope(ctx, scope, key, ttl, loader, true)
}

func (c *Cache[T]) getOrLoadInScope(
	ctx context.Context,
	scope, key string,
	ttl time.Duration,
	loader func(context.Context) (T, error),
	withGeneration bool,
) (T, error) {
	var zero T
	if ctx == nil {
		ctx = context.Background()
	}
	sfKey, err := FormatKey(c.Service, c.Domain, scope, "sf:"+key)
	if err != nil {
		return zero, err
	}
	if val, ok, gErr := c.GetInScope(ctx, scope, key); gErr == nil && ok {
		return val, nil
	} else if errors.Is(gErr, ErrNotFound) {
		return zero, ErrNotFound
	}
	if loader == nil {
		return zero, errors.New("cache loader cannot be nil")
	}

	return c.singleflight().Do(ctx, sfKey, func(runCtx context.Context) (T, error) {
		if !withGeneration {
			if val, ok, gErr := c.GetInScope(runCtx, scope, key); gErr == nil && ok {
				return val, nil
			} else if errors.Is(gErr, ErrNotFound) {
				return zero, ErrNotFound
			}
		} else if c.LocalL1TTL > 0 && c.hasLocalEntries.Load() {
			localG, localS := c.readLocalEpochs(scope)
			if localKey, kErr := c.scopedDataKey(scope, localG, localS, key); kErr == nil {
				if val, hit, neg := c.readLocal(localKey); hit {
					metrics.RecordCacheRequest(c.namespace, metrics.CacheRequestLocalHit)
					if neg {
						return zero, ErrNotFound
					}
					return val, nil
				}
			}
		}

		rds := c.remoteStore()
		var g, s int64
		if rds != nil {
			var eErr error
			g, s, eErr = c.resolveRemoteEpochs(runCtx, rds, scope)
			if eErr != nil {
				// Epoch 读取失败时直接透传回源并记录 load 指标，但不写脏缓存
				return c.executeLoadNoBackfill(runCtx, loader)
			}
		} else {
			g, s = c.readLocalEpochs(scope)
		}

		dataKey, kErr := c.scopedDataKey(scope, g, s, key)
		if kErr != nil {
			return zero, kErr
		}

		var loadErr error
		var val T
		if withGeneration {
			val, loadErr = c.runGenerationFlight(runCtx, dataKey, scope, ttl, loader)
		} else {
			val, loadErr = c.executeLoadAndBackfill(runCtx, dataKey, scope, ttl, loader, nil)
		}
		if (loadErr == nil || errors.Is(loadErr, ErrNotFound)) && c.LocalL1TTL > 0 {
			c.advanceLocalGlobalEpoch(g)
			c.mu.Lock()
			c.ensureBoundedLocalScopeEpochsLocked(scope)
			if s > c.localScopeEpochs[scope] {
				c.localScopeEpochs[scope] = s
			}
			c.mu.Unlock()
		}
		return val, loadErr
	})
}

// InvalidateKeyInScope 精准失效指定 scope 内的单个缓存键（轮转 Generation 令牌并删除数据键，含 3 次有界重试）。
func (c *Cache[T]) InvalidateKeyInScope(ctx context.Context, scope, key string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, err := c.scopeEpochKey(scope); err != nil {
		return err
	}
	if _, err := FormatKey(c.Service, c.Domain, scope, key); err != nil {
		return err
	}

	localG, localS := c.readLocalEpochs(scope)
	if localKey, err := c.scopedDataKey(scope, localG, localS, key); err == nil {
		c.deleteLocalKeys(localKey)
	}

	rds := c.remoteStore()
	if rds == nil {
		metrics.RecordCacheInvalidation(c.namespace, metrics.CacheInvalidationModeKey, metrics.CacheInvalidationResultOK)
		return nil
	}

	genTTL := c.computeFenceTTL(c.DefaultTTL)
	return c.retryInvalidation(ctx, metrics.CacheInvalidationModeKey, scope+":"+key, func(attemptCtx context.Context) error {
		g, s, err := c.resolveRemoteEpochs(attemptCtx, rds, scope)
		if err != nil {
			return err
		}
		dataKey, err := c.scopedDataKey(scope, g, s, key)
		if err != nil {
			return err
		}
		c.deleteLocalKeys(dataKey)
		return execGenInvalidate(attemptCtx, rds, dataKey, genTTL)
	})
}

// InvalidateScope 通过递增 Scope Epoch 实现 0-SCAN O(1) 范围失效，并同步推进本地 L1 版本与清理本地条目。
func (c *Cache[T]) InvalidateScope(ctx context.Context, scope string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	scopeKey, err := c.scopeEpochKey(scope)
	if err != nil {
		return err
	}
	c.PurgeLocalScope(scope)

	rds := c.remoteStore()
	if rds == nil {
		metrics.RecordCacheInvalidation(c.namespace, metrics.CacheInvalidationModeScopeEpoch, metrics.CacheInvalidationResultOK)
		return nil
	}

	var bumped int64
	if err := c.retryInvalidation(ctx, metrics.CacheInvalidationModeScopeEpoch, scopeKey, func(attemptCtx context.Context) error {
		next, eErr := execEpochBump(attemptCtx, rds, scopeKey, c.EpochTTL)
		if eErr != nil {
			return eErr
		}
		bumped = next
		return nil
	}); err != nil {
		return err
	}

	if bumped > 0 {
		c.mu.Lock()
		c.ensureBoundedLocalScopeEpochsLocked(scope)
		if bumped > c.localScopeEpochs[scope] {
			c.localScopeEpochs[scope] = bumped
		}
		c.mu.Unlock()
	}
	return nil
}

// InvalidateAll 通过递增 Global Epoch 实现 0-SCAN O(1) 全域失效，并同步递增本地全局代次与清空本地缓存。
func (c *Cache[T]) InvalidateAll(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	globalKey, err := c.globalEpochKey()
	if err != nil {
		return err
	}
	if !c.EnableGlobalEpoch {
		return errors.New("cache: global epoch is disabled (set EnableGlobalEpoch: true)")
	}
	c.PurgeLocalAll()

	rds := c.remoteStore()
	if rds == nil {
		metrics.RecordCacheInvalidation(c.namespace, metrics.CacheInvalidationModeGlobalEpoch, metrics.CacheInvalidationResultOK)
		return nil
	}

	var bumped int64
	if err := c.retryInvalidation(ctx, metrics.CacheInvalidationModeGlobalEpoch, globalKey, func(attemptCtx context.Context) error {
		next, eErr := execEpochBump(attemptCtx, rds, globalKey, c.EpochTTL)
		if eErr != nil {
			return eErr
		}
		bumped = next
		return nil
	}); err != nil {
		return err
	}

	if bumped > 0 {
		c.advanceLocalGlobalEpoch(bumped)
	}
	return nil
}

func (c *Cache[T]) retryInvalidation(ctx context.Context, mode, target string, fn func(context.Context) error) error {
	opStart := time.Now()
	defer func() {
		metrics.ObserveCacheOperation(c.namespace, metrics.CacheOperationInvalidate, time.Since(opStart))
	}()

	invCtx, cancel := c.withInvalidateTimeout(ctx)
	defer cancel()

	maxAttempts := c.InvalidationMaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = defaultInvalidationMaxAttempts
	}
	baseBackoff := c.InvalidationBaseBackoff
	if baseBackoff <= 0 {
		baseBackoff = defaultInvalidationBaseBackoff
	}

	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if attempt > 1 {
			backoff := baseBackoff << (attempt - 2)
			timer := time.NewTimer(backoff)
			select {
			case <-invCtx.Done():
				timer.Stop()
				lastErr = invCtx.Err()
				goto exhausted
			case <-timer.C:
			}
		}

		if err := invCtx.Err(); err != nil {
			lastErr = err
			break
		}

		attemptCtx, attemptCancel := c.withWriteTimeout(invCtx)
		err := fn(attemptCtx)
		attemptCancel()
		if err == nil {
			if attempt == 1 {
				metrics.RecordCacheInvalidation(c.namespace, mode, metrics.CacheInvalidationResultOK)
			} else {
				metrics.RecordCacheInvalidation(c.namespace, mode, metrics.CacheInvalidationResultRetryOK)
			}
			return nil
		}
		lastErr = err
	}

exhausted:
	metrics.RecordCacheInvalidation(c.namespace, mode, metrics.CacheInvalidationResultFailed)
	cacheLogger.Error(invCtx, "cache invalidation exhausted retries",
		logger.Event("cache.invalidate.failed"),
		logger.String("namespace", c.namespace),
		logger.String("mode", mode),
		logger.String("target", target),
		logger.Int("attempts", maxAttempts),
		logger.Err(lastErr),
	)
	return fmt.Errorf("cache invalidate (%s) failed after %d attempts: %w", mode, maxAttempts, lastErr)
}
