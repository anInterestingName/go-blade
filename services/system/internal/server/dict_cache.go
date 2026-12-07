// Package server 缓存全局精确字典组并隔离已失效的在途读。
package server

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"strings"
	"time"

	"github.com/go-blade/pkg/cache"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/services/system/internal/model"
)

const (
	dictGroupTTL          = 30 * time.Second
	dictGenerationTTL     = 90
	dictRedisTimeout      = 150 * time.Millisecond
	dictInvalidateTimeout = time.Second
)

type dictRedisStore interface {
	cache.RemoteStore
	EvalCtx(ctx context.Context, script string, keys []string, args ...any) (any, error)
}

const initDictGeneration = `
redis.call("SET", KEYS[1], ARGV[1], "NX", "EX", ARGV[2])
return redis.call("GET", KEYS[1])
`

const backfillDictGroup = `
if redis.call("GET", KEYS[1]) ~= ARGV[1] then
	return 0
end
redis.call("SET", KEYS[2], ARGV[2], "EX", ARGV[3])
return 1
`

type dictSnapshotStore struct{ dictRedisStore }

func (s dictSnapshotStore) SetexCtx(ctx context.Context, key, value string, seconds int) error {
	base, version, _ := strings.Cut(key, ":snapshot:")
	_, err := s.EvalCtx(ctx, backfillDictGroup, []string{base + ":generation", key}, version, value, seconds)
	return err
}

type dictGroupCache struct {
	redis     dictRedisStore
	snapshots *cache.Cache[[]model.Dict]
	flights   *cache.Singleflight[[]model.Dict]
}

func newDictGroupCache(redis dictRedisStore) *dictGroupCache {
	return &dictGroupCache{
		redis: redis,
		snapshots: cache.NewCache[[]model.Dict](cache.Options{
			DefaultTTL: dictGroupTTL, DisableLocalMemory: true, Remote: dictSnapshotStore{redis},
		}),
		flights: cache.NewSingleflight[[]model.Dict](5 * time.Second),
	}
}

func dictGroupKey(code string) string {
	return fmt.Sprintf("blade:system:translation:dict:global:{%x}", sha256.Sum256([]byte(code)))
}

func (c *dictGroupCache) read(ctx context.Context, code string, load func(context.Context) ([]model.Dict, error)) ([]model.Dict, error) {
	base := dictGroupKey(code)
	generationKey := base + ":generation"
	redisCtx, cancel := context.WithTimeout(ctx, dictRedisTimeout)
	defer cancel()
	version, err := c.redis.GetCtx(redisCtx, generationKey)
	if err == nil && version == "" {
		var result any
		result, err = c.redis.EvalCtx(redisCtx, initDictGeneration, []string{generationKey}, rand.Text(), dictGenerationTTL)
		version, _ = result.(string)
	}
	if err != nil || version == "" {
		logger.Component("system.dict_cache").Warn(ctx, "read dictionary cache generation failed",
			logger.Event("system.dict_cache.generation.failed"),
			logger.Err(err),
		)
		return nil, nil
	}
	key := base + ":snapshot:" + version
	if rows, hit, err := c.snapshots.Get(redisCtx, key); err != nil {
		logger.Component("system.dict_cache").Warn(ctx, "read dictionary cache failed",
			logger.Event("system.dict_cache.get.failed"),
			logger.Err(err),
		)
		return nil, nil
	} else if hit {
		return rows, nil
	}

	return c.flights.Do(ctx, key, func(loadCtx context.Context) ([]model.Dict, error) {
		checkCtx, cancel := context.WithTimeout(loadCtx, dictRedisTimeout)
		rows, hit, err := c.snapshots.Get(checkCtx, key)
		cancel()
		if err != nil {
			logger.Component("system.dict_cache").Warn(loadCtx, "recheck dictionary cache failed",
				logger.Event("system.dict_cache.recheck.failed"),
				logger.Err(err),
			)
			return nil, nil
		}
		if hit {
			return rows, nil
		}
		start := time.Now()
		rows, err = load(loadCtx)
		if err != nil || len(rows) == 0 || len(rows) > maxPageSize {
			return nil, err
		}
		// 截止时间以查询开始时为准，避免失效失败时慢查询延长旧快照的寿命。
		if ttl := dictGroupTTL - time.Since(start); ttl >= time.Second {
			writeCtx, cancel := context.WithTimeout(loadCtx, dictRedisTimeout)
			defer cancel()
			if err := c.snapshots.Set(writeCtx, key, rows, ttl); err != nil {
				logger.Component("system.dict_cache").Warn(loadCtx, "backfill dictionary cache failed",
					logger.Event("system.dict_cache.backfill.failed"),
					logger.Err(err),
				)
			}
		}
		return rows, nil
	})
}

func (c *dictGroupCache) invalidate(ctx context.Context, codes ...string) {
	if c == nil {
		return
	}
	invalidationCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), dictInvalidateTimeout)
	defer stop()
	seen := make(map[string]bool, len(codes))
	for _, code := range codes {
		if seen[code] {
			continue
		}
		seen[code] = true
		if err := invalidationCtx.Err(); err != nil {
			logger.Component("system.dict_cache").Error(ctx, "remaining dictionary cache invalidations timed out",
				logger.Event("system.dict_cache.invalidate.timeout"),
				logger.Err(err),
			)
			return
		}
		redisCtx, cancel := context.WithTimeout(invalidationCtx, dictRedisTimeout)
		err := c.redis.SetexCtx(redisCtx, dictGroupKey(code)+":generation", rand.Text(), dictGenerationTTL)
		cancel()
		if err != nil {
			logger.Component("system.dict_cache").Error(ctx, "invalidate dictionary cache failed",
				logger.Event("system.dict_cache.invalidate.failed"),
				logger.String("code", code),
				logger.Err(err),
			)
		}
	}
}
