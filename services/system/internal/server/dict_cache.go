// Package server 缓存全局精确字典组并隔离已失效的在途读。
package server

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/go-blade/pkg/cache"
	"github.com/go-blade/services/system/internal/model"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
)

const (
	dictGroupTTL      = 30 * time.Second
	dictNegativeTTL   = 15 * time.Second
	dictLocalL1TTL    = 4 * time.Second
	dictMaxValueBytes = 128 * 1024
)

var errDictGroupTooLarge = errors.New("dict group exceeds max cached size")

type dictRedisStore interface {
	cache.RemoteStore
	ScriptRunCtx(ctx context.Context, script *zeroredis.Script, keys []string, args ...any) (any, error)
}

type dictGroupCache struct {
	redis dictRedisStore
	cache *cache.Cache[[]model.Dict]
}

func newDictGroupCache(redis dictRedisStore) *dictGroupCache {
	var remote cache.RemoteStore
	if redis != nil {
		remote = redis
	}
	return &dictGroupCache{
		redis: redis,
		cache: cache.NewCache[[]model.Dict](cache.Options{
			Service:            "system",
			Domain:             "dict",
			Namespace:          "system:dict",
			DefaultTTL:         dictGroupTTL,
			MaxTTL:             dictGroupTTL,
			NegativeTTL:        dictNegativeTTL,
			LocalL1TTL:         dictLocalL1TTL,
			DisableLocalMemory: remote == nil,
			MaxValueBytes:      dictMaxValueBytes,
			Remote:             remote,
			Clone:              slices.Clone[[]model.Dict],
		}),
	}
}

func dictGroupKey(code string) string {
	sum := fmt.Sprintf("%x", sha256.Sum256([]byte(code)))
	key, err := cache.FormatKey("system", "dict", sum, "rows")
	if err != nil {
		return "blade:system:dict:{" + sum + "}:rows"
	}
	return key
}

func (c *dictGroupCache) read(ctx context.Context, code string, load func(context.Context) ([]model.Dict, error)) ([]model.Dict, error) {
	if c == nil || c.cache == nil {
		return load(ctx)
	}
	key := dictGroupKey(code)
	return c.cache.GetOrLoadWithGeneration(ctx, key, dictGroupTTL, func(loadCtx context.Context) ([]model.Dict, error) {
		rows, err := load(loadCtx)
		if err != nil {
			return nil, err
		}
		if len(rows) == 0 {
			return nil, cache.ErrNotFound
		}
		if len(rows) > maxPageSize {
			return nil, errDictGroupTooLarge
		}
		return rows, nil
	})
}

func (c *dictGroupCache) invalidate(ctx context.Context, codes ...string) {
	if c == nil || c.cache == nil {
		return
	}
	seen := make(map[string]bool, len(codes))
	for _, code := range codes {
		if seen[code] {
			continue
		}
		seen[code] = true
		_ = c.cache.InvalidateKey(ctx, dictGroupKey(code))
	}
}
