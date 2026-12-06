// Package cache 提供支持 Redis 与进程内内存双模自适应存储、内置 Singleflight 并发防击穿与空值防穿透的泛型缓存底座。
package cache

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"

	pkgredis "github.com/go-blade/pkg/redis"
)

const (
	// DefaultTTL 默认缓存有效期（5 分钟）。
	DefaultTTL = 5 * time.Minute
)

// RemoteStore 定义与 Redis 兼容的远端共享缓存接口。
type RemoteStore interface {
	GetCtx(ctx context.Context, key string) (string, error)
	SetexCtx(ctx context.Context, key, value string, seconds int) error
	DelCtx(ctx context.Context, keys ...string) (int, error)
}

type remotePrefixScanner interface {
	ScanCtx(ctx context.Context, cursor uint64, match string, count int64) ([]string, uint64, error)
}

// Options 定义泛型缓存实例的初始化配置项。
type Options struct {
	// Prefix 缓存键统一前缀（如 "blade:system:user:"）
	Prefix string
	// DefaultTTL 未显式指定 TTL 时的默认过期时间，缺省为 5 分钟
	DefaultTTL time.Duration
	// DisableLocalMemory 禁用进程内内存缓存副本，仅读写共享 Redis（仍保留 Singleflight 并发回源归并）。
	DisableLocalMemory bool
	// Remote 可选注入的共享远端缓存实例；未指定时按全局 pkg/redis 单例访问。
	Remote RemoteStore
}

type memItem[T any] struct {
	val       T
	expiresAt time.Time
}

// Cache 提供支持 Redis 与进程内内存双模自适应存储、并发 Singleflight 防击穿的泛型缓存封装。
type Cache[T any] struct {
	// Prefix 缓存键前缀
	Prefix string
	// DefaultTTL 默认过期时间
	DefaultTTL time.Duration
	// DisableLocalMemory 是否禁用进程内内存副本
	DisableLocalMemory bool
	// Remote 可选显式注入的共享远端缓存实例
	Remote RemoteStore

	mu         sync.RWMutex
	mem        map[string]memItem[T]
	flightOnce sync.Once
	flight     *Singleflight[T]
}

// NewCache 构造并初始化一个泛型 Cache 实例。
func NewCache[T any](opts Options) *Cache[T] {
	ttl := opts.DefaultTTL
	if ttl <= 0 {
		ttl = DefaultTTL
	}
	c := &Cache[T]{
		Prefix:             opts.Prefix,
		DefaultTTL:         ttl,
		DisableLocalMemory: opts.DisableLocalMemory,
		Remote:             opts.Remote,
		mem:                make(map[string]memItem[T]),
	}
	c.singleflight()
	return c
}

func (c *Cache[T]) singleflight() *Singleflight[T] {
	c.flightOnce.Do(func() {
		c.flight = NewSingleflight[T](defaultFlightTimeout)
	})
	return c.flight
}

func (c *Cache[T]) remoteStore() RemoteStore {
	if c != nil && c.Remote != nil {
		return c.Remote
	}
	if rds, err := pkgredis.GetRedis(); err == nil && rds != nil {
		return rds
	}
	return nil
}

func (c *Cache[T]) fullKey(key string) string {
	if c.Prefix == "" {
		return key
	}
	if strings.HasPrefix(key, c.Prefix) {
		return key
	}
	return c.Prefix + key
}

func (c *Cache[T]) resolveTTL(ttl time.Duration) time.Duration {
	if ttl > 0 {
		return ttl
	}
	if c.DefaultTTL > 0 {
		return c.DefaultTTL
	}
	return DefaultTTL
}

// Get 根据指定 key 从缓存（优先 Redis，回退进程内内存）中获取泛型数据。
// 返回值依次为：缓存值、是否命中、错误。
func (c *Cache[T]) Get(ctx context.Context, key string) (T, bool, error) {
	var zero T
	if ctx == nil {
		ctx = context.Background()
	}
	fk := c.fullKey(key)

	// 1. 优先尝试从共享 Redis 读取
	if rds := c.remoteStore(); rds != nil {
		raw, rErr := rds.GetCtx(ctx, fk)
		if rErr == nil {
			if raw == "" {
				// Redis 健康且明确 miss 时同步清理本进程残留副本，防止多副本删键后回落脏本地缓存。
				if !c.DisableLocalMemory {
					c.mu.Lock()
					delete(c.mem, fk)
					c.mu.Unlock()
				}
				return zero, false, nil
			}
			var val T
			if uErr := json.Unmarshal([]byte(raw), &val); uErr != nil {
				return zero, false, uErr
			}
			return val, true, nil
		}
		if c.DisableLocalMemory {
			return zero, false, rErr
		}
	}

	if c.DisableLocalMemory {
		return zero, false, nil
	}

	// 2. 从进程内内存 TTL Map 读取
	now := time.Now()
	c.mu.RLock()
	item, ok := c.mem[fk]
	c.mu.RUnlock()
	if !ok {
		return zero, false, nil
	}
	if !item.expiresAt.IsZero() && !now.Before(item.expiresAt) {
		c.mu.Lock()
		if cur, exists := c.mem[fk]; exists && !cur.expiresAt.IsZero() && !now.Before(cur.expiresAt) {
			delete(c.mem, fk)
		}
		c.mu.Unlock()
		return zero, false, nil
	}
	return item.val, true, nil
}

// Set 将泛型数据写入缓存（共享 Redis 可用时写入 Redis 并清理本进程残留副本；无 Redis 时写入进程内内存 TTL Map）。
func (c *Cache[T]) Set(ctx context.Context, key string, val T, ttl time.Duration) error {
	if ctx == nil {
		ctx = context.Background()
	}
	fk := c.fullKey(key)
	d := c.resolveTTL(ttl)

	// 1. 若共享 Redis 已就绪，则 JSON 序列化后同步写入 Redis 并直接返回，不再双写本地 c.mem
	if rds := c.remoteStore(); rds != nil {
		b, mErr := json.Marshal(val)
		if mErr != nil {
			return mErr
		}
		sec := int(d.Seconds())
		if sec <= 0 {
			sec = 1
		}
		if rErr := rds.SetexCtx(ctx, fk, string(b), sec); rErr != nil {
			return rErr
		}
		if !c.DisableLocalMemory {
			c.mu.Lock()
			delete(c.mem, fk)
			c.mu.Unlock()
		}
		return nil
	}

	// 2. 仅无可用 Redis 时写入进程内内存缓存（若未禁用本地副本）
	if !c.DisableLocalMemory {
		c.mu.Lock()
		if c.mem == nil {
			c.mem = make(map[string]memItem[T])
		}
		c.mem[fk] = memItem[T]{
			val:       val,
			expiresAt: time.Now().Add(d),
		}
		c.mu.Unlock()
	}

	return nil
}

// Delete 从 Redis 与进程内内存中主动删除一个或多个缓存键。
func (c *Cache[T]) Delete(ctx context.Context, keys ...string) error {
	if len(keys) == 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	fullKeys := make([]string, 0, len(keys))
	if !c.DisableLocalMemory {
		c.mu.Lock()
		for _, k := range keys {
			fk := c.fullKey(k)
			fullKeys = append(fullKeys, fk)
			delete(c.mem, fk)
		}
		c.mu.Unlock()
	} else {
		for _, k := range keys {
			fullKeys = append(fullKeys, c.fullKey(k))
		}
	}

	if rds := c.remoteStore(); rds != nil {
		_, rErr := rds.DelCtx(ctx, fullKeys...)
		return rErr
	}
	return nil
}

// DeleteByPrefix 按前缀批量清理进程内与 Redis 缓存键。
func (c *Cache[T]) DeleteByPrefix(ctx context.Context, prefix string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	fullPrefix := c.fullKey(prefix)

	if !c.DisableLocalMemory {
		c.mu.Lock()
		for k := range c.mem {
			if strings.HasPrefix(k, fullPrefix) {
				delete(c.mem, k)
			}
		}
		c.mu.Unlock()
	}

	if rds := c.remoteStore(); rds != nil {
		if scanner, ok := rds.(remotePrefixScanner); ok {
			var cursor uint64
			pattern := fullPrefix + "*"
			for {
				if err := ctx.Err(); err != nil {
					return err
				}
				keys, nextCursor, sErr := scanner.ScanCtx(ctx, cursor, pattern, 1000)
				if sErr != nil {
					return sErr
				}
				if len(keys) > 0 {
					if _, dErr := rds.DelCtx(ctx, keys...); dErr != nil {
						return dErr
					}
				}
				if nextCursor == 0 {
					break
				}
				cursor = nextCursor
			}
		}
	}
	return nil
}

// GetOrLoad 先尝试从缓存读取 key，若未命中则通过内置 Singleflight 并发归并机制调用 loader 加载并回填缓存。
// 同一进程内对相同 key 的高并发未命中请求仅会执行一次 loader，其余协程等待并共享结果，防止热点 Key 失效瞬间缓存击穿。
func (c *Cache[T]) GetOrLoad(ctx context.Context, key string, ttl time.Duration, loader func(ctx context.Context) (T, error)) (T, error) {
	var zero T
	if ctx == nil {
		ctx = context.Background()
	}
	if val, ok, err := c.Get(ctx, key); err == nil && ok {
		return val, nil
	}
	if loader == nil {
		return zero, errors.New("cache loader cannot be nil")
	}

	fk := c.fullKey(key)
	return c.singleflight().Do(ctx, fk, func(runCtx context.Context) (T, error) {
		// 二次检查缓存（Double-Check），避免刚完成的前序请求已写入缓存
		if val, ok, err := c.Get(runCtx, key); err == nil && ok {
			return val, nil
		}

		loadedVal, err := loader(runCtx)
		if err != nil {
			return zero, err
		}

		_ = c.Set(runCtx, key, loadedVal, ttl)
		return loadedVal, nil
	})
}
