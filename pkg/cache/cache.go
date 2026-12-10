// Package cache 提供支持 Redis 与进程内内存双模自适应存储、内置 Singleflight 并发防击穿、
// 慢回填写栅栏、O(1) Epoch 失效与多密钥加密的泛型缓存底座。
package cache

import (
	"context"
	"errors"
	"math/rand/v2"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/metrics"
	pkgredis "github.com/go-blade/pkg/redis"
	goredis "github.com/redis/go-redis/v9"
)

const (
	// DefaultTTL 默认缓存有效期（5 分钟）。
	DefaultTTL = 5 * time.Minute

	defaultNegativeTTL             = 30 * time.Second
	defaultTTLJitterRatio          = 0.10
	maxTTLJitterRatio              = 0.50
	defaultReadTimeout             = 150 * time.Millisecond
	defaultWriteTimeout            = 300 * time.Millisecond
	defaultInvalidateTimeout       = 2 * time.Second
	defaultInvalidationMaxAttempts = 3
	defaultInvalidationBaseBackoff = 50 * time.Millisecond
	defaultMaxValueBytes           = 256 * 1024
	defaultEpochTTL                = 7 * 24 * time.Hour
	minFenceTTL                    = 90 * time.Second

	negativeSentinel = "\x00blade:neg:v1"
)

// ErrNotFound 表示数据源明确未找到目标记录；仅当 loader 返回该错误（errors.Is）时才触发负缓存。
var ErrNotFound = errors.New("cache: not found")

var cacheLogger = logger.Component("cache")

// RemoteStore 定义与 Redis 兼容的远端共享缓存接口。
type RemoteStore interface {
	GetCtx(ctx context.Context, key string) (string, error)
	SetexCtx(ctx context.Context, key, value string, seconds int) error
	DelCtx(ctx context.Context, keys ...string) (int, error)
}

// Options 定义泛型缓存实例的初始化配置项。
// 为保持对既有调用方的向后兼容，Options 保持非泛型结构，Codec / KeyedCodec / Clone 在 NewCache[T] 中执行类型校验。
type Options struct {
	// Prefix 兼容传统键统一前缀（如 "blade:system:param:"）。
	Prefix string
	// DefaultTTL 未显式指定 TTL 时的默认过期时间，缺省为 5 分钟。
	DefaultTTL time.Duration
	// DisableLocalMemory 禁用进程内内存缓存副本，仅读写共享 Redis（仍保留 Singleflight 并发回源归并）。
	DisableLocalMemory bool
	// Remote 可选注入的共享远端缓存实例；未指定时按全局 pkg/redis 单例访问。
	Remote RemoteStore

	// Namespace 低基数监控指标命名空间标签；留空时由 Service+":"+Domain 或归一化 Prefix 推导（严禁含动态租户/用户 ID）。
	Namespace string
	// Service 所属微服务名（用于 FormatKey 与 InScope/Epoch 键构造）。
	Service string
	// Domain 所属业务域（用于 FormatKey 与 InScope/Epoch 键构造）。
	Domain string
	// EnableGlobalEpoch 是否启用全局 Epoch 版本（启用后 InvalidateAll 生效且读路径通过 Pipeline 1 RTT 拉取双 Epoch）。
	EnableGlobalEpoch bool
	// MaxTTL 缓存最大有效期上限；> 0 时对 DefaultTTL 与抖动后 TTL 强制封顶。
	MaxTTL time.Duration
	// NegativeTTL 负缓存有效期（0 默认 30s；< 0 关闭负缓存）。
	NegativeTTL time.Duration
	// TTLJitterRatio TTL 随机抖动比例（0 默认 0.10 即 ±10%；< 0 关闭抖动；> 0.5 截断为 0.5）。
	TTLJitterRatio float64
	// ReadTimeout 单次 Redis 读操作额外超时上限（0 默认 150ms；< 0 关闭额外超时）。
	ReadTimeout time.Duration
	// WriteTimeout 单次 Redis 写操作额外超时上限（0 默认 300ms；< 0 关闭额外超时）。
	WriteTimeout time.Duration
	// LoaderTimeout Singleflight 异步回源执行超时上限（<= 0 默认使用 10s，绝不随 DefaultTTL 自动放大）。
	LoaderTimeout time.Duration
	// InvalidateTimeout 失效重试总超时预算（0 默认 2s；< 0 不施加额外超时），始终脱离请求取消信号。
	InvalidateTimeout time.Duration
	// InvalidationMaxAttempts 失效最大重试次数（<= 0 默认 3）。
	InvalidationMaxAttempts int
	// InvalidationBaseBackoff 失效首次重试退避基准（<= 0 默认 50ms，按指数退避 50ms, 100ms...）。
	InvalidationBaseBackoff time.Duration
	// MaxValueBytes 序列化载荷最大字节数上限（0 默认 256KiB；< 0 关闭限制）。
	MaxValueBytes int
	// MaxLocalEntries 本地有界 LRU 最大条目数（<= 0 默认 10000）。
	MaxLocalEntries int
	// LocalL1TTL 可选启用的进程内 L1 内存缓存有效期（默认 0 为纯 L2 模式；启用 DisableLocalMemory 或 EncryptedCodec 时强制归 0；否则受 DefaultTTL 与 MaxTTL 封顶）。
	LocalL1TTL time.Duration
	// EpochTTL Epoch 版本键在 Redis 中的保留时长（<= 0 默认 7 天）。
	EpochTTL time.Duration
	// Codec 可选无键编解码器（需实现 Codec[T]；未配置时默认 JSONCodec[T]）。
	Codec any
	// KeyedCodec 可选绑定完整缓存键的编解码器（需实现 KeyedCodec[T]，如 *EncryptedCodec[T]，优先级高于 Codec）。
	KeyedCodec any
	// Clone 可选深拷贝函数（需为 func(T) T），用于在 Singleflight 等待方、本地/L1 写入与读取时隔离共享引用篡改。
	Clone any
}

// Cache 提供支持 Redis 与进程内有界 LRU 双模自适应存储、并发 Singleflight 防击穿、
// 慢回填写栅栏、O(1) Epoch 失效与多密钥加密的泛型缓存封装。
type Cache[T any] struct {
	// Prefix 缓存键前缀
	Prefix string
	// DefaultTTL 默认过期时间
	DefaultTTL time.Duration
	// DisableLocalMemory 是否禁用进程内内存副本
	DisableLocalMemory bool
	// Remote 可选显式注入的共享远端缓存实例
	Remote RemoteStore

	// Service 逻辑服务名
	Service string
	// Domain 业务域名
	Domain string
	// EnableGlobalEpoch 是否启用全局 Epoch
	EnableGlobalEpoch bool
	// MaxTTL 最大有效期上限
	MaxTTL time.Duration
	// NegativeTTL 负缓存有效期（< 0 表示禁用）
	NegativeTTL time.Duration
	// TTLJitterRatio TTL 抖动比例
	TTLJitterRatio float64
	// ReadTimeout 单次 Redis 读超时
	ReadTimeout time.Duration
	// WriteTimeout 单次 Redis 写超时
	WriteTimeout time.Duration
	// LoaderTimeout Singleflight 异步回源执行超时上限（<= 0 默认使用 10s）
	LoaderTimeout time.Duration
	// InvalidateTimeout 失效重试总超时
	InvalidateTimeout time.Duration
	// InvalidationMaxAttempts 失效最大尝试次数
	InvalidationMaxAttempts int
	// InvalidationBaseBackoff 失效退避基准
	InvalidationBaseBackoff time.Duration
	// MaxValueBytes 最大缓存值字节数
	MaxValueBytes int
	// MaxLocalEntries 本地 LRU 最大条目数
	MaxLocalEntries int
	// LocalL1TTL 进程内 L1 缓存有效期（0 表示纯 L2）
	LocalL1TTL time.Duration
	// EpochTTL Epoch 键保留时长
	EpochTTL time.Duration

	namespace  string
	codec      Codec[T]
	keyedCodec KeyedCodec[T]
	cloneFn    func(T) T

	hasLocalEntries  atomic.Bool
	localGlobalEpoch atomic.Int64

	mu               sync.RWMutex
	local            *localLRU[T]
	localScopeEpochs map[string]int64
	localRevFence    map[string]int64

	flightOnce sync.Once
	flight     *Singleflight[T]
}

// NewCache 构造并初始化一个泛型 Cache 实例。
func NewCache[T any](opts Options) *Cache[T] {
	ttl := opts.DefaultTTL
	if ttl <= 0 {
		ttl = DefaultTTL
	}
	if opts.MaxTTL > 0 && ttl > opts.MaxTTL {
		ttl = opts.MaxTTL
	}

	negTTL := opts.NegativeTTL
	if negTTL == 0 {
		negTTL = defaultNegativeTTL
	}

	jitter := opts.TTLJitterRatio
	switch {
	case jitter == 0:
		jitter = defaultTTLJitterRatio
	case jitter < 0:
		jitter = 0
	case jitter > maxTTLJitterRatio:
		jitter = maxTTLJitterRatio
	}

	readTimeout := opts.ReadTimeout
	if readTimeout == 0 {
		readTimeout = defaultReadTimeout
	}
	writeTimeout := opts.WriteTimeout
	if writeTimeout == 0 {
		writeTimeout = defaultWriteTimeout
	}
	invalidateTimeout := opts.InvalidateTimeout
	if invalidateTimeout == 0 {
		invalidateTimeout = defaultInvalidateTimeout
	}

	maxAttempts := opts.InvalidationMaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = defaultInvalidationMaxAttempts
	}
	baseBackoff := opts.InvalidationBaseBackoff
	if baseBackoff <= 0 {
		baseBackoff = defaultInvalidationBaseBackoff
	}

	maxValBytes := opts.MaxValueBytes
	if maxValBytes == 0 {
		maxValBytes = defaultMaxValueBytes
	}

	maxLocal := opts.MaxLocalEntries
	if maxLocal <= 0 {
		maxLocal = defaultMaxLocalEntries
	}

	epochTTL := opts.EpochTTL
	if epochTTL <= 0 {
		epochTTL = defaultEpochTTL
	}

	var keyedCodec KeyedCodec[T]
	if opts.KeyedCodec != nil {
		kc, ok := opts.KeyedCodec.(KeyedCodec[T])
		if !ok {
			panic("cache: Options.KeyedCodec must implement KeyedCodec[T]")
		}
		if !isTypedNil(opts.KeyedCodec) {
			keyedCodec = kc
		}
	}

	var codec Codec[T]
	if opts.Codec != nil {
		c, ok := opts.Codec.(Codec[T])
		if !ok {
			panic("cache: Options.Codec must implement Codec[T]")
		}
		if !isTypedNil(opts.Codec) {
			codec = c
		}
	}
	if keyedCodec == nil && codec != nil {
		if kc, ok := codec.(KeyedCodec[T]); ok {
			keyedCodec = kc
		}
	}
	if keyedCodec == nil && codec == nil {
		codec = JSONCodec[T]{}
	}

	var cloneFn func(T) T
	if opts.Clone != nil {
		fn, ok := opts.Clone.(func(T) T)
		if !ok {
			panic("cache: Options.Clone must have type func(T) T")
		}
		if fn != nil {
			cloneFn = fn
		}
	}

	isEncrypted := false
	if keyedCodec != nil {
		if marker, ok := keyedCodec.(encryptedCodecMarker); ok && marker.isEncryptedCodec() {
			isEncrypted = true
		}
	}
	if !isEncrypted && codec != nil {
		if marker, ok := codec.(encryptedCodecMarker); ok && marker.isEncryptedCodec() {
			isEncrypted = true
		}
	}

	l1TTL := opts.LocalL1TTL
	if l1TTL <= 0 || opts.DisableLocalMemory || isEncrypted {
		l1TTL = 0
	} else {
		if l1TTL > ttl {
			l1TTL = ttl
		}
		if opts.MaxTTL > 0 && l1TTL > opts.MaxTTL {
			l1TTL = opts.MaxTTL
		}
	}

	c := &Cache[T]{
		Prefix:                  opts.Prefix,
		DefaultTTL:              ttl,
		DisableLocalMemory:      opts.DisableLocalMemory,
		Remote:                  opts.Remote,
		Service:                 strings.TrimSpace(opts.Service),
		Domain:                  strings.TrimSpace(opts.Domain),
		EnableGlobalEpoch:       opts.EnableGlobalEpoch,
		MaxTTL:                  opts.MaxTTL,
		NegativeTTL:             negTTL,
		TTLJitterRatio:          jitter,
		ReadTimeout:             readTimeout,
		WriteTimeout:            writeTimeout,
		LoaderTimeout:           opts.LoaderTimeout,
		InvalidateTimeout:       invalidateTimeout,
		InvalidationMaxAttempts: maxAttempts,
		InvalidationBaseBackoff: baseBackoff,
		MaxValueBytes:           maxValBytes,
		MaxLocalEntries:         maxLocal,
		LocalL1TTL:              l1TTL,
		EpochTTL:                epochTTL,
		namespace:               deriveNamespace(opts.Namespace, opts.Service, opts.Domain, opts.Prefix),
		codec:                   codec,
		keyedCodec:              keyedCodec,
		cloneFn:                 cloneFn,
	}
	c.singleflight()
	return c
}

func isTypedNil(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Ptr, reflect.Slice:
		return rv.IsNil()
	default:
		return false
	}
}

func (c *Cache[T]) singleflight() *Singleflight[T] {
	c.flightOnce.Do(func() {
		flightTimeout := c.LoaderTimeout
		if flightTimeout <= 0 {
			flightTimeout = defaultFlightTimeout
		}
		c.flight = newSingleflightWithClone[T](flightTimeout, c.cloneFn)
	})
	return c.flight
}

func (c *Cache[T]) cloneValue(v T) T {
	if c == nil || c.cloneFn == nil {
		return v
	}
	return c.cloneFn(v)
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
	d := ttl
	if d <= 0 {
		if c.DefaultTTL > 0 {
			d = c.DefaultTTL
		} else {
			d = DefaultTTL
		}
	}
	if c.MaxTTL > 0 && d > c.MaxTTL {
		d = c.MaxTTL
	}
	return d
}

// capRemoteTTLForL1 在同时配置 MaxTTL 与 Opt-in LocalL1TTL 时扣减 L1 窗口，保证 Redis 剩余 TTL + LocalL1TTL <= MaxTTL。
func (c *Cache[T]) capRemoteTTLForL1(d time.Duration) time.Duration {
	if c.LocalL1TTL > 0 && c.MaxTTL > c.LocalL1TTL {
		l2Cap := c.MaxTTL - c.LocalL1TTL
		if d > l2Cap {
			d = l2Cap
		}
	}
	return d
}

func (c *Cache[T]) applyJitter(d time.Duration) time.Duration {
	if d <= 0 {
		d = DefaultTTL
	}
	if c.TTLJitterRatio > 0 {
		factor := 1.0 + (rand.Float64()*2.0-1.0)*c.TTLJitterRatio
		jittered := time.Duration(float64(d) * factor)
		if jittered > 0 {
			d = jittered
		}
	}
	if c.MaxTTL > 0 && d > c.MaxTTL {
		d = c.MaxTTL
	}
	return d
}

func (c *Cache[T]) withReadTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if c.ReadTimeout > 0 {
		return context.WithTimeout(ctx, c.ReadTimeout)
	}
	return ctx, func() {}
}

func (c *Cache[T]) withWriteTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if c.WriteTimeout > 0 {
		return context.WithTimeout(ctx, c.WriteTimeout)
	}
	return ctx, func() {}
}

func (c *Cache[T]) withInvalidateTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	base := context.WithoutCancel(ctx)
	timeout := c.InvalidateTimeout
	if deadline, ok := ctx.Deadline(); ok {
		if rem := time.Until(deadline); rem > 0 && (timeout <= 0 || rem < timeout) {
			timeout = rem
		}
	}
	if timeout > 0 {
		return context.WithTimeout(base, timeout)
	}
	return base, func() {}
}

func (c *Cache[T]) encodeValue(fullKey string, val T) ([]byte, error) {
	var b []byte
	var err error
	if c.keyedCodec != nil {
		b, err = c.keyedCodec.EncodeKey(fullKey, val)
	} else if c.codec != nil {
		b, err = c.codec.Encode(val)
	} else {
		b, err = JSONCodec[T]{}.Encode(val)
	}
	if err != nil {
		return nil, err
	}
	if c.MaxValueBytes > 0 && len(b) > c.MaxValueBytes {
		return nil, ErrValueTooLarge
	}
	return b, nil
}

func (c *Cache[T]) decodeRaw(ctx context.Context, rds RemoteStore, fullKey, raw string) (T, error) {
	var zero T
	data := []byte(raw)
	var val T
	var err error
	if c.keyedCodec != nil {
		val, err = c.keyedCodec.DecodeKey(fullKey, data)
	} else if c.codec != nil {
		val, err = c.codec.Decode(data)
	} else {
		val, err = JSONCodec[T]{}.Decode(data)
	}
	if err != nil {
		metrics.RecordCacheRequest(c.namespace, metrics.CacheRequestCorrupt)
		cacheLogger.Warn(ctx, "cache entry corrupt or decrypt failed, purging key",
			logger.Event("cache.read.corrupt"),
			logger.String("namespace", c.namespace),
			logger.String("key", fullKey),
			logger.Bool("decrypt_failed", errors.Is(err, ErrDecryptFailed)),
		)
		c.deleteLocalKeys(fullKey)
		if rds != nil {
			delCtx, cancel := c.withWriteTimeout(context.WithoutCancel(ctx))
			_, _ = rds.DelCtx(delCtx, fullKey)
			cancel()
		}
		return zero, err
	}
	return val, nil
}

// Get 根据指定 key 从缓存（可选 L1、优先共享 Redis、故障降级本地有界 LRU）中获取泛型数据。
// 返回值依次为：缓存值、是否命中、错误（命中负缓存哨兵时返回 zero, false, ErrNotFound）。
func (c *Cache[T]) Get(ctx context.Context, key string) (T, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	fk := c.fullKey(key)
	return c.getByFullKey(ctx, fk, "")
}

func (c *Cache[T]) getByFullKey(ctx context.Context, fk, scope string) (T, bool, error) {
	var zero T

	// 1. 若启用 L1 本地缓存且存在本地条目，优先 0 RTT 命中（不记录耗时直方图）
	if c.LocalL1TTL > 0 && c.hasLocalEntries.Load() {
		if val, hit, neg := c.readLocal(fk); hit {
			metrics.RecordCacheRequest(c.namespace, metrics.CacheRequestLocalHit)
			if neg {
				return zero, false, ErrNotFound
			}
			return val, true, nil
		}
	}

	// 2. 优先尝试从共享 Redis 读取
	if rds := c.remoteStore(); rds != nil {
		start := time.Now()
		readCtx, cancel := c.withReadTimeout(ctx)
		raw, rErr := rds.GetCtx(readCtx, fk)
		cancel()
		metrics.ObserveCacheOperation(c.namespace, metrics.CacheOperationGet, time.Since(start))

		if errors.Is(rErr, goredis.Nil) {
			raw = ""
			rErr = nil
		}
		if rErr == nil {
			if raw == "" {
				metrics.RecordCacheRequest(c.namespace, metrics.CacheRequestMiss)
				if !c.DisableLocalMemory && c.hasLocalEntries.Load() {
					c.deleteLocalKeys(fk)
				}
				return zero, false, nil
			}
			if raw == negativeSentinel {
				metrics.RecordCacheRequest(c.namespace, metrics.CacheRequestNegHit)
				if c.LocalL1TTL > 0 {
					c.writeLocal(fk, scope, zero, true, c.LocalL1TTL)
				}
				return zero, false, ErrNotFound
			}
			val, dErr := c.decodeRaw(ctx, rds, fk, raw)
			if dErr != nil {
				return zero, false, dErr
			}
			metrics.RecordCacheRequest(c.namespace, metrics.CacheRequestHit)
			if c.LocalL1TTL > 0 {
				c.writeLocal(fk, scope, val, false, c.LocalL1TTL)
			}
			return val, true, nil
		}

		metrics.RecordCacheRequest(c.namespace, metrics.CacheRequestError)
		if c.DisableLocalMemory {
			return zero, false, rErr
		}
	} else if c.DisableLocalMemory {
		return zero, false, nil
	}

	// 3. 纯内存模式或 Redis 故障降级读取本地有界 LRU
	if c.hasLocalEntries.Load() {
		if val, hit, neg := c.readLocal(fk); hit {
			if neg {
				metrics.RecordCacheRequest(c.namespace, metrics.CacheRequestNegHit)
				return zero, false, ErrNotFound
			}
			if c.remoteStore() == nil {
				metrics.RecordCacheRequest(c.namespace, metrics.CacheRequestLocalHit)
			}
			return val, true, nil
		}
	}
	if c.remoteStore() == nil {
		metrics.RecordCacheRequest(c.namespace, metrics.CacheRequestMiss)
	}
	return zero, false, nil
}

// Set 将泛型数据写入缓存（共享 Redis 可用时写入 Redis 并清理或按需更新 L1；无 Redis 时写入本地有界 LRU）。
func (c *Cache[T]) Set(ctx context.Context, key string, val T, ttl time.Duration) error {
	if ctx == nil {
		ctx = context.Background()
	}
	fk := c.fullKey(key)
	b, err := c.encodeValue(fk, val)
	if err != nil {
		return err
	}
	d := c.applyJitter(c.resolveTTL(ttl))

	if rds := c.remoteStore(); rds != nil {
		d = c.capRemoteTTLForL1(d)
		start := time.Now()
		writeCtx, cancel := c.withWriteTimeout(ctx)
		rErr := execSetPX(writeCtx, rds, fk, string(b), d)
		cancel()
		metrics.ObserveCacheOperation(c.namespace, metrics.CacheOperationSet, time.Since(start))
		if rErr != nil {
			return rErr
		}
		if c.LocalL1TTL > 0 {
			l1TTL := c.LocalL1TTL
			if d < l1TTL {
				l1TTL = d
			}
			c.writeLocal(fk, "", val, false, l1TTL)
		} else if !c.DisableLocalMemory && c.hasLocalEntries.Load() {
			c.deleteLocalKeys(fk)
		}
		return nil
	}

	if !c.DisableLocalMemory {
		c.writeLocal(fk, "", val, false, d)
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
	for _, k := range keys {
		fullKeys = append(fullKeys, c.fullKey(k))
	}
	if !c.DisableLocalMemory && c.hasLocalEntries.Load() {
		c.deleteLocalKeys(fullKeys...)
	}

	if rds := c.remoteStore(); rds != nil {
		start := time.Now()
		writeCtx, cancel := c.withWriteTimeout(ctx)
		_, rErr := rds.DelCtx(writeCtx, fullKeys...)
		cancel()
		metrics.ObserveCacheOperation(c.namespace, metrics.CacheOperationInvalidate, time.Since(start))
		if rErr != nil {
			metrics.RecordCacheInvalidation(c.namespace, metrics.CacheInvalidationModeKey, metrics.CacheInvalidationResultFailed)
			return rErr
		}
		metrics.RecordCacheInvalidation(c.namespace, metrics.CacheInvalidationModeKey, metrics.CacheInvalidationResultOK)
		return nil
	}
	metrics.RecordCacheInvalidation(c.namespace, metrics.CacheInvalidationModeKey, metrics.CacheInvalidationResultOK)
	return nil
}

// DeleteByPrefix 按前缀批量清理进程内与 Redis 缓存键。
// Deprecated: DeleteByPrefix 依赖 Redis SCAN 全库遍历，大规模场景存在延迟与 Cluster 多槽位限制；推荐使用 O(1) 版本的 InvalidateScope / InvalidateAll 替代。
func (c *Cache[T]) DeleteByPrefix(ctx context.Context, prefix string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	fullPrefix := c.fullKey(prefix)

	if !c.DisableLocalMemory && c.hasLocalEntries.Load() {
		c.mu.Lock()
		if c.local != nil {
			c.local.deleteByPrefix(fullPrefix)
			c.syncHasLocalEntriesLocked()
		}
		c.mu.Unlock()
	}

	if rds := c.remoteStore(); rds != nil {
		start := time.Now()
		defer func() {
			metrics.ObserveCacheOperation(c.namespace, metrics.CacheOperationInvalidate, time.Since(start))
		}()
		if scanner, ok := rds.(remotePrefixScanner); ok {
			var cursor uint64
			pattern := fullPrefix + "*"
			for {
				if err := ctx.Err(); err != nil {
					metrics.RecordCacheInvalidation(c.namespace, metrics.CacheInvalidationModePrefix, metrics.CacheInvalidationResultFailed)
					return err
				}
				keys, nextCursor, sErr := scanner.ScanCtx(ctx, cursor, pattern, 1000)
				if sErr != nil {
					metrics.RecordCacheInvalidation(c.namespace, metrics.CacheInvalidationModePrefix, metrics.CacheInvalidationResultFailed)
					return sErr
				}
				if len(keys) > 0 {
					if _, dErr := rds.DelCtx(ctx, keys...); dErr != nil {
						metrics.RecordCacheInvalidation(c.namespace, metrics.CacheInvalidationModePrefix, metrics.CacheInvalidationResultFailed)
						return dErr
					}
				}
				if nextCursor == 0 {
					break
				}
				cursor = nextCursor
			}
		}
		metrics.RecordCacheInvalidation(c.namespace, metrics.CacheInvalidationModePrefix, metrics.CacheInvalidationResultOK)
		return nil
	}
	metrics.RecordCacheInvalidation(c.namespace, metrics.CacheInvalidationModePrefix, metrics.CacheInvalidationResultOK)
	return nil
}

// GetOrLoad 先尝试从缓存读取 key，若未命中则通过内置 Singleflight 并发归并机制调用 loader 加载并回填缓存。
// 支持 ErrNotFound 负缓存、TTL 随机抖动、慢回填超时跳过与 MaxValueBytes BigKey 防护。
func (c *Cache[T]) GetOrLoad(ctx context.Context, key string, ttl time.Duration, loader func(ctx context.Context) (T, error)) (T, error) {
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
		// 二次检查缓存（Double-Check），避免刚完成的前序请求已写入缓存
		if val, ok, err := c.getByFullKey(runCtx, fk, ""); err == nil && ok {
			return val, nil
		} else if errors.Is(err, ErrNotFound) {
			return zero, ErrNotFound
		}

		return c.executeLoadAndBackfill(runCtx, fk, "", ttl, loader, nil)
	})
}
