// Package ratelimit 提供分布式 Redis Lua 与进程内并发安全双模限流器及 HTTP 429 限流中间件。
package ratelimit

import (
	"container/heap"
	"context"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-blade/pkg/httputil"
	"github.com/go-blade/pkg/logger"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
)

const (
	// DefaultRate 默认每个时间窗口允许的请求上限。
	DefaultRate = 100
	// DefaultWindow 默认限流时间窗口大小（1秒）。
	DefaultWindow = time.Second
	// DefaultKeyPrefix 限流键在 Redis 与内存中的默认统一前缀。
	DefaultKeyPrefix = "blade:ratelimit:"
	// TooManyRequestsMessage 触发限流时返回的默认中文提示语。
	TooManyRequestsMessage = "请求过于频繁，请稍后再试"

	defaultMaxMemoryEntries      = 50000
	defaultMemoryCleanupInterval = time.Minute
	defaultPeriodicCleanupLimit  = 64
)

// rateLimitLuaScript 基于 Redis 的原子固定窗口计数限流脚本（毫秒级过期）。
// KEYS[1]: 限流键名
// ARGV[1]: 允许的最大请求次数 Rate
// ARGV[2]: 窗口毫秒数 WindowMs
// 返回值：1 表示允许放行，0 表示超出阈值被限流。
const rateLimitLuaScript = `
local current = redis.call("INCR", KEYS[1])
if current == 1 then
    redis.call("PEXPIRE", KEYS[1], tonumber(ARGV[2]))
else
    local ttl = redis.call("PTTL", KEYS[1])
    if ttl < 0 then
        redis.call("PEXPIRE", KEYS[1], tonumber(ARGV[2]))
    end
end
if current > tonumber(ARGV[1]) then
    return 0
end
return 1
`

var rateLimitScript = zeroredis.NewScript(rateLimitLuaScript)

// Config 限流器配置结构体。
type Config struct {
	// Rate 每个时间窗口内允许的最大请求数（默认 100）。
	Rate int `json:"rate,optional"`
	// Window 限流统计时间窗口长度（默认 1s）。
	Window time.Duration `json:"window,optional"`
	// KeyPrefix 限流键名前缀（默认 "blade:ratelimit:"）。
	KeyPrefix string `json:"keyPrefix,optional"`
}

// applyDefaults 补全 Config 的零值默认项。
func (c *Config) applyDefaults() {
	if c.Rate <= 0 {
		c.Rate = DefaultRate
	}
	if c.Window <= 0 {
		c.Window = DefaultWindow
	}
	if strings.TrimSpace(c.KeyPrefix) == "" {
		c.KeyPrefix = DefaultKeyPrefix
	}
}

type windowCounter struct {
	key      string
	count    int
	expireAt time.Time
	index    int
}

type expiryMinHeap []*windowCounter

func (h expiryMinHeap) Len() int { return len(h) }

func (h expiryMinHeap) Less(i, j int) bool {
	return h[i].expireAt.Before(h[j].expireAt)
}

func (h expiryMinHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}

func (h *expiryMinHeap) Push(x any) {
	item := x.(*windowCounter)
	item.index = len(*h)
	*h = append(*h, item)
}

func (h *expiryMinHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	item.index = -1
	*h = old[:n-1]
	return item
}

type limiterConfigSnapshot struct {
	cfg      Config
	disabled bool
}

// Limiter 支持分布式 Redis Lua 脚本与进程内内存回退的双模限流器，支持运行时并发安全热更新配置。
type Limiter struct {
	mu              sync.Mutex
	cfg             Config
	disabled        bool
	configSnap      atomic.Pointer[limiterConfigSnapshot]
	counters        map[string]*windowCounter
	expiryHeap      expiryMinHeap
	lastCleanup     time.Time
	maxEntries      int
	cleanupInterval time.Duration
	now             func() time.Time
}

func (l *Limiter) storeSnapshotLocked() {
	l.configSnap.Store(&limiterConfigSnapshot{
		cfg:      l.cfg,
		disabled: l.disabled,
	})
}

func (l *Limiter) snapshot() limiterConfigSnapshot {
	if snap := l.configSnap.Load(); snap != nil {
		return *snap
	}
	l.mu.Lock()
	snap := limiterConfigSnapshot{
		cfg:      l.cfg,
		disabled: l.disabled,
	}
	l.configSnap.Store(&snap)
	l.mu.Unlock()
	return snap
}

// NewLimiter 根据指定配置构造并返回一个双模限流器实例。
func NewLimiter(cfg Config) *Limiter {
	cfg.applyDefaults()
	l := &Limiter{
		cfg:      cfg,
		counters: make(map[string]*windowCounter),
	}
	l.storeSnapshotLocked()
	return l
}

// NewDynamicLimiter 构造支持运行时动态启停的双模限流器：
// 当初始 cfg.Rate <= 0 时默认处于未启用（直接放行）状态，后续可通过 UpdateConfig 动态开启或调整配额。
func NewDynamicLimiter(cfg Config) *Limiter {
	disabled := cfg.Rate <= 0
	normalized := cfg
	normalized.applyDefaults()
	if disabled {
		normalized.Rate = 0
	}
	l := &Limiter{
		cfg:      normalized,
		disabled: disabled,
		counters: make(map[string]*windowCounter),
	}
	l.storeSnapshotLocked()
	return l
}

// UpdateConfig 在运行时并发安全地热更新限流器的速率、窗口与键前缀。
// 当传入 newCfg.Rate <= 0 时自动禁用限流（直接放行所有请求）；当 newCfg.Rate > 0 时立即按新配额生效并重置本地过期的计数窗口。
func (l *Limiter) UpdateConfig(newCfg Config) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()

	if newCfg.Rate <= 0 {
		l.disabled = true
		l.cfg.Rate = 0
		if newCfg.Window > 0 {
			l.cfg.Window = newCfg.Window
		}
		if strings.TrimSpace(newCfg.KeyPrefix) != "" {
			l.cfg.KeyPrefix = strings.TrimSpace(newCfg.KeyPrefix)
		}
		l.counters = make(map[string]*windowCounter)
		l.expiryHeap = nil
		l.lastCleanup = time.Time{}
		l.storeSnapshotLocked()
		return
	}

	newCfg.applyDefaults()
	windowChanged := l.cfg.Window != newCfg.Window || l.cfg.KeyPrefix != newCfg.KeyPrefix
	l.disabled = false
	l.cfg = newCfg
	if windowChanged {
		l.counters = make(map[string]*windowCounter)
		l.expiryHeap = nil
		l.lastCleanup = time.Time{}
	}
	l.storeSnapshotLocked()
}

// Config 返回当前限流器生效的配置副本。
func (l *Limiter) Config() Config {
	if l == nil {
		cfg := Config{}
		cfg.applyDefaults()
		return cfg
	}
	return l.snapshot().cfg
}

// Allow 判断指定业务键 key 在当前窗口内是否允许放行。
// 当全局 pkg/redis 已初始化时使用 Redis Lua 脚本执行原子计数窗口限流；
// 当 Redis 未初始化时自动回退至进程内并发安全计数器，确保单机或测试环境零外部依赖即可精确限流。
func (l *Limiter) Allow(ctx context.Context, key string) (bool, error) {
	if l == nil {
		l = NewLimiter(Config{})
	}
	if ctx == nil {
		ctx = context.Background()
	}

	snap := l.snapshot()
	disabled := snap.disabled
	cfg := snap.cfg

	if disabled || cfg.Rate <= 0 {
		return true, nil
	}

	fullKey := buildKeyWithPrefix(cfg.KeyPrefix, key)
	windowMs := cfg.Window.Milliseconds()
	if windowMs <= 0 {
		windowMs = 1
	}

	if r, err := pkgredis.GetRedis(); err == nil && r != nil {
		res, evalErr := r.ScriptRunCtx(
			ctx,
			rateLimitScript,
			[]string{fullKey},
			strconv.Itoa(cfg.Rate),
			strconv.FormatInt(windowMs, 10),
		)
		if evalErr != nil {
			logger.Component("ratelimit").Warn(ctx, "redis eval failed, falling back to in-memory limiter",
				logger.Event("ratelimit.redis.fallback"),
				logger.String("key", fullKey),
				logger.Err(evalErr),
			)
			return l.allowMemory(fullKey), nil
		}
		if code, ok := res.(int64); ok {
			return code == 1, nil
		}
		return false, nil
	}

	return l.allowMemory(fullKey), nil
}

func buildKeyWithPrefix(prefix, key string) string {
	clean := strings.TrimSpace(key)
	if clean == "" {
		clean = "default"
	}
	if prefix == "" {
		prefix = DefaultKeyPrefix
	}
	if strings.HasPrefix(clean, prefix) {
		return clean
	}
	return prefix + clean
}

func (l *Limiter) nowLocked() time.Time {
	if l.now != nil {
		return l.now()
	}
	return time.Now()
}

func (l *Limiter) maxMemoryEntriesLocked() int {
	if l.maxEntries > 0 {
		return l.maxEntries
	}
	return defaultMaxMemoryEntries
}

func (l *Limiter) memoryCleanupIntervalLocked() time.Duration {
	if l.cleanupInterval > 0 {
		return l.cleanupInterval
	}
	interval := defaultMemoryCleanupInterval
	if l.cfg.Window > 0 && l.cfg.Window < interval {
		interval = l.cfg.Window
	}
	if interval < time.Second {
		interval = time.Second
	}
	return interval
}

func (l *Limiter) purgeExpiredLocked(now time.Time, maxPop int) {
	popped := 0
	for len(l.expiryHeap) > 0 && !now.Before(l.expiryHeap[0].expireAt) {
		expired := heap.Pop(&l.expiryHeap).(*windowCounter)
		delete(l.counters, expired.key)
		popped++
		if maxPop > 0 && popped >= maxPop {
			break
		}
	}
	l.lastCleanup = now
}

func (l *Limiter) allowMemory(fullKey string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.disabled || l.cfg.Rate <= 0 {
		return true
	}

	now := l.nowLocked()
	if l.counters == nil {
		l.counters = make(map[string]*windowCounter)
	}

	cleanupInterval := l.memoryCleanupIntervalLocked()
	if l.lastCleanup.IsZero() {
		l.lastCleanup = now
	} else if now.Sub(l.lastCleanup) >= cleanupInterval {
		l.purgeExpiredLocked(now, defaultPeriodicCleanupLimit)
	}

	if entry, exists := l.counters[fullKey]; exists {
		if now.Before(entry.expireAt) {
			entry.count++
			return entry.count <= l.cfg.Rate
		}
		entry.count = 1
		entry.expireAt = now.Add(l.cfg.Window)
		heap.Fix(&l.expiryHeap, entry.index)
		return l.cfg.Rate >= 1
	}

	maxEntries := l.maxMemoryEntriesLocked()
	if len(l.counters) >= maxEntries {
		l.purgeExpiredLocked(now, 0)
		for len(l.counters) >= maxEntries && len(l.expiryHeap) > 0 {
			oldest := heap.Pop(&l.expiryHeap).(*windowCounter)
			delete(l.counters, oldest.key)
		}
	}

	entry := &windowCounter{
		key:      fullKey,
		count:    1,
		expireAt: now.Add(l.cfg.Window),
	}
	l.counters[fullKey] = entry
	heap.Push(&l.expiryHeap, entry)
	return l.cfg.Rate >= 1
}

// DefaultKeyExtractor 默认的 HTTP 请求限流维度提取函数：
// 提取格式为 "<tenantID>:<path>:<clientIP>"（未配置可信代理时不采信 X-Forwarded-For）。
func DefaultKeyExtractor(r *http.Request) string {
	return DefaultKeyExtractorWithTrustedCIDRs()(r)
}

// DefaultKeyExtractorWithTrustedCIDRs 构造结合可信代理 CIDR 的限流维度提取函数。
func DefaultKeyExtractorWithTrustedCIDRs(trustedCIDRs ...string) func(r *http.Request) string {
	trustedNets := httputil.ParseTrustedCIDRs(trustedCIDRs)
	return func(r *http.Request) string {
		if r == nil {
			return tenant.DefaultTenantID + "::unknown"
		}
		ctx := r.Context()
		tenantID := tenant.FromTenant(ctx)
		clientIP, hasClientIP := httputil.ClientIPFromContext(ctx)
		if !hasClientIP {
			clientIP = httputil.ExtractClientIPWithNets(r, trustedNets)
		}
		if clientIP == "" {
			clientIP = "unknown"
		}
		path := ""
		if r.URL != nil {
			path = r.URL.Path
		}
		return tenantID + ":" + path + ":" + clientIP
	}
}

// RateLimitMiddleware 构造 HTTP 限流保护中间件。
// 当 keyExtractor 为 nil 时默认按 "租户 + 路由路径 + 客户端 IP" 维度限流；
// 当超出窗口限流阈值时返回 HTTP 429 TooManyRequests；当限流器发生内部检查错误时记录日志并返回 HTTP 503 而非伪装为 429。
func RateLimitMiddleware(limiter *Limiter, keyExtractor func(r *http.Request) string) func(http.HandlerFunc) http.HandlerFunc {
	if limiter == nil {
		limiter = NewLimiter(Config{})
	}
	if keyExtractor == nil {
		keyExtractor = DefaultKeyExtractor
	}

	return rateLimitMiddlewareWithCheck(limiter.Allow, keyExtractor)
}

func rateLimitMiddlewareWithCheck(allow func(context.Context, string) (bool, error), keyExtractor func(r *http.Request) string) func(http.HandlerFunc) http.HandlerFunc {
	return func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			key := keyExtractor(r)
			allowed, err := allow(r.Context(), key)
			if err != nil {
				logger.Component("ratelimit").Error(r.Context(), "rate limiter check failed",
					logger.Event("ratelimit.check.failed"),
					logger.String("key", key),
					logger.Err(err),
				)
				response.FailJsonWithStatus(
					r.Context(),
					w,
					http.StatusServiceUnavailable,
					xerr.ServiceUnavailable,
					xerr.MapErrMsgCtx(r.Context(), xerr.ServiceUnavailable),
				)
				return
			}
			if !allowed {
				response.FailJsonWithStatus(
					r.Context(),
					w,
					http.StatusTooManyRequests,
					http.StatusTooManyRequests,
					TooManyRequestsMessage,
				)
				return
			}
			next(w, r)
		}
	}
}
