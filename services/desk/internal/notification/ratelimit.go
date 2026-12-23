package notification

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-blade/pkg/logger"
	pkgredis "github.com/go-blade/pkg/redis"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
)

const (
	// DefaultEmailRateLimitPerHour 单租户单用户单事件默认每小时邮件上限。
	DefaultEmailRateLimitPerHour = 20
	// DefaultWebhookRateLimitPerMin 单租户单通道单事件默认每分钟 Webhook 上限。
	DefaultWebhookRateLimitPerMin = 60

	defaultFallbackMaxKeys = 4096
)

// slidingWindowLuaScript 基于 Redis Sorted Set 实现原子滑动窗口限流（ScriptRunCtx 优先 EVALSHA，遇 NOSCRIPT 自动 EVAL 回退）。
const slidingWindowLuaScript = `
local key = KEYS[1]
local now_ms = tonumber(ARGV[1])
local window_ms = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local member = ARGV[4]

redis.call('ZREMRANGEBYSCORE', key, '-inf', now_ms - window_ms)
local count = redis.call('ZCARD', key)
if count >= limit then
    redis.call('PEXPIRE', key, window_ms)
    return 0
end
redis.call('ZADD', key, now_ms, member)
redis.call('PEXPIRE', key, window_ms)
return 1
`

var notifSlidingWindowScript = zeroredis.NewScript(slidingWindowLuaScript)

// RateLimitPolicy 定义单个通知通道的滑动窗口限流阈值。
type RateLimitPolicy struct {
	Limit  int
	Window time.Duration
}

// DefaultRateLimitPolicies 返回默认通知频控策略（邮件 20/h，Webhook 60/m）。
func DefaultRateLimitPolicies() map[string]RateLimitPolicy {
	return map[string]RateLimitPolicy{
		ChannelEmail:   {Limit: DefaultEmailRateLimitPerHour, Window: time.Hour},
		ChannelWebhook: {Limit: DefaultWebhookRateLimitPerMin, Window: time.Minute},
	}
}

type boundedMemoryWindow struct {
	mu      sync.Mutex
	maxKeys int
	entries map[string][]int64
}

func newBoundedMemoryWindow(maxKeys int) *boundedMemoryWindow {
	if maxKeys <= 0 {
		maxKeys = defaultFallbackMaxKeys
	}
	return &boundedMemoryWindow{
		maxKeys: maxKeys,
		entries: make(map[string][]int64),
	}
}

func (m *boundedMemoryWindow) allow(key string, nowMs, windowMs int64, limit int) bool {
	cutoff := nowMs - windowMs
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.entries[key]; !exists && len(m.entries) >= m.maxKeys {
		// 先清理过期记录，仍满时淘汰最早活跃键保持内存有界。
		var oldestKey string
		var oldestTs int64
		for k, tsList := range m.entries {
			kept := tsList[:0]
			for _, ts := range tsList {
				if ts > cutoff {
					kept = append(kept, ts)
				}
			}
			if len(kept) == 0 {
				delete(m.entries, k)
				continue
			}
			m.entries[k] = kept
			if oldestKey == "" || kept[0] < oldestTs {
				oldestKey = k
				oldestTs = kept[0]
			}
		}
		if len(m.entries) >= m.maxKeys && oldestKey != "" {
			delete(m.entries, oldestKey)
		}
	}

	raw := m.entries[key]
	kept := raw[:0]
	for _, ts := range raw {
		if ts > cutoff {
			kept = append(kept, ts)
		}
	}
	if len(kept) >= limit {
		m.entries[key] = kept
		return false
	}
	kept = append(kept, nowMs)
	m.entries[key] = kept
	return true
}

// RateLimiter 提供支持 Redis 滑动窗口（EVALSHA）与无 Redis 有界内存兜底的通知频控器。
type RateLimiter struct {
	redisFn   func() (*zeroredis.Redis, error)
	nowFn     func() time.Time
	policies  map[string]RateLimitPolicy
	fallback  *boundedMemoryWindow
	memberSeq atomic.Uint64
	lastWarn  atomic.Int64
}

// RateLimiterOption 定义 RateLimiter 可选配置。
type RateLimiterOption func(*RateLimiter)

// WithRateLimitRedis 注入自定义 Redis 获取函数（便于单测接入 miniredis）。
func WithRateLimitRedis(fn func() (*zeroredis.Redis, error)) RateLimiterOption {
	return func(r *RateLimiter) {
		if fn != nil {
			r.redisFn = fn
		}
	}
}

// WithRateLimitClock 注入自定义时钟函数。
func WithRateLimitClock(fn func() time.Time) RateLimiterOption {
	return func(r *RateLimiter) {
		if fn != nil {
			r.nowFn = fn
		}
	}
}

// WithRateLimitPolicy 覆盖指定通道的频控策略。
func WithRateLimitPolicy(channel string, policy RateLimitPolicy) RateLimiterOption {
	return func(r *RateLimiter) {
		if r.policies == nil {
			r.policies = DefaultRateLimitPolicies()
		}
		r.policies[strings.ToUpper(strings.TrimSpace(channel))] = policy
	}
}

// WithRateLimitMaxFallbackKeys 设置内存兜底最大键数。
func WithRateLimitMaxFallbackKeys(maxKeys int) RateLimiterOption {
	return func(r *RateLimiter) {
		if maxKeys > 0 {
			r.fallback = newBoundedMemoryWindow(maxKeys)
		}
	}
}

// NewRateLimiter 创建默认通知频控器。
func NewRateLimiter(opts ...RateLimiterOption) *RateLimiter {
	rl := &RateLimiter{
		redisFn:  pkgredis.GetRedis,
		nowFn:    time.Now,
		policies: DefaultRateLimitPolicies(),
		fallback: newBoundedMemoryWindow(defaultFallbackMaxKeys),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(rl)
		}
	}
	return rl
}

// RateLimitKey 构造按租户 × 通道 × 目标 × 事件隔离的 Redis 滑动窗口键名。
func RateLimitKey(tenantID, channel string, targetID int64, eventCode string) string {
	return fmt.Sprintf("blade:notif:rl:%s:%s:%d:%s",
		strings.TrimSpace(tenantID),
		strings.ToUpper(strings.TrimSpace(channel)),
		targetID,
		strings.TrimSpace(eventCode),
	)
}

// Allow 判断本次通知投递是否允许通过滑动窗口频控。
// 强触达事件（mandatory=true）永不被频控抑制。
func (r *RateLimiter) Allow(ctx context.Context, tenantID, channel string, targetID int64, eventCode string) bool {
	if r == nil {
		return true
	}
	if IsMandatoryEventCode(eventCode) {
		return true
	}
	ch := strings.ToUpper(strings.TrimSpace(channel))
	policy, ok := r.policies[ch]
	if !ok || policy.Limit <= 0 || policy.Window <= 0 {
		return true
	}

	now := r.nowFn().UTC()
	nowMs := now.UnixMilli()
	windowMs := policy.Window.Milliseconds()
	if windowMs <= 0 {
		return true
	}
	key := RateLimitKey(tenantID, ch, targetID, eventCode)
	member := strconv.FormatInt(nowMs, 10) + "-" + strconv.FormatUint(r.memberSeq.Add(1), 10)

	if r.redisFn != nil {
		rds, err := r.redisFn()
		if err == nil && rds != nil {
			res, evalErr := rds.ScriptRunCtx(ctx, notifSlidingWindowScript, []string{key}, nowMs, windowMs, policy.Limit, member)
			if evalErr == nil {
				switch v := res.(type) {
				case int64:
					return v == 1
				case bool:
					return v
				case string:
					return v == "1"
				default:
					return true
				}
			}
			r.warnFallback(ctx, ch, evalErr)
		} else if err != nil {
			r.warnFallback(ctx, ch, err)
		}
	}

	return r.fallback.allow(key, nowMs, windowMs, policy.Limit)
}

func (r *RateLimiter) warnFallback(ctx context.Context, channel string, err error) {
	nowSec := time.Now().Unix()
	last := r.lastWarn.Load()
	if nowSec-last < 30 {
		return
	}
	if !r.lastWarn.CompareAndSwap(last, nowSec) {
		return
	}
	logger.Component("desk.notif.ratelimit").Warn(ctx, "redis rate limiter unavailable, using bounded memory fallback",
		logger.Event("desk.notif.ratelimit.fallback"),
		logger.String("channel", channel),
		logger.Err(err),
	)
}
