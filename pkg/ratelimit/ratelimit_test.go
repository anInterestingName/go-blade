// Package ratelimit 提供 Redis 分布式限流、进程内内存回退限流与 HTTP 429 中间件的单元测试。
package ratelimit

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/tenant"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
)

func setupMiniredis(t *testing.T) *miniredis.Miniredis {
	t.Helper()
	mr, err := miniredis.Run()
	require.NoError(t, err)

	client := zeroredis.MustNewRedis(zeroredis.RedisConf{
		Host: mr.Addr(),
		Type: zeroredis.NodeType,
	})
	pkgredis.SetRedis(client)

	t.Cleanup(func() {
		mr.Close()
		pkgredis.SetRedis(nil)
	})
	return mr
}

func TestLimiter_RedisDistributedMode(t *testing.T) {
	mr := setupMiniredis(t)
	ctx := context.Background()

	limiter := NewLimiter(Config{
		Rate:      3,
		Window:    2 * time.Second,
		KeyPrefix: "blade:ratelimit:",
	})

	// 前 3 次请求应被放行
	for i := 0; i < 3; i++ {
		allowed, err := limiter.Allow(ctx, "tenant1:/api/login:127.0.0.1")
		require.NoError(t, err)
		assert.True(t, allowed, "request %d should be allowed", i+1)
	}

	// 第 4 次请求超出阈值应返回 false
	allowed, err := limiter.Allow(ctx, "tenant1:/api/login:127.0.0.1")
	require.NoError(t, err)
	assert.False(t, allowed, "4th request should be rate limited")

	// 不同 key 互不影响
	otherAllowed, err := limiter.Allow(ctx, "tenant2:/api/login:127.0.0.1")
	require.NoError(t, err)
	assert.True(t, otherAllowed)

	// 推进 Redis 时间窗口过期后自动恢复放行
	mr.FastForward(3 * time.Second)
	recovered, err := limiter.Allow(ctx, "tenant1:/api/login:127.0.0.1")
	require.NoError(t, err)
	assert.True(t, recovered, "request should be allowed after window expiration")
}

func TestLimiter_MemoryFallbackAndConcurrency(t *testing.T) {
	// 确保全局 Redis 未初始化，走进程内内存限流回退
	pkgredis.SetRedis(nil)
	ctx := context.Background()

	limiter := NewLimiter(Config{
		Rate:   5,
		Window: 80 * time.Millisecond,
	})

	const totalRequests = 20
	var allowedCount int32
	var wg sync.WaitGroup
	wg.Add(totalRequests)

	for i := 0; i < totalRequests; i++ {
		go func() {
			defer wg.Done()
			ok, err := limiter.Allow(ctx, "mem:concurrent:user")
			if err == nil && ok {
				atomic.AddInt32(&allowedCount, 1)
			}
		}()
	}
	wg.Wait()

	assert.Equal(t, int32(5), allowedCount, "only 5 requests should pass within window")

	// 等待窗口过期后恢复放行
	time.Sleep(100 * time.Millisecond)
	ok, err := limiter.Allow(ctx, "mem:concurrent:user")
	require.NoError(t, err)
	assert.True(t, ok, "should recover after in-memory window expires")
}

func TestRateLimitMiddleware_HTTP429AndTenantIsolation(t *testing.T) {
	pkgredis.SetRedis(nil)

	limiter := NewLimiter(Config{
		Rate:   2,
		Window: time.Second,
	})

	mw := RateLimitMiddleware(limiter, nil)
	handler := tenant.TenantMiddleware(mw(func(w http.ResponseWriter, r *http.Request) {
		response.OkJson(r.Context(), w, "ok")
	}))

	// 租户 000000 连续发起 2 次请求成功
	for i := 0; i < 2; i++ {
		req := httptest.NewRequest(http.MethodGet, "/blade-auth/oauth/captcha", nil)
		req.RemoteAddr = "10.0.0.12:54321"
		req.Header.Set(tenant.HeaderTenantID, "000000")
		rec := httptest.NewRecorder()
		handler(rec, req)
		require.Equal(t, http.StatusOK, rec.Code)
	}

	// 第 3 次请求触发 429 限流拦截并返回统一 Response JSON
	reqLimited := httptest.NewRequest(http.MethodGet, "/blade-auth/oauth/captcha", nil)
	reqLimited.RemoteAddr = "10.0.0.12:54321"
	reqLimited.Header.Set(tenant.HeaderTenantID, "000000")
	recLimited := httptest.NewRecorder()
	handler(recLimited, reqLimited)

	require.Equal(t, http.StatusTooManyRequests, recLimited.Code)

	var body response.Response[any]
	err := json.Unmarshal(recLimited.Body.Bytes(), &body)
	require.NoError(t, err)
	assert.Equal(t, http.StatusTooManyRequests, body.Code)
	assert.False(t, body.Success)
	assert.Equal(t, TooManyRequestsMessage, body.Msg)

	// 另一租户 999999 不受影响
	reqOtherTenant := httptest.NewRequest(http.MethodGet, "/blade-auth/oauth/captcha", nil)
	reqOtherTenant.RemoteAddr = "10.0.0.12:54321"
	reqOtherTenant.Header.Set(tenant.HeaderTenantID, "999999")
	recOtherTenant := httptest.NewRecorder()
	handler(recOtherTenant, reqOtherTenant)
	require.Equal(t, http.StatusOK, recOtherTenant.Code)
}

func TestDynamicLimiter_HotUpdateEnableDisableAndQuota(t *testing.T) {
	pkgredis.SetRedis(nil)
	ctx := context.Background()

	// 1. 初始 Rate=0（未开启限流），连续请求均放行
	limiter := NewDynamicLimiter(Config{Rate: 0})
	for i := 0; i < 10; i++ {
		ok, err := limiter.Allow(ctx, "hot:key")
		require.NoError(t, err)
		assert.True(t, ok)
	}

	// 2. 热更新开启限流 Rate=2, Window=2s
	limiter.UpdateConfig(Config{Rate: 2, Window: 2 * time.Second})
	ok1, _ := limiter.Allow(ctx, "hot:key")
	ok2, _ := limiter.Allow(ctx, "hot:key")
	ok3, _ := limiter.Allow(ctx, "hot:key")
	assert.True(t, ok1)
	assert.True(t, ok2)
	assert.False(t, ok3)

	// 3. 热更新调高配额至 Rate=5，原本被限流的第 4 次请求立即放行
	limiter.UpdateConfig(Config{Rate: 5, Window: 2 * time.Second})
	ok4, _ := limiter.Allow(ctx, "hot:key")
	assert.True(t, ok4)

	// 4. 热更新关闭限流 Rate=0，后续无限放行
	limiter.UpdateConfig(Config{Rate: 0})
	for i := 0; i < 10; i++ {
		ok, _ := limiter.Allow(ctx, "hot:key")
		assert.True(t, ok)
	}
}

func TestLimiter_RedisErrorDegradesGracefullyAndNotFake429(t *testing.T) {
	mr := setupMiniredis(t)
	limiter := NewLimiter(Config{Rate: 2, Window: time.Second})

	// 关闭 miniredis 触发 Redis 异常，验证 Allow 降级至本地限流而非错误失败。
	mr.Close()

	mw := RateLimitMiddleware(limiter, nil)(func(w http.ResponseWriter, r *http.Request) {
		response.OkJson(r.Context(), w, "ok")
	})

	for i := 0; i < 2; i++ {
		req := httptest.NewRequest(http.MethodGet, "/test", nil)
		req.RemoteAddr = "198.51.100.9:1234"
		req.Header.Set("X-Forwarded-For", "1.2.3.4")
		rec := httptest.NewRecorder()
		mw(rec, req)
		require.Equal(t, http.StatusOK, rec.Code, "Redis 异常时应降级本地限流放行配额内请求")
	}

	// 第 3 次超出本地配额，正常触发 429；伪造 X-Forwarded-For 不应绕过同一对端 IP 限制。
	req3 := httptest.NewRequest(http.MethodGet, "/test", nil)
	req3.RemoteAddr = "198.51.100.9:1234"
	req3.Header.Set("X-Forwarded-For", "5.6.7.8")
	rec3 := httptest.NewRecorder()
	mw(rec3, req3)
	require.Equal(t, http.StatusTooManyRequests, rec3.Code)

	// 若校验函数本身返回错误，中间件应返回 HTTP 503 而非伪装为 HTTP 429。
	errMW := rateLimitMiddlewareWithCheck(func(context.Context, string) (bool, error) {
		return false, errors.New("backend broken")
	}, DefaultKeyExtractor)(func(w http.ResponseWriter, r *http.Request) {
		t.Fatal("handler should not be called on limiter error")
	})
	recErr := httptest.NewRecorder()
	errMW(recErr, httptest.NewRequest(http.MethodGet, "/test", nil))
	require.Equal(t, http.StatusServiceUnavailable, recErr.Code)
}

func TestDefaultKeyExtractorWithTrustedCIDRs_IgnoresUnvalidatedTenantHeader(t *testing.T) {
	extractor := DefaultKeyExtractorWithTrustedCIDRs("10.0.0.0/24")

	// 1. 未经中间件校验写入上下文时，伪造 Blade-Tenant-Id 头不得改变限流键中的 tenantID。
	req1 := httptest.NewRequest(http.MethodPost, "/blade-auth/oauth/token", nil)
	req1.RemoteAddr = "10.0.0.5:1234"
	req1.Header.Add("X-Forwarded-For", "198.51.100.10")
	req1.Header.Set(tenant.HeaderTenantID, "spoofed-tenant-1")

	req2 := httptest.NewRequest(http.MethodPost, "/blade-auth/oauth/token", nil)
	req2.RemoteAddr = "10.0.0.5:1234"
	req2.Header.Add("X-Forwarded-For", "198.51.100.10")
	req2.Header.Set(tenant.HeaderTenantID, "spoofed-tenant-2")

	assert.Equal(t, "000000:/blade-auth/oauth/token:198.51.100.10", extractor(req1))
	assert.Equal(t, extractor(req1), extractor(req2))

	// 2. 经上下文注入的合法租户编号应正常生效。
	reqCtx := req1.WithContext(tenant.WithTenant(req1.Context(), "100001"))
	assert.Equal(t, "100001:/blade-auth/oauth/token:198.51.100.10", extractor(reqCtx))
}

func TestLimiter_MemoryPeriodicCleanupAndEviction(t *testing.T) {
	pkgredis.SetRedis(nil)

	t.Run("periodic cleanup removes expired entries", func(t *testing.T) {
		now := time.Unix(1000, 0)
		limiter := NewLimiter(Config{Rate: 2, Window: 5 * time.Second})
		limiter.cleanupInterval = 10 * time.Second
		limiter.now = func() time.Time { return now }

		assert.True(t, limiter.allowMemory("k1"))
		assert.True(t, limiter.allowMemory("k2"))
		require.Len(t, limiter.counters, 2)

		// 推进时间超过窗口及清理周期，下次调用应清理全部过期条目后再写入新条目。
		now = now.Add(11 * time.Second)
		assert.True(t, limiter.allowMemory("k3"))
		assert.Len(t, limiter.counters, 1)
		_, hasK1 := limiter.counters["k1"]
		_, hasK2 := limiter.counters["k2"]
		_, hasK3 := limiter.counters["k3"]
		assert.False(t, hasK1)
		assert.False(t, hasK2)
		assert.True(t, hasK3)
	})

	t.Run("max entries purges expired first then evicts earliest expiring", func(t *testing.T) {
		now := time.Unix(2000, 0)
		limiter := NewLimiter(Config{Rate: 2, Window: 10 * time.Second})
		limiter.maxEntries = 3
		limiter.cleanupInterval = time.Hour // 禁掉周期清理，专注验证达到上限时的淘汰顺序
		limiter.now = func() time.Time { return now }

		// 插入 k1 (t=2010), k2 (t=2012), k3 (t=2014)
		assert.True(t, limiter.allowMemory("k1"))
		now = now.Add(2 * time.Second)
		assert.True(t, limiter.allowMemory("k2"))
		now = now.Add(2 * time.Second)
		assert.True(t, limiter.allowMemory("k3"))
		require.Len(t, limiter.counters, 3)

		// 当前未过期条目达到上限 3，插入 k4 应淘汰最早过期的 k1（t=2010）。
		now = now.Add(1 * time.Second) // t=2005，全部未过期
		assert.True(t, limiter.allowMemory("k4"))
		require.Len(t, limiter.counters, 3)
		assert.NotContains(t, limiter.counters, "k1")
		assert.Contains(t, limiter.counters, "k2")
		assert.Contains(t, limiter.counters, "k3")
		assert.Contains(t, limiter.counters, "k4")

		// 推进时间至 k2 (t=2012) 已过期、k3 (t=2014) 与 k4 (t=2015) 未过期；
		// 再插入 k5 应优先清理过期项 k2，不淘汰未过期的 k3/k4。
		now = time.Unix(2013, 0)
		assert.True(t, limiter.allowMemory("k5"))
		require.Len(t, limiter.counters, 3)
		assert.NotContains(t, limiter.counters, "k2")
		assert.Contains(t, limiter.counters, "k3")
		assert.Contains(t, limiter.counters, "k4")
		assert.Contains(t, limiter.counters, "k5")
	})

	t.Run("default max entries caps memory map at 50000", func(t *testing.T) {
		limiter := NewLimiter(Config{Rate: 1, Window: time.Minute})
		ctx := context.Background()
		for i := 0; i < defaultMaxMemoryEntries+25; i++ {
			ok, err := limiter.Allow(ctx, "key-"+time.Duration(i).String())
			require.NoError(t, err)
			require.True(t, ok)
		}
		limiter.mu.Lock()
		count := len(limiter.counters)
		heapLen := len(limiter.expiryHeap)
		limiter.mu.Unlock()
		assert.Equal(t, defaultMaxMemoryEntries, count)
		assert.Equal(t, defaultMaxMemoryEntries, heapLen)
	})
}

func BenchmarkRateLimiterAllow(b *testing.B) {
	pkgredis.SetRedis(nil)
	ctx := context.Background()

	b.Run("disabled_lockfree", func(b *testing.B) {
		limiter := NewDynamicLimiter(Config{Rate: 0, Window: time.Second})
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, _ = limiter.Allow(ctx, "000000:/api/ping:127.0.0.1")
		}
	})

	b.Run("memory_hit", func(b *testing.B) {
		limiter := NewLimiter(Config{Rate: 1_000_000, Window: time.Minute})
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, _ = limiter.Allow(ctx, "000000:/api/ping:127.0.0.1")
		}
	})
}
