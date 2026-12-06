// Package cache 提供泛型防击穿缓存底座的单元测试。
package cache

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
)

type testUser struct {
	ID   int64  `json:"id"`
	Name string `json:"name"`
}

func TestCache_MemoryMode_GetSetDeleteExpire(t *testing.T) {
	pkgredis.SetRedis(nil)
	ctx := context.Background()

	c := NewCache[testUser](Options{
		Prefix:     "blade:test:mem:",
		DefaultTTL: 50 * time.Millisecond,
	})

	// 1. 初始未命中
	_, ok, err := c.Get(ctx, "u1")
	require.NoError(t, err)
	assert.False(t, ok)

	// 2. 写入并读取
	expected := testUser{ID: 1001, Name: "Alice"}
	require.NoError(t, c.Set(ctx, "u1", expected, 80*time.Millisecond))

	got, ok, err := c.Get(ctx, "u1")
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, expected, got)

	// 3. 等待 TTL 过期
	time.Sleep(100 * time.Millisecond)
	_, ok, err = c.Get(ctx, "u1")
	require.NoError(t, err)
	assert.False(t, ok, "expired item should not be returned")

	// 4. 删除与按前缀清理验证
	require.NoError(t, c.Set(ctx, "u2", testUser{ID: 2, Name: "Bob"}, time.Minute))
	require.NoError(t, c.Set(ctx, "group:1", testUser{ID: 3, Name: "Charlie"}, time.Minute))
	require.NoError(t, c.Set(ctx, "group:2", testUser{ID: 4, Name: "David"}, time.Minute))

	require.NoError(t, c.Delete(ctx, "u2"))
	_, ok, _ = c.Get(ctx, "u2")
	assert.False(t, ok)

	require.NoError(t, c.DeleteByPrefix(ctx, "group:"))
	_, ok1, _ := c.Get(ctx, "group:1")
	_, ok2, _ := c.Get(ctx, "group:2")
	assert.False(t, ok1)
	assert.False(t, ok2)
}

func TestCache_RedisMode_GetSetDeleteExpire(t *testing.T) {
	mr, err := miniredis.Run()
	require.NoError(t, err)
	defer mr.Close()

	rdsClient := zeroredis.MustNewRedis(zeroredis.RedisConf{
		Host: mr.Addr(),
		Type: zeroredis.NodeType,
	})
	pkgredis.SetRedis(rdsClient)
	defer pkgredis.SetRedis(nil)

	ctx := context.Background()
	writerCache := NewCache[testUser](Options{
		Prefix:     "blade:test:rds:",
		DefaultTTL: 2 * time.Second,
	})
	// 模拟跨进程读取的第二个 Cache 实例（本地内存为空，完全依赖 Redis 共享）
	readerCache := NewCache[testUser](Options{
		Prefix:     "blade:test:rds:",
		DefaultTTL: 2 * time.Second,
	})

	u := testUser{ID: 9007199254740993, Name: "RedisUser"}
	require.NoError(t, writerCache.Set(ctx, "k1", u, 2*time.Second))

	// 从 readerCache 读取，验证从 Redis 反序列化命中
	got, ok, err := readerCache.Get(ctx, "k1")
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, u, got)

	// 快进 miniredis 时间并清理本地缓存，验证 Redis TTL 过期
	mr.FastForward(3 * time.Second)
	_, ok, err = readerCache.Get(ctx, "k1")
	require.NoError(t, err)
	assert.False(t, ok)

	// 验证 Delete 同步清理 Redis
	require.NoError(t, writerCache.Set(ctx, "k2", u, time.Minute))
	require.NoError(t, writerCache.Delete(ctx, "k2"))
	_, ok, err = readerCache.Get(ctx, "k2")
	require.NoError(t, err)
	assert.False(t, ok)
}

func TestCache_GetOrLoad_Singleflight_50Concurrency(t *testing.T) {
	pkgredis.SetRedis(nil)
	ctx := context.Background()

	c := NewCache[testUser](Options{
		Prefix:     "blade:test:sf:",
		DefaultTTL: time.Minute,
	})

	var loaderCalls atomic.Int32
	const concurrency = 50

	var startWg sync.WaitGroup
	startWg.Add(1)
	var doneWg sync.WaitGroup
	doneWg.Add(concurrency)

	results := make([]testUser, concurrency)
	errs := make([]error, concurrency)

	for i := 0; i < concurrency; i++ {
		idx := i
		go func() {
			defer doneWg.Done()
			startWg.Wait()
			val, err := c.GetOrLoad(ctx, "hot_key", time.Minute, func(ctx context.Context) (testUser, error) {
				loaderCalls.Add(1)
				time.Sleep(40 * time.Millisecond)
				return testUser{ID: 8888, Name: "SingleflightUser"}, nil
			})
			results[idx] = val
			errs[idx] = err
		}()
	}

	// 同时释放 50 个并发请求
	startWg.Done()
	doneWg.Wait()

	assert.Equal(t, int32(1), loaderCalls.Load(), "50 并发请求下底层 loader 必须且只能被执行 1 次")
	for i := 0; i < concurrency; i++ {
		require.NoError(t, errs[i])
		assert.Equal(t, int64(8888), results[i].ID)
		assert.Equal(t, "SingleflightUser", results[i].Name)
	}

	// 后续再次调用 GetOrLoad 应直接命中缓存，不触发 loader
	val, err := c.GetOrLoad(ctx, "hot_key", time.Minute, func(ctx context.Context) (testUser, error) {
		loaderCalls.Add(1)
		return testUser{}, errors.New("should not be called")
	})
	require.NoError(t, err)
	assert.Equal(t, int64(8888), val.ID)
	assert.Equal(t, int32(1), loaderCalls.Load())
}

func TestCache_DisableLocalMemory_RemoteOnly(t *testing.T) {
	pkgredis.SetRedis(nil)
	mr, err := miniredis.Run()
	require.NoError(t, err)
	defer mr.Close()

	rdsClient := zeroredis.MustNewRedis(zeroredis.RedisConf{
		Host: mr.Addr(),
		Type: zeroredis.NodeType,
	})
	ctx := context.Background()

	c1 := NewCache[testUser](Options{
		Prefix:             "blade:test:nolocal:",
		DefaultTTL:         5 * time.Second,
		DisableLocalMemory: true,
		Remote:             rdsClient,
	})
	c2 := NewCache[testUser](Options{
		Prefix:             "blade:test:nolocal:",
		DefaultTTL:         5 * time.Second,
		DisableLocalMemory: true,
		Remote:             rdsClient,
	})

	u := testUser{ID: 77, Name: "Shared"}
	require.NoError(t, c1.Set(ctx, "k", u, 5*time.Second))

	// 本地内存 Map 必须始终保持为空
	c1.mu.RLock()
	require.Empty(t, c1.mem)
	c1.mu.RUnlock()

	got, ok, err := c2.Get(ctx, "k")
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, u, got)

	// 从 Redis 删除后 c1 与 c2 均不再返回旧值
	require.NoError(t, c2.Delete(ctx, "k"))
	_, ok, err = c1.Get(ctx, "k")
	require.NoError(t, err)
	require.False(t, ok)
}

func TestSingleflight_CoalesceAndCallerTimeoutIsolation(t *testing.T) {
	sf := NewSingleflight[int](time.Second)
	var calls atomic.Int32
	release := make(chan struct{})

	// 1. 首个调用方设置很短的超时并提前取消，不应打断共享回源
	shortCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(2)
	var err1, err2 error
	var val2 int

	go func() {
		defer wg.Done()
		_, err1 = sf.Do(shortCtx, "k1", func(ctx context.Context) (int, error) {
			calls.Add(1)
			select {
			case <-release:
				return 42, nil
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		})
	}()

	time.Sleep(5 * time.Millisecond)
	go func() {
		defer wg.Done()
		val2, err2 = sf.Do(context.Background(), "k1", func(ctx context.Context) (int, error) {
			calls.Add(1)
			return 99, nil
		})
	}()

	// 等待第一个调用方超时退出后放行共享回源
	time.Sleep(40 * time.Millisecond)
	close(release)
	wg.Wait()

	require.ErrorIs(t, err1, context.DeadlineExceeded)
	require.NoError(t, err2)
	require.Equal(t, 42, val2)
	require.Equal(t, int32(1), calls.Load())
}

// TestSingleflight_PanicRecovery_And_ConcurrentCancellation 验证 Singleflight 异步 goroutine Panic 恢复隔离及并发取消不阻塞后续回源。
func TestSingleflight_PanicRecovery_And_ConcurrentCancellation(t *testing.T) {
	sf := NewSingleflight[string](time.Second)

	const callers = 12
	var startWg sync.WaitGroup
	startWg.Add(1)
	var doneWg sync.WaitGroup
	doneWg.Add(callers)

	var panicRuns atomic.Int32
	errs := make([]error, callers)

	for i := 0; i < callers; i++ {
		idx := i
		go func() {
			defer doneWg.Done()
			startWg.Wait()
			_, errs[idx] = sf.Do(context.Background(), "panic-key", func(context.Context) (string, error) {
				panicRuns.Add(1)
				time.Sleep(15 * time.Millisecond)
				panic("simulated loader crash")
			})
		}()
	}

	startWg.Done()
	doneWg.Wait()

	require.Equal(t, int32(1), panicRuns.Load())
	for i := 0; i < callers; i++ {
		require.ErrorIs(t, errs[i], ErrSingleflightPanic)
	}

	// Panic 清理后同 key 必须可正常再次回源成功
	val, err := sf.Do(context.Background(), "panic-key", func(context.Context) (string, error) {
		return "recovered-ok", nil
	})
	require.NoError(t, err)
	require.Equal(t, "recovered-ok", val)
}

// TestCache_GetOrLoad_PanicAndCallerCancelIsolation 验证 Cache.GetOrLoad 复用 Singleflight 后的 Panic 恢复与单调用方取消隔离。
func TestCache_GetOrLoad_PanicAndCallerCancelIsolation(t *testing.T) {
	pkgredis.SetRedis(nil)
	c := NewCache[testUser](Options{
		Prefix:     "blade:test:sf:cancel:",
		DefaultTTL: time.Minute,
	})

	// 1. Panic 不应崩溃进程，且后续调用可恢复缓存回填
	_, panicErr := c.GetOrLoad(context.Background(), "k-panic", time.Minute, func(context.Context) (testUser, error) {
		panic("boom")
	})
	require.ErrorIs(t, panicErr, ErrSingleflightPanic)

	// 2. 一个调用方超时取消时，另一并发调用方仍能完成共享回源并写入缓存
	release := make(chan struct{})
	var calls atomic.Int32
	shortCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(2)
	var err1, err2 error
	var u2 testUser

	go func() {
		defer wg.Done()
		_, err1 = c.GetOrLoad(shortCtx, "k-cancel", time.Minute, func(ctx context.Context) (testUser, error) {
			calls.Add(1)
			select {
			case <-release:
				return testUser{ID: 707, Name: "SharedAfterCancel"}, nil
			case <-ctx.Done():
				return testUser{}, ctx.Err()
			}
		})
	}()

	time.Sleep(5 * time.Millisecond)
	go func() {
		defer wg.Done()
		u2, err2 = c.GetOrLoad(context.Background(), "k-cancel", time.Minute, func(ctx context.Context) (testUser, error) {
			calls.Add(1)
			return testUser{ID: 999, Name: "ShouldNotRun"}, nil
		})
	}()

	time.Sleep(40 * time.Millisecond)
	close(release)
	wg.Wait()

	require.ErrorIs(t, err1, context.DeadlineExceeded)
	require.NoError(t, err2)
	require.Equal(t, int64(707), u2.ID)
	require.Equal(t, int32(1), calls.Load())

	cached, ok, err := c.Get(context.Background(), "k-cancel")
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, int64(707), cached.ID)
}

type pagedScanStore struct {
	mu       sync.Mutex
	data     map[string]string
	pages    map[uint64]scanPage
	cursors  []uint64
	patterns []string
	counts   []int64
	deleted  []string
	delCalls int
}

type scanPage struct {
	keys       []string
	nextCursor uint64
	err        error
}

func (s *pagedScanStore) GetCtx(_ context.Context, key string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.data[key], nil
}

func (s *pagedScanStore) SetexCtx(_ context.Context, key, value string, _ int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.data == nil {
		s.data = make(map[string]string)
	}
	s.data[key] = value
	return nil
}

func (s *pagedScanStore) DelCtx(_ context.Context, keys ...string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.delCalls++
	s.deleted = append(s.deleted, keys...)
	for _, k := range keys {
		delete(s.data, k)
	}
	return len(keys), nil
}

func (s *pagedScanStore) ScanCtx(_ context.Context, cursor uint64, match string, count int64) ([]string, uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cursors = append(s.cursors, cursor)
	s.patterns = append(s.patterns, match)
	s.counts = append(s.counts, count)
	page, ok := s.pages[cursor]
	if !ok {
		return nil, 0, nil
	}
	return page.keys, page.nextCursor, page.err
}

// TestCache_DeleteByPrefix_MultiPageScan 验证 DeleteByPrefix 会持续消费 SCAN 游标直到 cursor == 0。
func TestCache_DeleteByPrefix_MultiPageScan(t *testing.T) {
	pkgredis.SetRedis(nil)
	ctx := context.Background()

	store := &pagedScanStore{
		pages: map[uint64]scanPage{
			0:  {keys: []string{"blade:test:scan:a1", "blade:test:scan:a2"}, nextCursor: 17},
			17: {keys: nil, nextCursor: 42}, // 中间空页也必须继续推进游标
			42: {keys: []string{"blade:test:scan:a3"}, nextCursor: 0},
		},
	}

	c := NewCache[string](Options{
		Prefix: "blade:test:scan:",
		Remote: store,
	})
	require.NoError(t, c.Set(ctx, "a1", "v1", time.Minute))
	require.NoError(t, c.Set(ctx, "other", "keep", time.Minute))

	require.NoError(t, c.DeleteByPrefix(ctx, "a"))

	assert.Equal(t, []uint64{0, 17, 42}, store.cursors)
	assert.Equal(t, []string{"blade:test:scan:a*", "blade:test:scan:a*", "blade:test:scan:a*"}, store.patterns)
	assert.Equal(t, []int64{1000, 1000, 1000}, store.counts)
	assert.Equal(t, 2, store.delCalls)
	assert.ElementsMatch(t, []string{"blade:test:scan:a1", "blade:test:scan:a2", "blade:test:scan:a3"}, store.deleted)

	_, okDeleted, err := c.Get(ctx, "a1")
	require.NoError(t, err)
	assert.False(t, okDeleted)

	valKeep, okKeep, err := c.Get(ctx, "other")
	require.NoError(t, err)
	assert.True(t, okKeep)
	assert.Equal(t, "keep", valKeep)
}

// TestCache_DeleteByPrefix_MiniredisLargeKeyset 验证在真实 miniredis 大批量键下不会漏删。
func TestCache_DeleteByPrefix_MiniredisLargeKeyset(t *testing.T) {
	mr, err := miniredis.Run()
	require.NoError(t, err)
	defer mr.Close()

	rdsClient := zeroredis.MustNewRedis(zeroredis.RedisConf{
		Host: mr.Addr(),
		Type: zeroredis.NodeType,
	})
	pkgredis.SetRedis(rdsClient)
	defer pkgredis.SetRedis(nil)

	ctx := context.Background()
	c := NewCache[int](Options{
		Prefix:             "blade:test:bulk:",
		DefaultTTL:         time.Minute,
		DisableLocalMemory: true,
	})

	const total = 1500
	for i := 0; i < total; i++ {
		require.NoError(t, c.Set(ctx, fmt.Sprintf("tenantA:%d", i), i, time.Minute))
	}
	require.NoError(t, c.Set(ctx, "tenantB:keep", 999, time.Minute))

	require.NoError(t, c.DeleteByPrefix(ctx, "tenantA:"))

	for i := 0; i < total; i++ {
		assert.False(t, mr.Exists(fmt.Sprintf("blade:test:bulk:tenantA:%d", i)), "key %d should be deleted", i)
	}
	assert.True(t, mr.Exists("blade:test:bulk:tenantB:keep"))
}

type failingRemoteStore struct {
	err error
}

func (f failingRemoteStore) GetCtx(context.Context, string) (string, error) {
	return "", f.err
}

func (f failingRemoteStore) SetexCtx(context.Context, string, string, int) error {
	return f.err
}

func (f failingRemoteStore) DelCtx(context.Context, ...string) (int, error) {
	return 0, f.err
}

// TestCache_MultiReplica_RedisMissClearsLocalAndNoDualWrite 验证共享 Redis 模式下：
// 1. Set 写 Redis 成功后不再双写本地 c.mem；
// 2. 任一副本删除 Redis 键后，另一副本读取遇到 Redis 明确 miss 时清理残留本地副本并返回未命中；
// 3. 当 Redis 返回连接错误（而非 miss）且未禁用本地缓存时仍可降级读取本地缓存。
func TestCache_MultiReplica_RedisMissClearsLocalAndNoDualWrite(t *testing.T) {
	pkgredis.SetRedis(nil)
	mr := miniredis.RunT(t)
	rdsClient := zeroredis.MustNewRedis(zeroredis.RedisConf{
		Host: mr.Addr(),
		Type: zeroredis.NodeType,
	})
	ctx := context.Background()

	replicaA := NewCache[testUser](Options{
		Prefix:     "blade:test:replica:",
		DefaultTTL: time.Minute,
		Remote:     rdsClient,
	})
	replicaB := NewCache[testUser](Options{
		Prefix:     "blade:test:replica:",
		DefaultTTL: time.Minute,
		Remote:     rdsClient,
	})

	userA := testUser{ID: 101, Name: "ReplicaUser"}
	require.NoError(t, replicaA.Set(ctx, "u1", userA, time.Minute))

	// Redis 正常时 Set 不应双写 c.mem
	replicaA.mu.RLock()
	assert.Empty(t, replicaA.mem)
	replicaA.mu.RUnlock()

	gotB, okB, err := replicaB.Get(ctx, "u1")
	require.NoError(t, err)
	assert.True(t, okB)
	assert.Equal(t, userA, gotB)

	// 注入历史残留本地脏副本，随后由 replicaB 删除共享 Redis 中的键
	fk := replicaA.fullKey("u1")
	replicaA.mu.Lock()
	replicaA.mem[fk] = memItem[testUser]{val: testUser{ID: 999, Name: "StaleLocal"}, expiresAt: time.Now().Add(time.Minute)}
	replicaA.mu.Unlock()

	require.NoError(t, replicaB.Delete(ctx, "u1"))

	// replicaA 读取时 Redis 返回 ("", nil) 明确 miss，必须清理残留 c.mem[fk] 并返回 (zero, false, nil)
	gotA, okA, err := replicaA.Get(ctx, "u1")
	require.NoError(t, err)
	assert.False(t, okA)
	assert.Zero(t, gotA)

	replicaA.mu.RLock()
	_, stillInMem := replicaA.mem[fk]
	replicaA.mu.RUnlock()
	assert.False(t, stillInMem, "explicit Redis miss must purge stale local c.mem entry")

	// 当 Redis 报错（非 miss）时，未禁用本地缓存的实例仍可回落本地 c.mem
	fallbackCache := NewCache[testUser](Options{
		Prefix:     "blade:test:fallback:",
		DefaultTTL: time.Minute,
		Remote:     failingRemoteStore{err: errors.New("redis connection refused")},
	})
	fallbackCache.mu.Lock()
	fallbackCache.mem[fallbackCache.fullKey("u2")] = memItem[testUser]{
		val:       testUser{ID: 202, Name: "LocalFallback"},
		expiresAt: time.Now().Add(time.Minute),
	}
	fallbackCache.mu.Unlock()

	gotFB, okFB, err := fallbackCache.Get(ctx, "u2")
	require.NoError(t, err)
	assert.True(t, okFB)
	assert.Equal(t, testUser{ID: 202, Name: "LocalFallback"}, gotFB)
}
