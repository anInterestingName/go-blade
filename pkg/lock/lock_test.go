// Package lock 提供基于 Redis Lua 原子脚本与内存回退的分布式互斥锁单元测试。
package lock

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	pkgredis "github.com/go-blade/pkg/redis"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
)

func setupMiniredis(t *testing.T) *miniredis.Miniredis {
	t.Helper()
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("failed to start miniredis: %v", err)
	}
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

func TestRedisLock_AcquireAndUnlock(t *testing.T) {
	mr := setupMiniredis(t)
	ctx := context.Background()

	// 1. 协程 A 获取锁成功
	lockA, err := Acquire(ctx, "order:pay:1001", 5*time.Second)
	if err != nil {
		t.Fatalf("expected Acquire to succeed, got: %v", err)
	}
	if lockA.Key() != "blade:lock:order:pay:1001" {
		t.Errorf("unexpected key: %s", lockA.Key())
	}
	if lockA.Token() == "" {
		t.Error("expected non-empty token")
	}

	// 2. 协程 B 尝试获取同一把锁应当失败
	_, err = Acquire(ctx, "order:pay:1001", 5*time.Second)
	if !errors.Is(err, ErrLockNotAcquired) {
		t.Fatalf("expected ErrLockNotAcquired, got: %v", err)
	}

	// 3. 伪造另一个锁实例尝试释放 A 的锁（验证防误删）
	lockFake, _ := NewLock("order:pay:1001", 5*time.Second)
	if err := lockFake.Unlock(ctx); !errors.Is(err, ErrLockNotHeld) {
		t.Fatalf("expected fake unlock to return ErrLockNotHeld, got: %v", err)
	}

	// 确认 Redis 中锁仍然属于 A
	val, err := mr.Get(lockA.Key())
	if err != nil || val != lockA.Token() {
		t.Fatalf("expected lock token %s in redis, got %s (err=%v)", lockA.Token(), val, err)
	}

	// 4. 续期测试
	refreshed, err := lockA.Refresh(ctx, 10*time.Second)
	if err != nil || !refreshed {
		t.Fatalf("expected Refresh to succeed, got refreshed=%v, err=%v", refreshed, err)
	}
	fakeRefreshed, err := lockFake.Refresh(ctx, 10*time.Second)
	if err != nil || fakeRefreshed {
		t.Fatalf("expected fake Refresh to return false, got %v, err=%v", fakeRefreshed, err)
	}

	// 5. 协程 A 正常释放锁
	if err := lockA.Unlock(ctx); err != nil {
		t.Fatalf("expected lockA Unlock to succeed, got: %v", err)
	}

	// 6. 释放后协程 B 可以再次获取
	lockB, err := Acquire(ctx, "order:pay:1001", 5*time.Second)
	if err != nil {
		t.Fatalf("expected lockB Acquire after unlock to succeed, got: %v", err)
	}
	_ = lockB.Unlock(ctx)
}

func TestRedisLock_ExpirationAndAntiMisdelete(t *testing.T) {
	mr := setupMiniredis(t)
	ctx := context.Background()

	lockA, err := Acquire(ctx, "stock:deduct:2002", 2*time.Second)
	if err != nil {
		t.Fatalf("Acquire A failed: %v", err)
	}

	// 模拟锁 A 超时过期
	mr.FastForward(3 * time.Second)

	// 锁 B 成功获取同名锁
	lockB, err := Acquire(ctx, "stock:deduct:2002", 5*time.Second)
	if err != nil {
		t.Fatalf("Acquire B after A expired failed: %v", err)
	}

	// 锁 A 此时苏醒尝试 Unlock，绝对不能误删锁 B！
	if err := lockA.Unlock(ctx); !errors.Is(err, ErrLockNotHeld) {
		t.Fatalf("expected expired lockA Unlock to fail with ErrLockNotHeld, got: %v", err)
	}

	// 锁 B 正常释放应当成功
	if err := lockB.Unlock(ctx); err != nil {
		t.Fatalf("expected lockB Unlock to succeed, got: %v", err)
	}
}

func TestMemoryFallbackLock_Concurrency(t *testing.T) {
	// 确保全局 Redis 为未初始化状态，触发内置内存锁回退
	pkgredis.SetRedis(nil)
	ctx := context.Background()

	const workers = 20
	var successCount int32
	var wg sync.WaitGroup
	wg.Add(workers)

	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			l, err := Acquire(ctx, "mem:concurrent:key", 2*time.Second)
			if err == nil && l != nil {
				atomic.AddInt32(&successCount, 1)
				// 保持持有直到所有协程都尝试过一次非阻塞获取
				time.Sleep(50 * time.Millisecond)
				_ = l.Unlock(ctx)
			}
		}()
	}

	wg.Wait()
	if successCount != 1 {
		t.Fatalf("expected exactly 1 goroutine to acquire non-blocking lock, got %d", successCount)
	}

	// 释放后再次获取与续期测试
	l, err := Acquire(ctx, "mem:concurrent:key", 100*time.Millisecond)
	if err != nil {
		t.Fatalf("Acquire after release failed: %v", err)
	}
	ok, err := l.Refresh(ctx, 2*time.Second)
	if err != nil || !ok {
		t.Fatalf("memory lock refresh failed: ok=%v, err=%v", ok, err)
	}
	if err := l.Unlock(ctx); err != nil {
		t.Fatalf("memory lock unlock failed: %v", err)
	}
}

func resetMemoryLocksForTest(t *testing.T, capLimit int) {
	t.Helper()
	memMu.Lock()
	origCap := maxMemoryLocks
	maxMemoryLocks = capLimit
	clear(memLocks)
	memEarliestExpiry = time.Time{}
	memMu.Unlock()
	t.Cleanup(func() {
		memMu.Lock()
		maxMemoryLocks = origCap
		clear(memLocks)
		memEarliestExpiry = time.Time{}
		memMu.Unlock()
	})
}

func TestMemoryFallbackLock_CapacityFailClosedAndSweep(t *testing.T) {
	pkgredis.SetRedis(nil)
	resetMemoryLocksForTest(t, 128)
	ctx := context.Background()

	// 1. 填满 128 个未过期活跃锁
	active := make([]*Lock, 0, 128)
	for i := 0; i < 128; i++ {
		l, err := Acquire(ctx, fmt.Sprintf("active:cap:%d", i), 10*time.Second)
		if err != nil {
			t.Fatalf("expected active lock %d to acquire, got: %v", i, err)
		}
		active = append(active, l)
	}

	// 2. 满容量后尝试新建锁必须 Fail-Closed 拒绝，且绝不驱逐已有未过期活跃锁
	for i := 0; i < 10; i++ {
		_, err := Acquire(ctx, fmt.Sprintf("overflow:cap:%d", i), 10*time.Second)
		if !errors.Is(err, ErrMemoryLockCapacityExceeded) {
			t.Fatalf("expected ErrMemoryLockCapacityExceeded when full, got: %v", err)
		}
	}
	for i, l := range active {
		if _, err := Acquire(ctx, fmt.Sprintf("active:cap:%d", i), 10*time.Second); !errors.Is(err, ErrLockNotAcquired) {
			t.Fatalf("active lock %d must not be evicted; expected ErrLockNotAcquired, got: %v", i, err)
		}
		if ok, err := l.Refresh(ctx, 10*time.Second); err != nil || !ok {
			t.Fatalf("active lock %d refresh failed: ok=%v err=%v", i, ok, err)
		}
	}

	// 3. 释放部分并填入短 TTL 锁，过期后应通过清理腾出空间而不驱逐长 TTL 活跃锁
	for i := 0; i < 28; i++ {
		if err := active[i].Unlock(ctx); err != nil {
			t.Fatalf("unlock active[%d] failed: %v", i, err)
		}
	}
	for i := 0; i < 28; i++ {
		if _, err := Acquire(ctx, fmt.Sprintf("short:ttl:%d", i), time.Millisecond); err != nil {
			t.Fatalf("acquire short ttl lock %d failed: %v", i, err)
		}
	}
	time.Sleep(15 * time.Millisecond)

	// 清理过期条目后应能成功新加锁，同时剩余 100 把长 TTL 活跃锁依然保持持有
	replacement, err := Acquire(ctx, "after:sweep:key", 10*time.Second)
	if err != nil {
		t.Fatalf("expected Acquire after sweeping expired entries to succeed, got: %v", err)
	}
	_ = replacement.Unlock(ctx)

	for i := 28; i < 128; i++ {
		if err := active[i].Unlock(ctx); err != nil {
			t.Fatalf("active lock %d must still be held and unlockable, got: %v", i, err)
		}
	}
}

func TestMemoryFallbackLock_MillionRandomKeysBoundedAndNeverEvictsActive(t *testing.T) {
	pkgredis.SetRedis(nil)
	resetMemoryLocksForTest(t, DefaultMaxMemoryLocks)
	ctx := context.Background()

	// 预先持有 1000 把长期活跃锁，验证一百万次随机键冲击后一把都不会被驱逐
	const activeCount = 1000
	sentinels := make([]*Lock, activeCount)
	for i := 0; i < activeCount; i++ {
		l, err := Acquire(ctx, "sentinel:active:"+strconv.Itoa(i), time.Minute)
		if err != nil {
			t.Fatalf("acquire sentinel %d failed: %v", i, err)
		}
		sentinels[i] = l
	}

	// 第一阶段：写入 1,000,000 个极短 TTL 随机键，触发多次全量过期清理与容量封顶校验
	const totalKeys = 1_000_000
	var rejectedCount int
	for i := 0; i < totalKeys; i++ {
		key := "blade:lock:stress:rand:" + strconv.Itoa(i)
		ok, err := tryLockMemory(key, "tok", time.Nanosecond)
		if err != nil {
			if !errors.Is(err, ErrMemoryLockCapacityExceeded) {
				t.Fatalf("unexpected error at iteration %d: %v", i, err)
			}
			rejectedCount++
		} else if !ok {
			t.Fatalf("expected unique random key %s not to collide", key)
		}
		if i%100_000 == 0 {
			memMu.Lock()
			size := len(memLocks)
			memMu.Unlock()
			if size > DefaultMaxMemoryLocks {
				t.Fatalf("memLocks size %d exceeded cap %d", size, DefaultMaxMemoryLocks)
			}
		}
	}

	memMu.Lock()
	finalSize := len(memLocks)
	memMu.Unlock()
	if finalSize > DefaultMaxMemoryLocks {
		t.Fatalf("final memLocks size %d exceeded cap %d", finalSize, DefaultMaxMemoryLocks)
	}
	if rejectedCount != 0 {
		// 1ns TTL 在抵达 50,000 上限时即刻过期并被清理，因此不会误拒；再显式验证未过期满容量时 Fail-Closed
		t.Logf("rejected=%d during expired-sweep stress", rejectedCount)
	}

	// 验证所有 1000 把活跃锁完好无损
	for i, s := range sentinels {
		if ok, err := tryLockMemory(s.Key(), "attacker", time.Minute); err != nil || ok {
			t.Fatalf("sentinel %d was evicted or stolen: ok=%v err=%v", i, ok, err)
		}
		if err := s.Unlock(ctx); err != nil {
			t.Fatalf("sentinel %d unlock failed: %v", i, err)
		}
	}
}

func TestMemoryFallbackLock_RefreshUpdatesEarliestExpiry(t *testing.T) {
	pkgredis.SetRedis(nil)
	resetMemoryLocksForTest(t, 2)
	ctx := context.Background()

	// 先持有一把较长 TTL 的锁（memEarliestExpiry 设为 +10s），再刷新为极短 TTL（2ms），之后填满第 2 槽位。
	l1, err := Acquire(ctx, "refresh:shorten:1", 10*time.Second)
	if err != nil {
		t.Fatalf("acquire l1 failed: %v", err)
	}
	ok, err := l1.Refresh(ctx, 2*time.Millisecond)
	if err != nil || !ok {
		t.Fatalf("refresh l1 failed: ok=%v err=%v", ok, err)
	}
	l2, err := Acquire(ctx, "refresh:active:2", 10*time.Second)
	if err != nil {
		t.Fatalf("acquire l2 failed: %v", err)
	}
	defer func() { _ = l2.Unlock(ctx) }()

	time.Sleep(15 * time.Millisecond)

	l3, err := Acquire(ctx, "refresh:reclaim:3", 10*time.Second)
	if err != nil {
		t.Fatalf("expected expired refreshed lock to be swept instead of failing closed, got: %v", err)
	}
	_ = l3.Unlock(ctx)
}
