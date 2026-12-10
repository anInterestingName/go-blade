// Package svc 验证登录失败内存降级存储的容量封顶、过期清理、无残留免双写与并发安全性。
package svc

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

// TestLoginFailureStore_BoundedMillionKeys 验证注入 100 万个随机 Key 时内存条目严格受限于容量上限。
func TestLoginFailureStore_BoundedMillionKeys(t *testing.T) {
	store := NewLoginFailureStore()
	now := time.Now()
	const totalKeys = 1_000_000

	for i := 0; i < totalKeys; i++ {
		key := fmt.Sprintf("blade:auth:login:fail:000000:rand_%d", i)
		if count := store.RecordFallback(key, 15*time.Minute, now); count != 1 {
			t.Fatalf("首次降级失败计数应为 1，得到 %d (i=%d)", count, i)
		}
		if i%50000 == 0 && store.len() > maxLoginFailEntries {
			t.Fatalf("内存条目数 %d 超过上限 %d", store.len(), maxLoginFailEntries)
		}
	}

	if got := store.len(); got > maxLoginFailEntries {
		t.Fatalf("注入 100 万随机 Key 后条目数 %d 超过上限 %d", got, maxLoginFailEntries)
	}
	if got := store.len(); got != maxLoginFailEntries {
		t.Fatalf("未过期满容场景条目数应稳定在上限 %d，得到 %d", maxLoginFailEntries, got)
	}

	// 验证最近写入的 Key 仍保留，最早写入的 Key 已被淘汰。
	recentKey := fmt.Sprintf("blade:auth:login:fail:000000:rand_%d", totalKeys-1)
	if entry := store.GetActive(recentKey, now); entry.Count != 1 || !entry.Fallback {
		t.Fatalf("最近写入条目应保持活跃，得到 %+v", entry)
	}
	oldestKey := "blade:auth:login:fail:000000:rand_0"
	if entry := store.GetActive(oldestKey, now); entry != (LoginFailEntry{}) {
		t.Fatalf("最早条目应已被淘汰，得到 %+v", entry)
	}
}

// TestLoginFailureStore_SweepsExpiredEntriesBeforeEviction 验证达到上限时优先清理过期条目而非淘汰活跃条目。
func TestLoginFailureStore_SweepsExpiredEntriesBeforeEviction(t *testing.T) {
	store := NewLoginFailureStore()
	base := time.Now()

	for i := 0; i < maxLoginFailEntries; i++ {
		key := fmt.Sprintf("blade:auth:login:fail:100001:user_%d", i)
		store.RecordFallback(key, 5*time.Second, base)
	}
	if got := store.len(); got != maxLoginFailEntries {
		t.Fatalf("期望填满至 %d，得到 %d", maxLoginFailEntries, got)
	}

	afterExpiry := base.Add(10 * time.Second)
	store.RecordFallback("blade:auth:login:fail:100001:fresh", time.Minute, afterExpiry)

	if got := store.len(); got != 1 {
		t.Fatalf("过期条目清扫后应仅保留 1 条新记录，得到 %d", got)
	}
	if entry := store.GetActive("blade:auth:login:fail:100001:fresh", afterExpiry); entry.Count != 1 {
		t.Fatalf("新写入记录应保留，得到 %+v", entry)
	}
}

// TestLoginFailureStore_SyncRedisNoDualWriteWithoutFallback 验证健康 Redis 且无本地降级残留时不双写本地映射。
func TestLoginFailureStore_SyncRedisNoDualWriteWithoutFallback(t *testing.T) {
	store := NewLoginFailureStore()
	now := time.Now()
	const key = "blade:auth:login:fail:000000:alice"

	for i := 1; i <= 5; i++ {
		if count := store.SyncRedisCount(key, i, time.Minute, now); count != i {
			t.Fatalf("期望返回 Redis 计数 %d，得到 %d", i, count)
		}
		if store.hasEntries.Load() || store.len() != 0 {
			t.Fatalf("无本地降级残留时 SyncRedisCount 不得双写本地内存，len=%d", store.len())
		}
	}

	// 触发一次本地降级后，恢复期 SyncRedisCount 必须合并残留计数。
	if count := store.RecordFallback(key, time.Minute, now); count != 1 {
		t.Fatalf("降级首次计数应为 1，得到 %d", count)
	}
	if count := store.SyncRedisCount(key, 1, time.Minute, now.Add(time.Second)); count != 2 {
		t.Fatalf("恢复期合并降级残留计数应为 2，得到 %d", count)
	}

	// 降级条目过期后再次 SyncRedisCount 应清理残留并直接返回 Redis 计数。
	if count := store.SyncRedisCount(key, 1, time.Minute, now.Add(2*time.Minute)); count != 1 {
		t.Fatalf("残留过期后应返回 Redis 计数 1，得到 %d", count)
	}
	if store.len() != 0 || store.hasEntries.Load() {
		t.Fatalf("过期降级条目应被清理，len=%d", store.len())
	}
}

// TestLoginFailureStore_ConcurrentBounded 验证并发降级写入、读取、同步与删除下容量与竞态安全。
func TestLoginFailureStore_ConcurrentBounded(t *testing.T) {
	store := NewLoginFailureStore()
	now := time.Now()
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Go(func() {
			for i := 0; i < 10000; i++ {
				key := fmt.Sprintf("blade:auth:login:fail:000000:g%d_%d", g, i)
				store.RecordFallback(key, time.Minute, now)
				store.SyncRedisCount(key, 2, time.Minute, now)
				_ = store.GetActive(key, now)
				if i%3 == 0 {
					store.Delete(key)
				}
			}
		})
	}
	wg.Wait()
	if got := store.len(); got > maxLoginFailEntries {
		t.Fatalf("并发写入后条目数 %d 超过上限 %d", got, maxLoginFailEntries)
	}
}
