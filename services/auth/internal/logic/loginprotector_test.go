// Package logic_test 通过公开接口验证登录失败锁定、故障回退与租户隔离。
package logic_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/go-blade/services/auth/internal/logic"
	"github.com/go-blade/services/auth/internal/svc"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
)

// TestLoginProtector_RedisFailureKeepsAccountLocked 验证 Redis 断连期间内存锁定仍然生效。
func TestLoginProtector_RedisFailureKeepsAccountLocked(t *testing.T) {
	mr := miniredis.RunT(t)
	pkgredis.SetRedis(zeroredis.MustNewRedis(zeroredis.RedisConf{Host: mr.Addr(), Type: zeroredis.NodeType}))
	t.Cleanup(func() { pkgredis.SetRedis(nil) })
	p := logic.NewLoginProtector(2, time.Minute)
	ctx := context.Background()
	mr.SetError("ERR simulated Redis outage")
	for i := 0; i < 2; i++ {
		p.RecordFailure(ctx, "100001", "alice")
	}
	if !p.IsLocked(ctx, "100001", "alice") {
		t.Fatal("Redis 故障后达到阈值的账号必须保持锁定")
	}
}

// TestLoginProtector_LockSurvivesRedisOutageAndRecovery 验证健康态不双写本地、故障切换本地锁定及恢复期残留合并与清零。
func TestLoginProtector_LockSurvivesRedisOutageAndRecovery(t *testing.T) {
	mr := miniredis.RunT(t)
	pkgredis.SetRedis(zeroredis.MustNewRedis(zeroredis.RedisConf{Host: mr.Addr(), Type: zeroredis.NodeType}))
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	store := svc.NewLoginFailureStore()
	p := logic.NewLoginProtectorWithPolicy(func(context.Context, string) logic.LoginSecurityPolicy {
		return logic.LoginSecurityPolicy{MaxAttempts: 2, LockDuration: time.Minute}
	}, store)
	ctx := context.Background()
	const failKey = "blade:auth:login:fail:100001:alice"

	// (a) Redis 健康且无本地降级残留时，不得双写本地内存。
	if count, locked := p.RecordFailure(ctx, "100001", "alice"); count != 1 || locked {
		t.Fatalf("健康 Redis 首次失败应返回 1/false，得到 %d/%v", count, locked)
	}
	if active := store.GetActive(failKey, time.Now()); active != (svc.LoginFailEntry{}) {
		t.Fatalf("健康 Redis 失败不得写入本地 LoginFailureStore，得到 %+v", active)
	}

	// (b) Redis 故障期间本地降级计数达到阈值后触发锁定。
	mr.SetError("ERR simulated Redis outage")
	if count, locked := p.RecordFailure(ctx, "100001", "alice"); count != 1 || locked {
		t.Fatalf("降级首次失败应返回 1/false，得到 %d/%v", count, locked)
	}
	if count, locked := p.RecordFailure(ctx, "100001", "alice"); count != 2 || !locked {
		t.Fatalf("降级第 2 次失败应达到阈值并锁定，得到 %d/%v", count, locked)
	}
	if !p.IsLocked(ctx, "100001", "alice") {
		t.Fatal("Redis 故障后达到阈值的账号必须保持锁定")
	}

	// (c) Redis 恢复后仍保留降级期触发的锁定，且后续失败合并残留计数。
	mr.SetError("")
	if !p.IsLocked(ctx, "100001", "alice") {
		t.Fatal("Redis 恢复后不得绕过降级期间触发的锁定")
	}
	if count, locked := p.RecordFailure(ctx, "100001", "alice"); count < 3 || !locked {
		t.Fatalf("Redis 恢复后应合并本地降级残留计数，得到 %d/%v", count, locked)
	}

	// (d) ClearFailures 同时清理 Redis 与本地锁定记录。
	p.ClearFailures(ctx, "100001", "alice")
	if p.IsLocked(ctx, "100001", "alice") {
		t.Fatal("清零后应解除 Redis 与内存锁定")
	}
	if active := store.GetActive(failKey, time.Now()); active != (svc.LoginFailEntry{}) {
		t.Fatalf("清零后本地 LoginFailureStore 必须为空，得到 %+v", active)
	}
}

// TestLoginProtector_TenantIsolationClearAndExpiry 验证双模锁定的租户隔离、清零与到期恢复。
func TestLoginProtector_TenantIsolationClearAndExpiry(t *testing.T) {
	for _, redisMode := range []bool{false, true} {
		t.Run(map[bool]string{false: "memory", true: "redis"}[redisMode], func(t *testing.T) {
			pkgredis.SetRedis(nil)
			t.Cleanup(func() { pkgredis.SetRedis(nil) })
			var mr *miniredis.Miniredis
			duration := 20 * time.Millisecond
			if redisMode {
				mr = miniredis.RunT(t)
				pkgredis.SetRedis(zeroredis.MustNewRedis(zeroredis.RedisConf{Host: mr.Addr(), Type: zeroredis.NodeType}))
				duration = time.Minute
			}
			p := logic.NewLoginProtector(2, duration)
			ctx := context.Background()
			if count, locked := p.RecordFailure(ctx, "100001", "alice"); count != 1 || locked {
				t.Fatalf("首次失败应为 1 次且未锁定，得到 %d/%v", count, locked)
			}
			p.RecordFailure(ctx, "100001", "alice")
			if !p.IsLocked(ctx, "100001", " ALICE ") || p.IsLocked(ctx, "100002", "alice") {
				t.Fatal("账号规范化应共享计数，不同租户必须隔离")
			}
			p.ClearFailures(ctx, "100001", "alice")
			if p.IsLocked(ctx, "100001", "alice") {
				t.Fatal("成功验证后必须清零")
			}
			p.RecordFailure(ctx, "100001", "alice")
			p.RecordFailure(ctx, "100001", "alice")
			if redisMode {
				mr.FastForward(2 * time.Minute)
			} else {
				time.Sleep(2 * duration)
			}
			if p.IsLocked(ctx, "100001", "alice") {
				t.Fatal("锁定窗口到期后必须允许重新登录")
			}
		})
	}
}

// TestLoginProtector_ConcurrentFailures 验证并发记录不会丢失失败次数。
func TestLoginProtector_ConcurrentFailures(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })
	p := logic.NewLoginProtector(32, time.Minute)
	var workers sync.WaitGroup
	for i := 0; i < 32; i++ {
		workers.Go(func() { p.RecordFailure(context.Background(), "100001", "alice") })
	}
	workers.Wait()
	if !p.IsLocked(context.Background(), "100001", "alice") {
		t.Fatal("并发记录不得丢失失败次数")
	}
}

// TestLoginProtector_DynamicPolicyPerTenant 验证动态策略解析器按租户实时应用不同阈值与 Redis 锁定 TTL。
func TestLoginProtector_DynamicPolicyPerTenant(t *testing.T) {
	mr := miniredis.RunT(t)
	pkgredis.SetRedis(zeroredis.MustNewRedis(zeroredis.RedisConf{Host: mr.Addr(), Type: zeroredis.NodeType}))
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	policies := map[string]logic.LoginSecurityPolicy{
		"100001": {MaxAttempts: 3, LockDuration: 5 * time.Minute},
		"100002": {MaxAttempts: 6, LockDuration: 30 * time.Minute},
	}
	p := logic.NewLoginProtectorWithPolicy(func(_ context.Context, tenantID string) logic.LoginSecurityPolicy {
		return policies[tenantID]
	}, svc.NewLoginFailureStore())

	ctx := context.Background()
	for i := 1; i <= 2; i++ {
		if _, locked := p.RecordFailure(ctx, "100001", "alice"); locked {
			t.Fatalf("租户 100001 第 %d 次失败不应触发锁定", i)
		}
	}
	if _, locked := p.RecordFailure(ctx, "100001", "alice"); !locked {
		t.Fatal("租户 100001 第 3 次失败必须触发锁定")
	}
	if ttlA := mr.TTL("blade:auth:login:fail:100001:alice"); ttlA <= 0 || ttlA > 5*time.Minute {
		t.Fatalf("租户 100001 TTL 应 <= 5m，得到 %v", ttlA)
	}

	for i := 1; i <= 5; i++ {
		if _, locked := p.RecordFailure(ctx, "100002", "alice"); locked {
			t.Fatalf("租户 100002 第 %d 次失败不应触发锁定", i)
		}
	}
	if _, locked := p.RecordFailure(ctx, "100002", "alice"); !locked {
		t.Fatal("租户 100002 第 6 次失败必须触发锁定")
	}
	if ttlB := mr.TTL("blade:auth:login:fail:100002:alice"); ttlB <= 25*time.Minute || ttlB > 30*time.Minute {
		t.Fatalf("租户 100002 TTL 应在 (25m, 30m]，得到 %v", ttlB)
	}
}
