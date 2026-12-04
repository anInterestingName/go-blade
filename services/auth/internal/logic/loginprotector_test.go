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

// TestLoginProtector_LockSurvivesRedisOutageAndRecovery 验证故障切换与恢复不会丢失失败计数。
func TestLoginProtector_LockSurvivesRedisOutageAndRecovery(t *testing.T) {
	mr := miniredis.RunT(t)
	pkgredis.SetRedis(zeroredis.MustNewRedis(zeroredis.RedisConf{Host: mr.Addr(), Type: zeroredis.NodeType}))
	t.Cleanup(func() { pkgredis.SetRedis(nil) })
	p := logic.NewLoginProtector(2, time.Minute)
	ctx := context.Background()
	p.RecordFailure(ctx, "100001", "alice")
	mr.SetError("ERR simulated Redis outage")
	p.RecordFailure(ctx, "100001", "alice")
	if !p.IsLocked(ctx, "100001", "alice") {
		t.Fatal("Redis 故障不得丢失故障前已记录的失败次数")
	}
	mr.SetError("")
	if !p.IsLocked(ctx, "100001", "alice") {
		t.Fatal("Redis 恢复后不得绕过降级期间触发的锁定")
	}
	p.ClearFailures(ctx, "100001", "alice")
	if p.IsLocked(ctx, "100001", "alice") {
		t.Fatal("清零后应解除 Redis 与内存锁定")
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
