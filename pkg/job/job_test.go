// Package job 提供分布式定时任务调度器的单元测试，验证多副本互斥执行、Panic 捕获恢复与超时取消。
package job

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestScheduler_DistributedLock_MultiInstanceMutualExclusion(t *testing.T) {
	const instanceCount = 5
	var executedCount atomic.Int32

	schedulers := make([]*Scheduler, instanceCount)
	for i := 0; i < instanceCount; i++ {
		s := NewScheduler()
		err := s.RegisterInterval(
			"sync-tenant-quota",
			100*time.Millisecond,
			func(ctx context.Context) error {
				executedCount.Add(1)
				return nil
			},
			WithDistributedLock(true, 2*time.Second),
		)
		require.NoError(t, err)
		schedulers[i] = s
	}

	// 模拟 5 个 K8s 副本同时在同一窗口触发定时任务
	var wg sync.WaitGroup
	wg.Add(instanceCount)
	for i := 0; i < instanceCount; i++ {
		go func(idx int) {
			defer wg.Done()
			err := schedulers[idx].RunOnce(context.Background(), "sync-tenant-quota")
			assert.NoError(t, err)
		}(i)
	}
	wg.Wait()

	assert.Equal(t, int32(1), executedCount.Load(), "多副本并发触发同一分布式锁任务时，同一锁周期窗口内只能有 1 个副本实际执行")
}

func TestScheduler_PanicRecovery_And_TimeoutCancellation(t *testing.T) {
	s := NewScheduler()

	// 1. 注册一个会触发 Panic 的任务，验证调度器不会崩溃
	err := s.RegisterInterval(
		"panic-cleanup-job",
		time.Minute,
		func(ctx context.Context) error {
			panic("unexpected nil pointer in cleanup job")
		},
		WithDistributedLock(false),
	)
	require.NoError(t, err)

	assert.NotPanics(t, func() {
		runErr := s.RunOnce(context.Background(), "panic-cleanup-job")
		require.Error(t, runErr)
		assert.Contains(t, runErr.Error(), "panicked")
	})

	// 2. 注册一个超时任务，验证 WithTimeout 控制生效
	var timeoutObserved atomic.Bool
	err = s.RegisterInterval(
		"slow-report-job",
		time.Minute,
		func(ctx context.Context) error {
			select {
			case <-time.After(500 * time.Millisecond):
				return nil
			case <-ctx.Done():
				timeoutObserved.Store(true)
				return ctx.Err()
			}
		},
		WithDistributedLock(false),
		WithTimeout(40*time.Millisecond),
	)
	require.NoError(t, err)

	runErr := s.RunOnce(context.Background(), "slow-report-job")
	require.ErrorIs(t, runErr, context.DeadlineExceeded)
	assert.True(t, timeoutObserved.Load(), "任务上下文应当在超过 WithTimeout 时自动取消")
}

func TestScheduler_StartAndStop_PeriodicExecution(t *testing.T) {
	var ticks atomic.Int32
	s1 := NewScheduler()
	s2 := NewScheduler()

	taskFn := func(ctx context.Context) error {
		ticks.Add(1)
		return nil
	}

	require.NoError(t, s1.RegisterInterval("periodic-heartbeat", 35*time.Millisecond, taskFn, WithDistributedLock(true, time.Second)))
	require.NoError(t, s2.RegisterInterval("periodic-heartbeat", 35*time.Millisecond, taskFn, WithDistributedLock(true, time.Second)))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s1.Start(ctx)
	s2.Start(ctx)

	time.Sleep(90 * time.Millisecond)
	s1.Stop()
	s2.Stop()

	// 因为锁 TTL 为 1s，在 90ms 窗口内两个实例即便经过多次 Ticker，也只会成功执行 1 次
	assert.Equal(t, int32(1), ticks.Load())
}

func TestParseCron_StandardAndExtendedSpecs(t *testing.T) {
	base := time.Date(2026, 10, 27, 14, 30, 15, 0, time.UTC)

	// 1. 5 段标准表达式：每天凌晨 02:30
	schedDaily, err := ParseCron("30 2 * * *")
	require.NoError(t, err)
	assert.Equal(t, time.Date(2026, 10, 28, 2, 30, 0, 0, time.UTC), schedDaily.Next(base))

	// 2. 6 段含秒表达式：每 15 秒触发一次 ("*/15 * * * * *")
	schedSec, err := ParseCron("*/15 * * * * *")
	require.NoError(t, err)
	assert.Equal(t, time.Date(2026, 10, 27, 14, 30, 30, 0, time.UTC), schedSec.Next(base))

	// 3. 宏描述符：@hourly 与 @every 40ms
	schedHourly, err := ParseCron("@hourly")
	require.NoError(t, err)
	assert.Equal(t, time.Date(2026, 10, 27, 15, 0, 0, 0, time.UTC), schedHourly.Next(base))

	schedEvery, err := ParseCron("@every 40ms")
	require.NoError(t, err)
	assert.Equal(t, base.Add(40*time.Millisecond), schedEvery.Next(base))

	// 4. 非法表达式应报错
	_, err = ParseCron("invalid cron")
	require.ErrorIs(t, err, ErrInvalidCronSpec)
	_, err = ParseCron("99 * * * *")
	require.ErrorIs(t, err, ErrInvalidCronSpec)
}

func TestScheduler_RegisterCron_Execution(t *testing.T) {
	var count atomic.Int32
	s := NewScheduler()

	err := s.RegisterCron("cron-fast-task", "@every 30ms", func(ctx context.Context) error {
		count.Add(1)
		return nil
	}, WithDistributedLock(false))
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.Start(ctx)

	require.Eventually(t, func() bool {
		return count.Load() >= 2
	}, time.Second, 10*time.Millisecond)
	s.Stop()
}

func TestParseCron_AllMacros_And_ImpossibleSchedule(t *testing.T) {
	base := time.Date(2026, 5, 15, 10, 20, 30, 0, time.UTC)

	macros := []string{"@yearly", "@annually", "@monthly", "@weekly", "@daily", "@midnight", "@hourly", "@every 100ms"}
	for _, m := range macros {
		sched, err := ParseCron(m)
		require.NoError(t, err, "macro %s should parse", m)
		next := sched.Next(base)
		assert.True(t, next.After(base), "macro %s next time should be after base", m)
	}

	// 周日 7 映射到 0
	schedSun, err := ParseCron("0 0 * * 7")
	require.NoError(t, err)
	nextSun := schedSun.Next(base)
	assert.Equal(t, time.Sunday, nextSun.Weekday())

	// 永远不可能命中的日期（2月31日）应在 5 年上限后安全返回零值，绝不死循环
	schedImpossible, err := ParseCron("0 0 31 2 *")
	require.NoError(t, err)
	assert.True(t, schedImpossible.Next(base).IsZero(), "impossible date 2/31 must return zero time without infinite loop")
}

func TestParseCron_NamesTimezoneAndDomDowOR(t *testing.T) {
	// 1. MON-FRI 与 JAN-DEC 名称范围支持（2026-10-30 为周五，下一个工作日为 2026-11-02 周一）
	fridayEvening := time.Date(2026, 10, 30, 18, 0, 0, 0, time.UTC)
	schedWeekday, err := ParseCron("0 9 * JAN-DEC MON-FRI")
	require.NoError(t, err)
	assert.Equal(t, time.Date(2026, 11, 2, 9, 0, 0, 0, time.UTC), schedWeekday.Next(fridayEvening))

	// 2. CRON_TZ= 时区支持（Asia/Shanghai 02:30 对应 UTC 前一日 18:30）
	baseUTC := time.Date(2026, 10, 27, 17, 0, 0, 0, time.UTC)
	schedTZ, err := ParseCron("CRON_TZ=Asia/Shanghai 30 2 * * *")
	require.NoError(t, err)
	assert.Equal(t, time.Date(2026, 10, 27, 18, 30, 0, 0, time.UTC), schedTZ.Next(baseUTC))

	// 3. 标准 Vixie dom / dow OR 语义（每月 15 日或周一，2026-10-12 为周一，早于 10-15）
	schedOR, err := ParseCron("0 0 15 * MON")
	require.NoError(t, err)
	oct11 := time.Date(2026, 10, 11, 12, 0, 0, 0, time.UTC)
	assert.Equal(t, time.Date(2026, 10, 12, 0, 0, 0, 0, time.UTC), schedOR.Next(oct11))

	// 4. 周日 7 范围兼容与非法表达式防御（含 TZ= 无空格与非正数 @every）
	schedRange7, err := ParseCron("0 0 * * 5-7")
	require.NoError(t, err)
	assert.Equal(t, time.Friday, schedRange7.Next(time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC)).Weekday())

	for _, bad := range []string{"", "TZ=UTC", "CRON_TZ=Asia/Shanghai", "TZ= * * * * *", "CRON_TZ=Invalid/Zone * * * * *", "@every 0s", "@every -5s", "* * * * ,", "0 0 * * 8"} {
		_, parseErr := ParseCron(bad)
		require.ErrorIs(t, parseErr, ErrInvalidCronSpec, "spec %q should fail with ErrInvalidCronSpec", bad)
	}
}

func TestScheduler_StartContextCancellationAndStopWithContext(t *testing.T) {
	// 1. 验证 Start(ctx) 取消会立即向在途任务传播 ctx.Done()
	t.Run("start ctx cancellation propagates to in-flight task", func(t *testing.T) {
		s := NewScheduler()
		started := make(chan struct{}, 1)
		canceled := make(chan struct{}, 1)

		require.NoError(t, s.RegisterInterval("cancel-propagation", 10*time.Millisecond, func(ctx context.Context) error {
			select {
			case started <- struct{}{}:
			default:
			}
			<-ctx.Done()
			select {
			case canceled <- struct{}{}:
			default:
			}
			return ctx.Err()
		}, WithDistributedLock(false)))

		runCtx, cancel := context.WithCancel(context.Background())
		s.Start(runCtx)

		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("in-flight task did not start in time")
		}

		cancel()

		select {
		case <-canceled:
		case <-time.After(time.Second):
			t.Fatal("in-flight task did not observe Start(ctx) cancellation")
		}
		stopCtx, stopCancel := context.WithTimeout(context.Background(), time.Second)
		defer stopCancel()
		require.NoError(t, s.StopWithContext(stopCtx))
	})

	// 2. 验证 StopWithContext 主动取消在途任务并在预算内完成；对无视取消的任务按预算返回 DeadlineExceeded
	t.Run("stop with context cancels task and respects deadline", func(t *testing.T) {
		s := NewScheduler()
		started := make(chan struct{}, 1)
		canceled := make(chan struct{}, 1)

		require.NoError(t, s.RegisterCron("stop-with-ctx-cron", "@every 10ms", func(ctx context.Context) error {
			select {
			case started <- struct{}{}:
			default:
			}
			<-ctx.Done()
			select {
			case canceled <- struct{}{}:
			default:
			}
			return ctx.Err()
		}, WithDistributedLock(false)))

		s.Start(context.Background())
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("cron task did not start in time")
		}

		stopCtx, stopCancel := context.WithTimeout(context.Background(), time.Second)
		defer stopCancel()
		require.NoError(t, s.StopWithContext(stopCtx))

		select {
		case <-canceled:
		case <-time.After(time.Second):
			t.Fatal("cron task did not observe StopWithContext cancellation")
		}

		// 验证当任务阻塞忽略取消时，StopWithContext 按预算超时返回
		sBlocked := NewScheduler()
		blockedStarted := make(chan struct{}, 1)
		release := make(chan struct{})
		defer close(release)

		require.NoError(t, sBlocked.RegisterInterval("stubborn-task", 10*time.Millisecond, func(ctx context.Context) error {
			select {
			case blockedStarted <- struct{}{}:
			default:
			}
			<-release
			return nil
		}, WithDistributedLock(false)))

		sBlocked.Start(context.Background())
		select {
		case <-blockedStarted:
		case <-time.After(time.Second):
			t.Fatal("stubborn task did not start")
		}

		shortCtx, shortCancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
		defer shortCancel()
		err := sBlocked.StopWithContext(shortCtx)
		require.ErrorIs(t, err, context.DeadlineExceeded)
	})
}

func FuzzParseCron(f *testing.F) {
	f.Add("*/15 0-23 1,15 1-12 0-6")
	f.Add("0 30 2 31 2 *")
	f.Add("@every 5s")
	f.Add("@daily")
	f.Add("* * * * * *")
	f.Add("CRON_TZ=Asia/Shanghai 0 30 2 * * MON-FRI")
	f.Add("TZ=UTC")
	f.Add("CRON_TZ=")
	f.Add("invalid/0 99 -1 * *")

	base := time.Date(2026, 10, 27, 12, 0, 0, 0, time.UTC)
	f.Fuzz(func(t *testing.T, spec string) {
		assert.NotPanics(t, func() {
			sched, err := ParseCron(spec)
			if err == nil && sched != nil {
				_ = sched.Next(base)
			}
		})
	})
}
