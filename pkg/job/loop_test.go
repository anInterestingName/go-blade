package job

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-blade/pkg/logger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRunLoop_RecoversPanicAndContinuesNextIterations(t *testing.T) {
	capture := logger.CaptureForTest(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var calls atomic.Int32
	done := make(chan struct{})

	go func() {
		defer close(done)
		RunLoop(ctx, LoopConfig{
			Name:       "panic_resilient_worker",
			Service:    "commerce",
			Interval:   15 * time.Millisecond,
			RunOnStart: true,
		}, func(loopCtx context.Context) (bool, error) {
			n := calls.Add(1)
			if n == 1 {
				panic("unexpected panic with postgres://blade:super_secret_pw@127.0.0.1:5433/blade_go token=secret_tok_123")
			}
			if n >= 3 {
				cancel()
			}
			return true, nil
		})
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("RunLoop did not recover from panic and complete subsequent iterations")
	}

	assert.GreaterOrEqual(t, calls.Load(), int32(3), "单轮 Panic 后循环必须存活并继续后续周期执行")
	entries := capture.Entries()
	require.NotEmpty(t, entries)
	entry := entries[0]
	assert.Equal(t, "ERROR", entry[logger.FieldLevel])
	assert.Equal(t, "job.loop", entry[logger.FieldComponent])
	assert.Equal(t, "job.loop.panic", entry[logger.FieldEvent])
	assert.Equal(t, "panic recovered in RunLoop", entry[logger.FieldMessage])
	assert.Equal(t, "commerce", entry["job_service"])
	assert.Equal(t, "panic_resilient_worker", entry["job"])
	assert.Contains(t, entry[logger.FieldStack], "goroutine ")

	logged := capture.Raw()
	assert.NotContains(t, logged, "super_secret_pw", "Panic 日志严禁泄露 DSN 密码")
	assert.NotContains(t, logged, "secret_tok_123", "Panic 日志严禁泄露敏感 token")
}

func TestRunLoop_ExitsImmediatelyOnContextCancellation(t *testing.T) {
	// 1. 传入已取消的 ctx 时，即使 RunOnStart=true 也绝不执行业务回调
	canceledCtx, cancelAlready := context.WithCancel(context.Background())
	cancelAlready()

	var calledWhenCanceled atomic.Int32
	RunLoop(canceledCtx, LoopConfig{
		Name:       "pre_canceled_worker",
		Service:    "vpn",
		Interval:   10 * time.Millisecond,
		RunOnStart: true,
	}, func(ctx context.Context) (bool, error) {
		calledWhenCanceled.Add(1)
		return true, nil
	})
	assert.Zero(t, calledWhenCanceled.Load())

	// 2. 等待长间隔期间收到 ctx 取消时应立即退出，无需等待完整个 Interval
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started := make(chan struct{}, 1)
	exited := make(chan struct{})

	go func() {
		defer close(exited)
		RunLoop(ctx, LoopConfig{
			Name:       "long_interval_worker",
			Service:    "commerce",
			Interval:   10 * time.Second,
			RunOnStart: true,
		}, func(loopCtx context.Context) (bool, error) {
			select {
			case started <- struct{}{}:
			default:
			}
			return false, nil
		})
	}()

	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("initial RunOnStart iteration did not execute")
	}

	cancelStart := time.Now()
	cancel()

	select {
	case <-exited:
		assert.Less(t, time.Since(cancelStart), 500*time.Millisecond, "ctx 取消后 RunLoop 必须立即退出")
	case <-time.After(time.Second):
		t.Fatal("RunLoop did not exit promptly after context cancellation")
	}
}

func TestRunLoop_NilFuncAndRunOnStartFalse(t *testing.T) {
	// nil 回调安全空返回
	require.NotPanics(t, func() {
		RunLoop(context.Background(), LoopConfig{Name: "nil_fn"}, nil)
	})

	// RunOnStart=false 时等待首个 tick 才执行
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var ticks atomic.Int32
	done := make(chan struct{})
	go func() {
		defer close(done)
		RunLoop(ctx, LoopConfig{
			Name:       "tick_only_worker",
			Service:    "commerce",
			Interval:   20 * time.Millisecond,
			RunOnStart: false,
		}, func(loopCtx context.Context) (bool, error) {
			if ticks.Add(1) >= 2 {
				cancel()
			}
			return false, nil
		})
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("tick-only RunLoop did not complete in time")
	}
	assert.GreaterOrEqual(t, ticks.Load(), int32(2))
}
