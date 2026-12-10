// Package breaker 提供三态自适应熔断器状态机与并发安全测试。
package breaker

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBreaker_StateMachineTransitions(t *testing.T) {
	b := New(Config{
		FailureThreshold: 3,
		OpenTimeout:      50 * time.Millisecond,
		HalfOpenMaxCalls: 2,
	})
	require.Equal(t, StateClosed, b.State())
	assert.Equal(t, "Closed", StateClosed.String())
	assert.Equal(t, "Open", StateOpen.String())
	assert.Equal(t, "HalfOpen", StateHalfOpen.String())
	assert.Equal(t, "Unknown", State(99).String())

	// 两次失败后一次成功应清零连续失败计数
	require.NoError(t, b.Allow())
	b.Record(true)
	require.NoError(t, b.Allow())
	b.Record(true)
	require.NoError(t, b.Allow())
	b.Record(false)
	require.Equal(t, StateClosed, b.State())

	// 连续三次失败触发 Open
	for i := 0; i < 3; i++ {
		require.NoError(t, b.Allow())
		b.RecordFailure()
	}
	require.Equal(t, StateOpen, b.State())
	require.ErrorIs(t, b.Allow(), ErrOpen)

	// 等待冷却后进入 HalfOpen，最多允许 HalfOpenMaxCalls 个并发探测
	time.Sleep(65 * time.Millisecond)
	require.Equal(t, StateHalfOpen, b.State())
	require.NoError(t, b.Allow())
	require.NoError(t, b.Allow())
	require.ErrorIs(t, b.Allow(), ErrOpen)

	// 半开探测失败应立即退回 Open
	b.RecordFailure()
	require.Equal(t, StateOpen, b.State())
	require.ErrorIs(t, b.Allow(), ErrOpen)

	// 再次冷却并连续两次成功恢复 Closed
	time.Sleep(65 * time.Millisecond)
	require.NoError(t, b.Allow())
	b.RecordSuccess()
	require.Equal(t, StateHalfOpen, b.State())
	require.NoError(t, b.Allow())
	b.RecordSuccess()
	require.Equal(t, StateClosed, b.State())
}

func TestBreaker_NilSafetyAndConcurrentAccess(t *testing.T) {
	var nilBreaker *Breaker
	require.Equal(t, StateClosed, nilBreaker.State())
	require.NoError(t, nilBreaker.Allow())
	nilBreaker.Record(true)
	nilBreaker.Record(false)

	b := New(Config{
		FailureThreshold: 4,
		OpenTimeout:      20 * time.Millisecond,
		HalfOpenMaxCalls: 1,
	})
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				_ = b.State()
				if err := b.Allow(); err == nil {
					b.Record((id+j)%3 == 0)
				}
			}
		}(i)
	}
	wg.Wait()
}

func TestBreaker_RecordSuccess_ResetsOccasionalFailureCounter(t *testing.T) {
	b := New(Config{FailureThreshold: 3})
	// 2 次偶发失败 -> 1 次成功（必须加锁清零 consecutiveFailures，不能走无锁快路径跳过清零）
	b.RecordFailure()
	b.RecordFailure()
	require.Equal(t, StateClosed, b.State())
	b.RecordSuccess()
	require.Equal(t, packFastState(StateClosed, 0), b.fastState.Load())

	// 再来 2 次失败仍不能熔断，说明前面确实被清零了
	b.RecordFailure()
	b.RecordFailure()
	require.Equal(t, StateClosed, b.State())
	b.RecordFailure()
	require.Equal(t, StateOpen, b.State())
}
