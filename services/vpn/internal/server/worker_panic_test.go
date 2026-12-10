package server

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-blade/pkg/snowflake"
	"github.com/stretchr/testify/require"
)

func TestRunPGWorkerTask_PanicRecoveredAndSemReleased(t *testing.T) {
	logs := captureVPNLogs(t)

	const (
		semCap      = 2
		panicCount  = 3
		normalCount = 5
	)
	sem := make(chan struct{}, semCap)
	var wg sync.WaitGroup
	var errMu sync.Mutex
	var firstErr error
	var completed atomic.Int32

	const secretPanicPayload = "secret-panic-token-xyz"

	for i := range panicCount + normalCount {
		sem <- struct{}{}
		wg.Add(1)
		item := subscription{
			ID:       snowflake.ID(7000 + i),
			TenantID: "shop",
			PanelKey: "sg",
		}
		if i < panicCount {
			go runPGWorkerTask(t.Context(), sem, &wg, &errMu, &firstErr, item, "process_subscription", func() error {
				panic(secretPanicPayload)
			})
			continue
		}
		go runPGWorkerTask(t.Context(), sem, &wg, &errMu, &firstErr, item, "process_subscription", func() error {
			time.Sleep(10 * time.Millisecond)
			completed.Add(1)
			return nil
		})
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		wg.Wait()
	}()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("wg.Wait() 超时，疑似 panic 协程未归还 sem 或未调用 wg.Done()")
	}

	require.Equal(t, int32(normalCount), completed.Load(), "同批正常任务必须全部完成")
	require.Equal(t, 0, len(sem), "所有 sem 槽位必须已归还")
	require.EqualError(t, firstErr, "vpn worker panic")
	require.NotContains(t, firstErr.Error(), secretPanicPayload, "firstErr 不得泄露未脱敏 panic 值")

	assertVPNWorkerLog(t, logs, "vpn.subscription.worker_failed", "", "shop", "sg", "process_subscription", "panic")
	require.NotContains(t, logs.Raw(), secretPanicPayload, "日志不得泄露未脱敏 panic 值")

	// 校验 normal error 与 panic 共存时，并发安全记录 firstErr。
	semErr := make(chan struct{}, 2)
	var wgErr sync.WaitGroup
	var muErr sync.Mutex
	var sharedErr error
	sentinelErr := errors.New("normal worker failure")

	semErr <- struct{}{}
	wgErr.Add(1)
	go runPGWorkerTask(t.Context(), semErr, &wgErr, &muErr, &sharedErr, subscription{ID: 8001, TenantID: "shop", PanelKey: "sg"}, "process_traffic", func() error {
		return sentinelErr
	})
	semErr <- struct{}{}
	wgErr.Add(1)
	go runPGWorkerTask(t.Context(), semErr, &wgErr, &muErr, &sharedErr, subscription{ID: 8002, TenantID: "shop", PanelKey: "sg"}, "process_cancellation", func() error {
		panic("boom")
	})
	wgErr.Wait()
	require.Equal(t, 0, len(semErr))
	require.Error(t, sharedErr)
	require.True(t, errors.Is(sharedErr, sentinelErr) || sharedErr.Error() == "vpn worker panic")
}

func TestRunPGWorkerTask_SemReleasedBeforeWGDone(t *testing.T) {
	_ = captureVPNLogs(t)
	for i := range 100 {
		sem := make(chan struct{}, 1)
		var wg sync.WaitGroup
		var errMu sync.Mutex
		var firstErr error

		sem <- struct{}{}
		wg.Add(1)
		go runPGWorkerTask(t.Context(), sem, &wg, &errMu, &firstErr, subscription{
			ID:       snowflake.ID(9000 + i),
			TenantID: "shop",
			PanelKey: "sg",
		}, "process_traffic", func() error {
			panic("ordering-check")
		})
		wg.Wait()

		select {
		case sem <- struct{}{}:
			<-sem
		default:
			t.Fatalf("iteration %d: wg.Wait() 返回时 sem 尚未归还，<-sem 必须先于 wg.Done()", i)
		}
		require.EqualError(t, firstErr, "vpn worker panic")
	}
}

func TestPGWorkers_LoopHeadCtxErrCheck(t *testing.T) {
	s := &Server{}
	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()

	worked, err := s.processDueSubscriptionsPG(canceledCtx)
	require.False(t, worked)
	require.ErrorIs(t, err, context.Canceled)

	worked, err = s.processDueTrafficPG(canceledCtx)
	require.False(t, worked)
	require.ErrorIs(t, err, context.Canceled)

	worked, err = s.processPendingCancellationsPG(canceledCtx)
	require.False(t, worked)
	require.ErrorIs(t, err, context.Canceled)
}
