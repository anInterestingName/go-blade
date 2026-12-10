// Package svc 提供审计与异常日志 MQ 消费端的微批聚合落库缓冲器。
package svc

import (
	"context"
	"fmt"
	"sync"
	"time"
)

const (
	defaultLogBatchSize          = 100
	defaultLogBatchFlushInterval = 200 * time.Millisecond
)

type logBatchItem[T any] struct {
	record T
	done   chan error
}

// logBatcher 将单条 MQ 消息消费请求聚合为有界微批（默认 100 条或 200ms 刷盘），
// 并严格阻塞每条消息的 Submit 调用直至其所在批次真正落库完成，再返回持久化结果供 MQ 决定 XAck 或重试。
type logBatcher[T any] struct {
	maxSize       int
	flushInterval time.Duration
	persistFn     func(context.Context, []T) error

	mu      sync.Mutex
	buf     []*logBatchItem[T]
	started bool
	closed  bool
	wakeCh  chan struct{}
	flushCh chan chan struct{}
	stopCh  chan struct{}
	wg      sync.WaitGroup
}

func newLogBatcher[T any](maxSize int, flushInterval time.Duration, persistFn func(context.Context, []T) error) *logBatcher[T] {
	if maxSize <= 0 {
		maxSize = defaultLogBatchSize
	}
	if flushInterval <= 0 {
		flushInterval = defaultLogBatchFlushInterval
	}
	return &logBatcher[T]{
		maxSize:       maxSize,
		flushInterval: flushInterval,
		persistFn:     persistFn,
		wakeCh:        make(chan struct{}, 1),
		flushCh:       make(chan chan struct{}, 16),
		stopCh:        make(chan struct{}),
	}
}

// Submit 提交一条待落库记录并同步等待其所在批次持久化结果。
func (b *logBatcher[T]) Submit(ctx context.Context, record T) error {
	if b == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	item := &logBatchItem[T]{
		record: record,
		done:   make(chan error, 1),
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return b.persistWithRecover(ctx, []T{record})
	}
	if !b.started {
		b.started = true
		b.wg.Add(1)
		go b.run()
	}
	b.buf = append(b.buf, item)
	shouldWake := len(b.buf) == 1 || len(b.buf) >= b.maxSize
	b.mu.Unlock()

	if shouldWake {
		select {
		case b.wakeCh <- struct{}{}:
		default:
		}
	}

	select {
	case err := <-item.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Flush 强制排空当前已缓冲但尚未落库的记录。
func (b *logBatcher[T]) Flush(ctx context.Context) error {
	if b == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	b.mu.Lock()
	if b.closed {
		started := b.started
		b.mu.Unlock()
		if !started {
			return nil
		}
		return b.waitStopped(ctx)
	}
	if !b.started {
		b.mu.Unlock()
		return nil
	}
	reqDone := make(chan struct{})
	b.mu.Unlock()

	select {
	case b.flushCh <- reqDone:
	case <-b.stopCh:
		return b.waitStopped(ctx)
	case <-ctx.Done():
		return ctx.Err()
	}

	select {
	case <-reqDone:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close 停止接收新批并刷空所有已缓冲的日志记录，确保优雅停机不丢数据。
func (b *logBatcher[T]) Close(ctx context.Context) error {
	if b == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	b.mu.Lock()
	if !b.closed {
		b.closed = true
		close(b.stopCh)
	}
	started := b.started
	b.mu.Unlock()

	if !started {
		return nil
	}
	return b.waitStopped(ctx)
}

func (b *logBatcher[T]) waitStopped(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		b.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b *logBatcher[T]) run() {
	defer b.wg.Done()
	var timer *time.Timer
	var timerC <-chan time.Time

	stopTimer := func() {
		if timer != nil {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer = nil
			timerC = nil
		}
	}
	defer stopTimer()

	flushAll := func(ctx context.Context) {
		for {
			b.mu.Lock()
			if len(b.buf) == 0 {
				b.mu.Unlock()
				return
			}
			n := len(b.buf)
			if n > b.maxSize {
				n = b.maxSize
			}
			batch := make([]*logBatchItem[T], n)
			copy(batch, b.buf[:n])
			clear(b.buf[:n])
			b.buf = b.buf[n:]
			if len(b.buf) == 0 {
				b.buf = b.buf[:0]
			}
			b.mu.Unlock()

			b.flushBatch(ctx, batch)
		}
	}

	for {
		b.mu.Lock()
		bufLen := len(b.buf)
		closed := b.closed
		b.mu.Unlock()

		if closed {
			stopTimer()
			flushAll(context.Background())
			b.drainFlushRequests()
			return
		}

		if bufLen >= b.maxSize {
			stopTimer()
			b.mu.Lock()
			n := b.maxSize
			if len(b.buf) < n {
				n = len(b.buf)
			}
			var batch []*logBatchItem[T]
			if n > 0 {
				batch = make([]*logBatchItem[T], n)
				copy(batch, b.buf[:n])
				clear(b.buf[:n])
				b.buf = b.buf[n:]
				if len(b.buf) == 0 {
					b.buf = b.buf[:0]
				}
			}
			b.mu.Unlock()
			if len(batch) > 0 {
				b.flushBatch(context.Background(), batch)
			}
			continue
		}

		if bufLen > 0 && timer == nil {
			timer = time.NewTimer(b.flushInterval)
			timerC = timer.C
		} else if bufLen == 0 && timer != nil {
			stopTimer()
		}

		select {
		case <-b.stopCh:
			stopTimer()
			flushAll(context.Background())
			b.drainFlushRequests()
			return
		case reqDone := <-b.flushCh:
			stopTimer()
			flushAll(context.Background())
			close(reqDone)
		case <-timerC:
			timer = nil
			timerC = nil
			flushAll(context.Background())
		case <-b.wakeCh:
		}
	}
}

func (b *logBatcher[T]) drainFlushRequests() {
	for {
		select {
		case reqDone := <-b.flushCh:
			close(reqDone)
		default:
			return
		}
	}
}

func (b *logBatcher[T]) flushBatch(ctx context.Context, batch []*logBatchItem[T]) {
	if len(batch) == 0 {
		return
	}
	records := make([]T, len(batch))
	for i, item := range batch {
		records[i] = item.record
	}
	err := b.persistWithRecover(ctx, records)
	for _, item := range batch {
		item.done <- err
	}
}

func (b *logBatcher[T]) persistWithRecover(ctx context.Context, records []T) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("log batch persist panic: %v", r)
		}
	}()
	return b.persistFn(ctx, records)
}
