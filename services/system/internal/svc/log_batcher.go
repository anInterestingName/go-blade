// Package svc 提供审计与异常日志 MQ 消费端的微批聚合落库缓冲器。
package svc

import (
	"context"
	"fmt"
	"sync"
	"time"
)

const (
	defaultLogBatchSize           = 100
	defaultLogBatchFlushInterval  = 200 * time.Millisecond
	defaultLogBatchPersistTimeout = 15 * time.Second
)

type logBatchItem[T any] struct {
	record T
	done   chan error
}

// logBatcher 将日志 MQ 消费请求聚合为有界微批（默认 100 条或 200ms 刷盘），
// 严格阻塞 Submit / SubmitBatch 直至所在批次落库完成，并按逐条结果回传 error 供 MQ 精确 XAck 或隔离重试。
type logBatcher[T any] struct {
	maxSize       int
	flushInterval time.Duration
	persistFn     func(context.Context, []T) []error

	mu      sync.Mutex
	buf     []*logBatchItem[T]
	started bool
	closed  bool
	wakeCh  chan struct{}
	flushCh chan chan struct{}
	stopCh  chan struct{}
	wg      sync.WaitGroup
}

func newLogBatcher[T any](maxSize int, flushInterval time.Duration, persistFn func(context.Context, []T) []error) *logBatcher[T] {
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
	errs := b.SubmitBatch(ctx, []T{record})
	if len(errs) == 0 {
		return nil
	}
	return errs[0]
}

// SubmitBatch 一次性提交多条待落库记录，唤醒刷盘协程并同步等待每条记录对应的落库结果切片。
func (b *logBatcher[T]) SubmitBatch(ctx context.Context, records []T) []error {
	errs := make([]error, len(records))
	if b == nil || len(records) == 0 {
		return errs
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		for i := range errs {
			errs[i] = err
		}
		return errs
	}

	items := make([]*logBatchItem[T], len(records))
	for i, rec := range records {
		items[i] = &logBatchItem[T]{
			record: rec,
			done:   make(chan error, 1),
		}
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		persistCtx := ctx
		if _, hasDeadline := persistCtx.Deadline(); !hasDeadline {
			var cancel context.CancelFunc
			persistCtx, cancel = context.WithTimeout(persistCtx, defaultLogBatchPersistTimeout)
			defer cancel()
		}
		return b.persistWithRecover(persistCtx, records)
	}
	if !b.started {
		b.started = true
		b.wg.Add(1)
		go b.run()
	}
	prevLen := len(b.buf)
	b.buf = append(b.buf, items...)
	shouldWake := prevLen == 0 || len(b.buf) >= b.maxSize
	b.mu.Unlock()

	if shouldWake {
		select {
		case b.wakeCh <- struct{}{}:
		default:
		}
	}

	for i, item := range items {
		select {
		case errs[i] = <-item.done:
		case <-ctx.Done():
			cErr := ctx.Err()
			for j := i; j < len(items); j++ {
				select {
				case doneErr := <-items[j].done:
					errs[j] = doneErr
				default:
					errs[j] = cErr
				}
			}
			return errs
		}
	}
	return errs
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
	case <-b.stopCh:
		return b.waitStopped(ctx)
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
	persistCtx := ctx
	var cancel context.CancelFunc
	if persistCtx == nil {
		persistCtx = context.Background()
	}
	if _, hasDeadline := persistCtx.Deadline(); !hasDeadline {
		persistCtx, cancel = context.WithTimeout(persistCtx, defaultLogBatchPersistTimeout)
		defer cancel()
	}
	records := make([]T, len(batch))
	for i, item := range batch {
		records[i] = item.record
	}
	errs := b.persistWithRecover(persistCtx, records)
	for i, item := range batch {
		var itemErr error
		if i < len(errs) {
			itemErr = errs[i]
		}
		item.done <- itemErr
	}
}

func (b *logBatcher[T]) persistWithRecover(ctx context.Context, records []T) (errs []error) {
	errs = make([]error, len(records))
	defer func() {
		if r := recover(); r != nil {
			pErr := fmt.Errorf("log batch persist panic: %v", r)
			for i := range errs {
				errs[i] = pErr
			}
		}
	}()
	got := b.persistFn(ctx, records)
	for i := range records {
		if i < len(got) {
			errs[i] = got[i]
		}
	}
	return errs
}
