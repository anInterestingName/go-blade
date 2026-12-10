// Package cache 提供支持 Redis 与进程内内存双模自适应存储、内置 Singleflight 并发防击穿与空值防穿透的泛型缓存底座。
package cache

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"time"

	"github.com/go-blade/pkg/logger"
)

const defaultFlightTimeout = 10 * time.Second

// ErrSingleflightPanic 表示 Singleflight 异步回源加载函数发生未捕获的 Panic 并已被安全拦截恢复。
var ErrSingleflightPanic = errors.New("singleflight loader panicked")

type sharedFlight[T any] struct {
	done chan struct{}
	val  T
	err  error
}

// Singleflight 提供进程内泛型并发请求归并能力，避免热点缓存失效瞬间大量并发穿透数据源。
// 后台执行采用脱离单个请求取消信号但有界超时的上下文，同时支持每个调用方按自身上下文截止时间提前返回。
type Singleflight[T any] struct {
	mu          sync.Mutex
	flights     map[string]*sharedFlight[T]
	execTimeout time.Duration
	clone       func(T) T
}

// NewSingleflight 构造泛型 Singleflight 归并器；execTimeout <= 0 时默认使用 10 秒执行上限。
func NewSingleflight[T any](execTimeout time.Duration) *Singleflight[T] {
	return newSingleflightWithClone[T](execTimeout, nil)
}

func newSingleflightWithClone[T any](execTimeout time.Duration, clone func(T) T) *Singleflight[T] {
	if execTimeout <= 0 {
		execTimeout = defaultFlightTimeout
	}
	return &Singleflight[T]{
		flights:     make(map[string]*sharedFlight[T]),
		execTimeout: execTimeout,
		clone:       clone,
	}
}

// Do 对同一 key 的并发调用只执行一次 fn，其余调用方等待共享结果或响应各自上下文超时退出。
func (g *Singleflight[T]) Do(ctx context.Context, key string, fn func(context.Context) (T, error)) (T, error) {
	var zero T
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if fn == nil {
		return zero, errors.New("singleflight loader cannot be nil")
	}

	g.mu.Lock()
	if g.flights == nil {
		g.flights = make(map[string]*sharedFlight[T])
	}
	call, inFlight := g.flights[key]
	if !inFlight {
		call = &sharedFlight[T]{done: make(chan struct{})}
		g.flights[key] = call
		g.mu.Unlock()

		go func() {
			timeout := g.execTimeout
			if timeout <= 0 {
				timeout = defaultFlightTimeout
			}
			runCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
			defer cancel()

			defer func() {
				if r := recover(); r != nil {
					call.val = zero
					call.err = fmt.Errorf("%w: %v", ErrSingleflightPanic, r)
					logger.Component("cache.singleflight").Error(runCtx, "singleflight loader panic recovered",
						logger.Event("cache.singleflight.panic"),
						logger.String("key", key),
						logger.String("panic", fmt.Sprint(r)),
						logger.String(logger.FieldStack, string(debug.Stack())),
					)
				}
				g.mu.Lock()
				delete(g.flights, key)
				g.mu.Unlock()
				close(call.done)
			}()
			call.val, call.err = fn(runCtx)
		}()
	} else {
		g.mu.Unlock()
	}

	select {
	case <-call.done:
		if call.err == nil && g.clone != nil {
			return g.clone(call.val), nil
		}
		return call.val, call.err
	case <-ctx.Done():
		return zero, ctx.Err()
	}
}
