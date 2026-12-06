// Package rpc 提供统一的 gRPC 客户端与服务端封装，包含上下文 Metadata 传递、错误拦截、熔断重试与连接池管理。
package rpc

import (
	"github.com/go-blade/pkg/breaker"
	"github.com/go-blade/pkg/xerr"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// BreakerState 表示熔断器的运行状态。
type BreakerState = breaker.State

const (
	// StateClosed 闭合状态：正常放行所有请求，统计连续系统故障次数。
	StateClosed = breaker.StateClosed
	// StateOpen 开启状态：下游故障达到阈值，直接快速失败拒绝请求；冷却期满后进入半开状态。
	StateOpen = breaker.StateOpen
	// StateHalfOpen 半开状态：放行有限探测流量，若探测成功达到阈值则恢复闭合，若失败则立即重新开启。
	StateHalfOpen = breaker.StateHalfOpen
)

// BreakerConfig 熔断器配置参数结构体。
type BreakerConfig = breaker.Config

// CircuitBreaker 并发安全的轻量级三态熔断器，用于保护上游免受下游雪崩影响。
type CircuitBreaker struct {
	inner *breaker.Breaker
}

// NewCircuitBreaker 根据配置创建并初始化 CircuitBreaker 实例。
func NewCircuitBreaker(cfg BreakerConfig) *CircuitBreaker {
	return &CircuitBreaker{
		inner: breaker.New(cfg),
	}
}

// State 获取熔断器当前的实时状态（若处于 StateOpen 且已超过冷却期，自动演进至 StateHalfOpen）。
func (cb *CircuitBreaker) State() BreakerState {
	if cb == nil || cb.inner == nil {
		return StateClosed
	}
	return cb.inner.State()
}

// Allow 判断当前请求是否允许放行；若熔断器开启且未过冷却期，返回 codes.Unavailable 错误。
func (cb *CircuitBreaker) Allow() error {
	if cb == nil || cb.inner == nil {
		return nil
	}
	if err := cb.inner.Allow(); err != nil {
		return status.Error(codes.Unavailable, "circuit breaker is open")
	}
	return nil
}

// RecordResult 根据本次 gRPC 调用返回的 error 更新熔断器状态机。
// 仅当 IsSystemFailure(err) 为 true 时计入系统故障；业务异常（如 NotFound、InvalidArgument 等）视为下游存活，按成功处理。
func (cb *CircuitBreaker) RecordResult(err error) {
	if cb == nil || cb.inner == nil {
		return
	}
	cb.inner.Record(IsSystemFailure(err))
}

// RecordSuccess 记录一次调用成功并推进状态机恢复。
func (cb *CircuitBreaker) RecordSuccess() {
	if cb == nil || cb.inner == nil {
		return
	}
	cb.inner.RecordSuccess()
}

// RecordFailure 记录一次下游系统级故障并按阈值触发熔断。
func (cb *CircuitBreaker) RecordFailure() {
	if cb == nil || cb.inner == nil {
		return
	}
	cb.inner.RecordFailure()
}

// IsSystemFailure 判断 gRPC 错误是否属于计入熔断器的下游系统级故障。
// 已编码的 TooManyRequests 业务限频表示下游正常处理请求，返回 false。
// 仅 codes.Unavailable、codes.DeadlineExceeded、codes.Internal、codes.ResourceExhausted 视为系统故障；
// 其余业务状态码（如 InvalidArgument、NotFound、PermissionDenied、Unauthenticated、AlreadyExists 等）返回 false。
func IsSystemFailure(err error) bool {
	if err == nil {
		return false
	}
	if bizCode, _, isBiz := xerr.ParseGrpcBizError(status.Convert(err).Message()); isBiz && bizCode == xerr.TooManyRequests {
		return false
	}
	code := status.Code(err)
	switch code {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Internal, codes.ResourceExhausted:
		return true
	default:
		return false
	}
}
