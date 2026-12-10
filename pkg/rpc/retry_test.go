// Package rpc 验证调用级重试控制兼容默认策略、超时与熔断结果记录。
package rpc

import (
	"context"
	"testing"
	"time"

	"github.com/go-blade/pkg/xerr"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestClientRateLimitDoesNotTripCircuitBreaker 验证连续验证码限频保持客户端可用，底层资源故障仍触发熔断。
func TestClientRateLimitDoesNotTripCircuitBreaker(t *testing.T) {
	breaker := NewCircuitBreaker(BreakerConfig{FailureThreshold: 2})
	interceptor := ClientResilienceInterceptor(ClientConfig{MaxRetries: 2, Breaker: breaker})
	limited := xerr.ToGrpcError(xerr.NewCodeError(xerr.TooManyRequests, "验证码发送过于频繁，请稍后重试"))
	calls := 0
	for range 6 {
		err := interceptor(t.Context(), "/auth.AuthService/SendEmailCode", nil, nil, nil, func(ctx context.Context, method string, req, reply any, connection *grpc.ClientConn, options ...grpc.CallOption) error {
			calls++
			return limited
		})
		require.Same(t, limited, err)
	}
	require.Equal(t, 6, calls)
	require.Equal(t, StateClosed, breaker.State())
	for range 2 {
		breaker.RecordResult(status.Error(codes.ResourceExhausted, "internal resource pool exhausted"))
	}
	require.Equal(t, StateOpen, breaker.State())
}

// TestWithoutRetry 验证单次调用关闭重试且不影响同一客户端后续调用的默认重试策略。
func TestWithoutRetry(t *testing.T) {
	breaker := NewCircuitBreaker(BreakerConfig{})
	interceptor := ClientResilienceInterceptor(ClientConfig{MaxRetries: 2, Timeout: 1000, Breaker: breaker})
	original := status.Error(codes.Unavailable, "downstream unavailable")
	for _, test := range []struct {
		name     string
		options  []grpc.CallOption
		attempts int
	}{
		{"disabled", []grpc.CallOption{grpc.WaitForReady(false), WithoutRetry()}, 1},
		{"default", []grpc.CallOption{grpc.WaitForReady(false)}, 3},
	} {
		t.Run(test.name, func(t *testing.T) {
			calls := 0
			err := interceptor(t.Context(), "/example.Service/Call", nil, nil, nil, func(ctx context.Context, method string, req, reply any, connection *grpc.ClientConn, options ...grpc.CallOption) error {
				calls++
				_, hasDeadline := ctx.Deadline()
				require.True(t, hasDeadline)
				require.Len(t, options, len(test.options))
				return original
			}, test.options...)
			require.Same(t, original, err)
			require.Equal(t, test.attempts, calls)
		})
	}
}

// TestClientResilienceInterceptor_JitteredBackoffAndCancel 验证 Unavailable 重试具备 15-50ms 抖动退避，且取消上下文立即终止等待。
func TestClientResilienceInterceptor_JitteredBackoffAndCancel(t *testing.T) {
	interceptor := ClientResilienceInterceptor(ClientConfig{MaxRetries: 2, DisableBreaker: true})
	unavail := status.Error(codes.Unavailable, "downstream unavailable")

	var timestamps []time.Time
	err := interceptor(t.Context(), "/example.Service/Jitter", nil, nil, nil, func(ctx context.Context, method string, req, reply any, connection *grpc.ClientConn, options ...grpc.CallOption) error {
		timestamps = append(timestamps, time.Now())
		return unavail
	})
	require.Same(t, unavail, err)
	require.Len(t, timestamps, 3)
	for i := 1; i < len(timestamps); i++ {
		gap := timestamps[i].Sub(timestamps[i-1])
		require.GreaterOrEqual(t, gap, 13*time.Millisecond, "retry backoff must be at least ~15ms")
	}

	// 验证退避期间取消 Context 会立即退出并停止后续重试
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	calls := 0
	start := time.Now()
	err = interceptor(ctx, "/example.Service/CancelBackoff", nil, nil, nil, func(callCtx context.Context, method string, req, reply any, connection *grpc.ClientConn, options ...grpc.CallOption) error {
		calls++
		time.AfterFunc(2*time.Millisecond, cancel)
		return unavail
	})
	require.Equal(t, 1, calls)
	require.Equal(t, codes.Canceled, status.Code(err))
	require.Less(t, time.Since(start), 45*time.Millisecond)
}

// TestClientResilienceInterceptor_BackoffCancelDoesNotRecordBreakerSuccess 验证退避期取消 Context 时不会将下游 Unavailable 误记为熔断成功。
func TestClientResilienceInterceptor_BackoffCancelDoesNotRecordBreakerSuccess(t *testing.T) {
	unavail := status.Error(codes.Unavailable, "downstream unavailable")

	t.Run("StateClosed", func(t *testing.T) {
		breaker := NewCircuitBreaker(BreakerConfig{FailureThreshold: 2, OpenTimeout: 100 * time.Millisecond})
		interceptor := ClientResilienceInterceptor(ClientConfig{MaxRetries: 2, Breaker: breaker})

		// 先记 1 次失败，熔断器仍处于闭合态。
		breaker.RecordFailure()
		require.Equal(t, StateClosed, breaker.State())

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		err := interceptor(ctx, "/example.Service/ClosedCancelBackoff", nil, nil, nil, func(callCtx context.Context, method string, req, reply any, connection *grpc.ClientConn, options ...grpc.CallOption) error {
			time.AfterFunc(2*time.Millisecond, cancel)
			return unavail
		})
		require.Equal(t, codes.Canceled, status.Code(err))
		require.Equal(t, StateOpen, breaker.State())
	})

	t.Run("StateHalfOpen", func(t *testing.T) {
		breaker := NewCircuitBreaker(BreakerConfig{
			FailureThreshold: 1,
			OpenTimeout:      20 * time.Millisecond,
			HalfOpenMaxCalls: 1,
		})
		interceptor := ClientResilienceInterceptor(ClientConfig{MaxRetries: 2, Breaker: breaker})

		breaker.RecordFailure()
		require.Equal(t, StateOpen, breaker.State())
		time.Sleep(25 * time.Millisecond)
		require.Equal(t, StateHalfOpen, breaker.State())

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		err := interceptor(ctx, "/example.Service/HalfOpenCancelBackoff", nil, nil, nil, func(callCtx context.Context, method string, req, reply any, connection *grpc.ClientConn, options ...grpc.CallOption) error {
			time.AfterFunc(2*time.Millisecond, cancel)
			return unavail
		})
		require.Equal(t, codes.Canceled, status.Code(err))
		require.Equal(t, StateOpen, breaker.State())
	})
}
