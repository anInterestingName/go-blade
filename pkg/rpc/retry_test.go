// Package rpc 验证调用级重试控制兼容默认策略、超时与熔断结果记录。
package rpc

import (
	"context"
	"testing"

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
