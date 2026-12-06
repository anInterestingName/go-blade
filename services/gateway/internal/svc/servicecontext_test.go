// Package svc 提供网关服务上下文初始化、健康探针与幂等关闭的单元测试。
package svc

import (
	"context"
	"net"
	"sync/atomic"
	"testing"

	vpnv1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/mq"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type countingBroker struct {
	closeCalls atomic.Int32
}

func (b *countingBroker) Publish(context.Context, string, any, ...mq.PublishOption) error {
	return nil
}

func (b *countingBroker) Subscribe(string, mq.HandlerFunc, ...mq.SubscribeOption) error {
	return nil
}

func (b *countingBroker) Close(context.Context) error {
	b.closeCalls.Add(1)
	return nil
}

// TestNewServiceContext_VPNHealthProbe 验证启用 VPN 上游时就绪探针会注册 upstream-vpn 检查项，未启用时不注册。
func TestNewServiceContext_VPNHealthProbe(t *testing.T) {
	t.Run("disabled_omits_upstream_vpn", func(t *testing.T) {
		disabled := false
		cfg := config.Config{
			Auth: config.AuthConfig{AccessSecret: "gateway-svc-test-secret-key"},
			MQ:   mq.Config{Enabled: &disabled},
		}
		s := NewServiceContext(cfg)
		t.Cleanup(s.Close)

		report, err := s.HealthChecker.Check(context.Background())
		require.NoError(t, err)
		assert.Equal(t, health.StatusUp, report.Status)
		_, exists := report.Components["upstream-vpn"]
		assert.False(t, exists, "upstream-vpn should not be registered when VPN target is empty")
	})

	t.Run("enabled_registers_upstream_vpn", func(t *testing.T) {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer lis.Close()

		grpcSrv := pkgrpc.NewServer()
		vpnv1.RegisterVPNServiceServer(grpcSrv, &vpnv1.UnimplementedVPNServiceServer{})
		go func() { _ = grpcSrv.Serve(lis) }()
		t.Cleanup(grpcSrv.Stop)

		disabled := false
		cfg := config.Config{
			Auth: config.AuthConfig{AccessSecret: "gateway-svc-test-secret-key"},
			MQ:   mq.Config{Enabled: &disabled},
			Upstreams: config.UpstreamConfig{
				VPN: pkgrpc.ClientConfig{
					Target:  lis.Addr().String(),
					Timeout: 2000,
				},
			},
		}
		s := NewServiceContext(cfg)
		t.Cleanup(s.Close)

		require.NotNil(t, s.VPNClient)
		report, err := s.HealthChecker.Check(context.Background())
		require.NoError(t, err)
		assert.Equal(t, health.StatusUp, report.Status)
		assert.Equal(t, health.StatusUp, report.Components["upstream-vpn"])

		// 关闭连接后，upstream-vpn 探针应感知连接处于 Shutdown 状态并报告 DOWN
		s.Close()
		downReport, downErr := s.HealthChecker.Check(context.Background())
		require.Error(t, downErr)
		assert.Equal(t, health.StatusDown, downReport.Status)
		assert.Contains(t, downReport.Components["upstream-vpn"], health.StatusDown)
	})

	t.Run("dial_failure_marks_upstream_vpn_down", func(t *testing.T) {
		disabled := false
		cfg := config.Config{
			Auth: config.AuthConfig{AccessSecret: "gateway-svc-test-secret-key"},
			MQ:   mq.Config{Enabled: &disabled},
			Upstreams: config.UpstreamConfig{
				VPN: pkgrpc.ClientConfig{
					Target: "passthrough://\x00invalid",
				},
			},
		}
		s := NewServiceContext(cfg)
		t.Cleanup(s.Close)

		report, err := s.HealthChecker.Check(context.Background())
		require.Error(t, err)
		assert.Equal(t, health.StatusDown, report.Status)
		assert.Contains(t, report.Components["upstream-vpn"], health.StatusDown)
	})
}

// TestServiceContext_CloseIdempotent 验证重复调用 ServiceContext.Close 仅执行一次底层资源释放。
func TestServiceContext_CloseIdempotent(t *testing.T) {
	broker := &countingBroker{}
	cfg := config.Config{
		Auth: config.AuthConfig{AccessSecret: "gateway-svc-test-secret-key"},
	}
	s := NewServiceContext(cfg, broker)

	s.Close()
	s.Close()
	s.Close()

	assert.Equal(t, int32(1), broker.closeCalls.Load(), "ServiceContext.Close must be idempotent")

	var nilCtx *ServiceContext
	assert.NotPanics(t, func() {
		nilCtx.Close()
	})
}
