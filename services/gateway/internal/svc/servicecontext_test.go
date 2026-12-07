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

func startTestGRPCListener(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = lis.Close() })

	grpcSrv := pkgrpc.NewServer()
	vpnv1.RegisterVPNServiceServer(grpcSrv, &vpnv1.UnimplementedVPNServiceServer{})
	go func() { _ = grpcSrv.Serve(lis) }()
	t.Cleanup(grpcSrv.Stop)
	return lis.Addr().String()
}

// TestNewServiceContext_ReadinessOnlyTracksCoreAuthUpstreams 验证网关就绪探针仅监控核心认证鉴权上游，不强绑定业务资源服务。
func TestNewServiceContext_ReadinessOnlyTracksCoreAuthUpstreams(t *testing.T) {
	t.Run("core_auth_and_system_registered", func(t *testing.T) {
		authAddr := startTestGRPCListener(t)
		systemAddr := startTestGRPCListener(t)
		disabled := false
		cfg := config.Config{
			Auth: config.AuthConfig{AccessSecret: "gateway-svc-test-secret-key"},
			MQ:   mq.Config{Enabled: &disabled},
			Upstreams: config.UpstreamConfig{
				Auth:   pkgrpc.ClientConfig{Target: authAddr, Timeout: 2000},
				System: pkgrpc.ClientConfig{Target: systemAddr, Timeout: 2000},
			},
		}
		s := NewServiceContext(cfg)
		t.Cleanup(s.Close)

		report, err := s.HealthChecker.Check(context.Background())
		require.NoError(t, err)
		assert.Equal(t, health.StatusUp, report.Status)
		assert.Equal(t, health.StatusUp, report.Components["upstream-auth"])
		assert.Equal(t, health.StatusUp, report.Components["upstream-system"])

		// 关闭连接后，auth 与 system 探针应感知连接处于 Shutdown 状态并报告 DOWN
		s.Close()
		downReport, downErr := s.HealthChecker.Check(context.Background())
		require.Error(t, downErr)
		assert.Equal(t, health.StatusDown, downReport.Status)
		assert.Contains(t, downReport.Components["upstream-auth"], health.StatusDown)
		assert.Contains(t, downReport.Components["upstream-system"], health.StatusDown)
	})

	t.Run("business_resource_upstreams_excluded", func(t *testing.T) {
		addr := startTestGRPCListener(t)
		disabled := false
		cfg := config.Config{
			CommerceTenantID: "000000",
			Auth:             config.AuthConfig{AccessSecret: "gateway-svc-test-secret-key"},
			MQ:               mq.Config{Enabled: &disabled},
			Upstreams: config.UpstreamConfig{
				Desk:     pkgrpc.ClientConfig{Target: addr, Timeout: 2000},
				Resource: pkgrpc.ClientConfig{Target: addr, Timeout: 2000},
				AI:       pkgrpc.ClientConfig{Target: addr, Timeout: 2000},
				Commerce: pkgrpc.ClientConfig{Target: addr, Timeout: 2000},
				VPN:      pkgrpc.ClientConfig{Target: addr, Timeout: 2000},
			},
		}
		s := NewServiceContext(cfg)
		t.Cleanup(s.Close)

		require.NotNil(t, s.DeskClient)
		require.NotNil(t, s.ResourceClient)
		require.NotNil(t, s.AIClient)
		require.NotNil(t, s.CommerceClient)
		require.NotNil(t, s.VPNClient)

		report, err := s.HealthChecker.Check(context.Background())
		require.NoError(t, err)
		assert.Equal(t, health.StatusUp, report.Status)
		for _, excluded := range []string{"upstream-desk", "upstream-resource", "upstream-ai", "upstream-commerce", "upstream-vpn"} {
			_, exists := report.Components[excluded]
			assert.False(t, exists, "%s should not be registered on gateway readiness probe", excluded)
		}

		// 关闭业务资源上游连接不影响网关基础就绪状态
		s.Close()
		afterClose, afterErr := s.HealthChecker.Check(context.Background())
		require.NoError(t, afterErr)
		assert.Equal(t, health.StatusUp, afterClose.Status)
	})

	t.Run("invalid_vpn_target_does_not_degrade_readiness", func(t *testing.T) {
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

		assert.Nil(t, s.VPNClient)
		report, err := s.HealthChecker.Check(context.Background())
		require.NoError(t, err)
		assert.Equal(t, health.StatusUp, report.Status)
		_, exists := report.Components["upstream-vpn"]
		assert.False(t, exists)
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
