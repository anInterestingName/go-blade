package serviceboot

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/pkg/mq"
	pkgtrace "github.com/go-blade/pkg/trace"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/core/service"
	zerotrace "github.com/zeromicro/go-zero/core/trace"
	"github.com/zeromicro/go-zero/rest"
	"go.opentelemetry.io/otel"
	"google.golang.org/grpc"
	"gorm.io/gorm"
)

func TestResolveTraceServiceName(t *testing.T) {
	require.Equal(t, "custom-telemetry", ResolveTraceServiceName(" custom-telemetry ", "ai"))
	require.Equal(t, "service-ai", ResolveTraceServiceName("", "ai"))
	require.Equal(t, "service-vpn", ResolveTraceServiceName("   ", "vpn"))
}

func TestRPCServiceConfig_Validate(t *testing.T) {
	var valid RPCServiceConfig
	valid.DB.DSN = "postgres://blade:secret@127.0.0.1:5432/blade?sslmode=disable"
	require.NoError(t, valid.Validate())
	var bad RPCServiceConfig
	bad.DB.Driver = "unsupported-driver"
	require.Error(t, bad.Validate())
}

func TestRunRPCService_LifecycleAndSQLDBClose(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)

	broker := mq.NewMemoryBroker(mq.Config{})
	var cleaned atomic.Bool
	var extraStopped atomic.Bool

	runCtx, cancel := context.WithCancel(t.Context())
	defer cancel()

	// 查找可用空闲端口供 go-zero rest.Server 监听
	probeLis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	probePort := probeLis.Addr().(*net.TCPAddr).Port
	require.NoError(t, probeLis.Close())

	base := config.BaseServiceConfig{
		RestConf: rest.RestConf{
			ServiceConf: service.ServiceConf{Name: "test-rpc"},
			Host:        "127.0.0.1",
			Port:        probePort,
		},
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- RunRPCService(runCtx, "ai", base, func(_ context.Context, checks *health.Checker, lc *lifecycle.Manager) (RPCEndpoint, RPCServiceHooks, error) {
			lis, err := ListenRPC("127.0.0.1:0", "127.0.0.1:0")
			if err != nil {
				return RPCEndpoint{}, RPCServiceHooks{}, err
			}
			srv := grpc.NewServer()
			health.RegisterGRPCHealthServer(srv, checks)
			lc.Register("extra-worker", lifecycle.PhaseBackgroundWorker, func(context.Context) error {
				extraStopped.Store(true)
				return nil
			})
			return RPCEndpoint{Server: srv, Listener: lis}, RPCServiceHooks{
				DB:           db,
				DBDriverName: "sqlite",
				MQBroker:     broker,
				Cleanup:      func() { cleaned.Store(true) },
			}, nil
		})
	}()

	time.Sleep(150 * time.Millisecond)
	cancel()

	select {
	case runErr := <-errCh:
		require.NoError(t, runErr)
	case <-time.After(5 * time.Second):
		t.Fatal("RunRPCService did not shut down cleanly")
	}

	require.True(t, extraStopped.Load(), "lifecycle extra hook must run")
	require.True(t, cleaned.Load(), "Cleanup callback must run")
	require.Error(t, sqlDB.Ping(), "sqlDB must be closed on shutdown")
}

func TestRunRPCService_BuildFailureCleansResources(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)

	var cleaned atomic.Bool
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	runErr := RunRPCService(t.Context(), "auth", config.BaseServiceConfig{}, func(context.Context, *health.Checker, *lifecycle.Manager) (RPCEndpoint, RPCServiceHooks, error) {
		return RPCEndpoint{Listener: lis}, RPCServiceHooks{
			DB:      db,
			Cleanup: func() { cleaned.Store(true) },
		}, errors.New("boom")
	})
	require.ErrorContains(t, runErr, "boom")
	require.True(t, cleaned.Load())
	require.Error(t, sqlDB.Ping())
}

func TestMustNewRESTServer_DisablesGoZeroTraceAgent(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")

	var traceRequests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		_ = r.Body.Close()
		if r.Method == http.MethodPost && r.URL.Path == "/v1/traces" {
			traceRequests.Add(1)
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	prevErrHandler := otel.GetErrorHandler()
	var otelErrors atomic.Int32
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(error) {
		otelErrors.Add(1)
	}))
	t.Cleanup(func() {
		otel.SetErrorHandler(prevErrHandler)
	})

	holder, err := pkgtrace.InitTracer(pkgtrace.Config{
		ServiceName: "service-test",
		Endpoint:    srv.URL + "/v1/traces",
		Sampler:     1.0,
	})
	require.NoError(t, err)
	require.NotNil(t, holder)

	expectedTP := otel.GetTracerProvider()

	probeLis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	probePort := probeLis.Addr().(*net.TCPAddr).Port
	require.NoError(t, probeLis.Close())

	restConf := rest.RestConf{
		ServiceConf: service.ServiceConf{
			Name: "test-rest",
			Telemetry: zerotrace.Config{
				Name:     "service-test",
				Endpoint: srv.URL + "/v1/traces",
				Sampler:  1.0,
				Batcher:  "otlphttp",
				Disabled: false,
			},
		},
		Host: "127.0.0.1",
		Port: probePort,
	}

	web := MustNewRESTServer(restConf)
	t.Cleanup(web.Stop)

	require.Same(t, expectedTP, otel.GetTracerProvider())
	require.False(t, restConf.Telemetry.Disabled)

	_, span := pkgtrace.StartSpan(t.Context(), "rest-server-trace-check")
	span.End()

	require.NoError(t, holder.Shutdown(t.Context()))
	require.GreaterOrEqual(t, traceRequests.Load(), int32(1))
	require.Zero(t, otelErrors.Load())
}

func TestRunRPCService_ExportsOTLPFullURLWithoutGoZeroConflict(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")

	var traceRequests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		_ = r.Body.Close()
		if r.Method == http.MethodPost && r.URL.Path == "/v1/traces" {
			traceRequests.Add(1)
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	prevErrHandler := otel.GetErrorHandler()
	var otelErrors atomic.Int32
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(error) {
		otelErrors.Add(1)
	}))
	t.Cleanup(func() {
		otel.SetErrorHandler(prevErrHandler)
	})

	probeLis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	probePort := probeLis.Addr().(*net.TCPAddr).Port
	require.NoError(t, probeLis.Close())

	base := config.BaseServiceConfig{
		RestConf: rest.RestConf{
			ServiceConf: service.ServiceConf{
				Name: "ai-api",
				Telemetry: zerotrace.Config{
					Name:     "service-ai",
					Endpoint: srv.URL + "/v1/traces",
					Sampler:  1.0,
					Batcher:  "otlphttp",
				},
			},
			Host: "127.0.0.1",
			Port: probePort,
		},
	}

	runCtx, cancel := context.WithCancel(t.Context())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- RunRPCService(runCtx, "ai", base, func(_ context.Context, checks *health.Checker, _ *lifecycle.Manager) (RPCEndpoint, RPCServiceHooks, error) {
			lis, err := ListenRPC("127.0.0.1:0", "127.0.0.1:0")
			if err != nil {
				return RPCEndpoint{}, RPCServiceHooks{}, err
			}
			srv := grpc.NewServer()
			health.RegisterGRPCHealthServer(srv, checks)
			_, span := pkgtrace.StartSpan(t.Context(), "rpc-service-boot-span")
			span.End()
			return RPCEndpoint{Server: srv, Listener: lis}, RPCServiceHooks{}, nil
		})
	}()

	time.Sleep(150 * time.Millisecond)
	cancel()

	select {
	case runErr := <-errCh:
		require.NoError(t, runErr)
	case <-time.After(5 * time.Second):
		t.Fatal("RunRPCService did not shut down cleanly")
	}

	require.GreaterOrEqual(t, traceRequests.Load(), int32(1))
	require.Zero(t, otelErrors.Load())
}
