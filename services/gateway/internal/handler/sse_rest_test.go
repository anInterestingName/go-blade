package handler

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/errorlog"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/pkg/sse"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/trace"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/zeromicro/go-zero/rest"
)

func TestGatewayRealGoZeroSSEServerIsolationAndWriteDeadline(t *testing.T) {
	// 分配空闲端口，运行真实 go-zero rest.Server（非 httptest.Recorder）验证真实网络栈行为。
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen free port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	conf := rest.RestConf{
		Host:         "127.0.0.1",
		Port:         port,
		Timeout:      500, // 500ms 短超时，用于验证普通路由被 TimeoutHandler 拦截且 SSE 存活超过 Timeout/WriteTimeout。
		CpuThreshold: 900, // 模拟生产 YAML 默认值，验证 SheddingHandler 不会再套 WithCodeResponseWriter。
		Middlewares: rest.MiddlewaresConf{
			Trace:      true,
			Log:        true,
			Prometheus: true,
			MaxConns:   true,
			Breaker:    true,
			Shedding:   true,
			Timeout:    true,
			Recover:    true,
			Metrics:    true,
			MaxBytes:   true,
			Gunzip:     true,
		},
	}
	conf.Telemetry.Disabled = true
	ConfigureGatewayRestConf(&conf)

	srv := rest.MustNewServer(conf, WithGatewaySSERouter())
	hub := sse.NewHub(sse.WithHeartbeatInterval(5 * time.Second))
	svcCtx := &svc.ServiceContext{
		SSEHub:        hub,
		AuditRecorder: auditlog.NewMemoryRecorder(),
		ErrorRecorder: errorlog.NewMemoryRecorder(),
	}

	// 串联代表性网关自研中间件链，验证完整生产链下 Unwrap() 与 SetWriteDeadline 仍全部透传。
	srv.Use(trace.TraceMiddleware("service-gateway"))
	srv.Use(metrics.MetricsMiddleware("service-gateway"))
	srv.Use(httpAccessLogMiddleware(svcCtx, nil))
	srv.Use(auditlog.AuditMiddleware("service-gateway", svcCtx.AuditRecorder))
	srv.Use(errorlog.ErrorLogMiddleware("service-gateway", svcCtx.ErrorRecorder))

	deadlineErrCh := make(chan error, 1)
	streamReadyCh := make(chan struct{}, 1)

	srv.AddRoute(rest.Route{
		Method: http.MethodGet,
		Path:   "/blade-desk/notice/list",
		Handler: func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-time.After(1200 * time.Millisecond):
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("unexpected"))
			case <-r.Context().Done():
			}
		},
	})

	sseHandler := handleNoticeSSEStream(svcCtx)
	srv.AddRoute(rest.Route{
		Method: http.MethodGet,
		Path:   "/blade-realtime/stream",
		Handler: func(w http.ResponseWriter, r *http.Request) {
			// 在真实 go-zero 中间件链内直接验证 ResponseController.SetWriteDeadline 不再返回 http.ErrNotSupported。
			rc := http.NewResponseController(w)
			errClear := rc.SetWriteDeadline(time.Time{})
			errSet := rc.SetWriteDeadline(time.Now().Add(10 * time.Second))
			errReset := rc.SetWriteDeadline(time.Time{})
			deadlineErrCh <- errors.Join(errClear, errSet, errReset)

			ctx := tenant.WithTenant(r.Context(), "000000")
			ctx = jwt.WithClaims(ctx, &jwt.BladeClaims{
				TenantID:  "000000",
				UserID:    1001,
				SessionID: "sess-real-gz",
			})
			select {
			case streamReadyCh <- struct{}{}:
			default:
			}
			sseHandler(w, r.WithContext(ctx))
		},
	})

	httpServerCh := make(chan *http.Server, 1)
	serverDone := make(chan struct{})
	go func() {
		defer close(serverDone)
		srv.StartWithOpts(func(s *http.Server) {
			httpServerCh <- s
		})
	}()

	var httpSrv *http.Server
	select {
	case httpSrv = <-httpServerCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for go-zero http.Server startup")
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(ctx)
		srv.Stop()
		<-serverDone
	}()

	// 1. 断言全局 http.Server ReadTimeout / WriteTimeout 保持正常短边界，未被 31m 污染。
	if httpSrv.ReadTimeout <= 0 || httpSrv.ReadTimeout > 5*time.Second {
		t.Fatalf("unexpected ReadTimeout: %v (want (0, 5s])", httpSrv.ReadTimeout)
	}
	if httpSrv.WriteTimeout <= 0 || httpSrv.WriteTimeout > 5*time.Second {
		t.Fatalf("unexpected WriteTimeout: %v (want (0, 5s])", httpSrv.WriteTimeout)
	}

	baseURL := fmt.Sprintf("http://127.0.0.1:%d", port)
	waitReady(t, baseURL+"/blade-desk/notice/list", httpSrv)

	// 2. 普通慢路由应被 500ms 短超时拦截（503 Request Timeout）。
	listResp, err := http.Get(baseURL + "/blade-desk/notice/list")
	if err != nil {
		t.Fatalf("GET notice/list failed: %v", err)
	}
	_ = listResp.Body.Close()
	if listResp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("GET notice/list status = %d, want %d (timeout)", listResp.StatusCode, http.StatusServiceUnavailable)
	}

	// 3. SSE 路由：故意不传 Accept: text/event-stream，验证 WithGatewaySSERouter 仍可绕过 TimeoutHandler。
	streamCtx, streamCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer streamCancel()
	req, _ := http.NewRequestWithContext(streamCtx, http.MethodGet, baseURL+"/blade-realtime/stream", nil)
	streamResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET realtime/stream failed: %v", err)
	}
	defer streamResp.Body.Close()
	if streamResp.StatusCode != http.StatusOK {
		t.Fatalf("GET realtime/stream status = %d, want 200", streamResp.StatusCode)
	}

	// 4. 断言真实 go-zero 链路下 SetWriteDeadline 返回 nil。
	select {
	case dlErr := <-deadlineErrCh:
		if dlErr != nil {
			t.Fatalf("ResponseController.SetWriteDeadline failed under real go-zero server: %v", dlErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for SetWriteDeadline check")
	}

	// 5. 断言 SSE 存活时间（750ms > 500ms Timeout 且 > 550ms WriteTimeout）后仍能正常收到推送事件帧。
	<-streamReadyCh
	reader := bufio.NewReader(streamResp.Body)
	waitForEvent(t, reader, "connected")

	time.Sleep(750 * time.Millisecond)
	delivered := hub.SendToUser("000000", 1001, sse.Event{Event: "notice.published", Data: map[string]string{"id": "1"}})
	if delivered != 1 {
		t.Fatalf("expected 1 SSE delivery after normal timeout elapsed, got %d", delivered)
	}
	waitForEvent(t, reader, "notice.published")
}

func waitReady(t *testing.T, _ string, srv *http.Server) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", srv.Addr, 50*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("server %s not ready in time", srv.Addr)
}

func waitForEvent(t *testing.T, reader *bufio.Reader, wantEvent string) {
	t.Helper()
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("reading SSE stream for %q failed: %v", wantEvent, err)
		}
		if strings.TrimSpace(line) == "event: "+wantEvent {
			return
		}
	}
}
