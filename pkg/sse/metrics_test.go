package sse

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/pkg/tenant"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHubMetrics_ActiveEventsAndDisconnectReasons(t *testing.T) {
	col := metrics.NewCollector()
	hub := NewHub(
		WithServiceName("gateway"),
		WithMetricsCollector(col),
		WithMaxConnsPerUser(2),
		WithHeartbeatInterval(time.Hour),
	)

	// 1. 注册 3 条同用户连接 -> 淘汰最老连接（conn_limit + resync evicted），活跃保持 2。
	c1, u1 := hub.RegisterWithSession("000000", 42, "s1")
	defer u1()
	_, u2 := hub.RegisterWithSession("000000", 42, "s2")
	defer u2()
	_, u3 := hub.RegisterWithSession("000000", 42, "s3")
	defer u3()
	<-c1.Done
	assert.Equal(t, 2, hub.ClientCount())

	// 2. 定向单播 -> delivered。
	assert.Equal(t, 2, hub.SendToUser("000000", 42, Event{Event: "payment.updated", Data: "{}"}))

	// 3. 精准踢线 -> session_revoked + session.revoked delivered。
	assert.Equal(t, 1, hub.DisconnectSession("000000", 42, "s2", "logout"))

	// 4. 慢消费者缓冲满 -> dropped + slow_consumer。
	slowClient, uSlow := hub.RegisterWithSession("000000", 99, "slow")
	defer uSlow()
	for range cap(slowClient.Events) {
		slowClient.Events <- Event{Event: "inbox.message", Data: "{}"}
	}
	assert.Equal(t, 0, hub.SendToUser("000000", 99, Event{Event: "inbox.message", Data: "{}"}))

	// 5. StreamHandler 到达 Deadline -> ttl_rotate。
	streamCtx, cancel := context.WithTimeout(
		tenant.WithTenant(jwt.WithClaims(context.Background(), &jwt.BladeClaims{TenantID: "000000", UserID: 100}), "000000"),
		40*time.Millisecond,
	)
	defer cancel()
	req := httptest.NewRequest(http.MethodGet, "/blade-realtime/stream", nil).WithContext(streamCtx)
	rec := httptest.NewRecorder()
	hub.StreamHandler()(rec, req)

	metricsRec := httptest.NewRecorder()
	col.Handler().ServeHTTP(metricsRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := metricsRec.Body.String()
	require.Contains(t, body, `blade_sse_events_total{event="resync",result="evicted",service="gateway"} 1`)
	require.Contains(t, body, `blade_sse_events_total{event="payment.updated",result="delivered",service="gateway"} 2`)
	require.Contains(t, body, `blade_sse_events_total{event="inbox.message",result="dropped",service="gateway"} 1`)
	require.Contains(t, body, `blade_sse_events_total{event="connected",result="delivered",service="gateway"} 1`)
	require.Contains(t, body, `blade_sse_disconnects_total{reason="conn_limit",service="gateway"} 1`)
	require.Contains(t, body, `blade_sse_disconnects_total{reason="session_revoked",service="gateway"} 1`)
	require.Contains(t, body, `blade_sse_disconnects_total{reason="slow_consumer",service="gateway"} 1`)
	require.Contains(t, body, `blade_sse_disconnects_total{reason="ttl_rotate",service="gateway"} 1`)
}
