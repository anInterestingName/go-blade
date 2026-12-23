package metrics

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMessagingAndSSEMetrics_LowCardinalityAndExposure(t *testing.T) {
	c := NewCollector()

	c.SetSSEConnectionsActive("gateway", 12)
	c.RecordSSEEvent("gateway", "payment.updated", SSEEventResultDelivered)
	c.RecordSSEEvent("gateway", "unknown-dynamic-event-12345", "unexpected")
	c.RecordSSEDisconnect("gateway", SSEDisconnectSessionRevoked)
	c.RecordSSEDisconnect("gateway", "weird-reason")
	c.RecordNotifEvent("commerce.refund.pending", NotifEventResultAccepted)
	c.RecordNotifEvent("commerce.refund.result", NotifEventResultDuplicate)
	c.RecordNotifEvent("commerce.refund.result", "unknown")
	c.RecordNotifEvent("custom.unbounded.event.99999", NotifEventResultAccepted)
	c.RecordNotifEvent("", NotifEventResultFailed)
	c.RecordNotifDelivery("EMAIL", NotifDeliveryStatusSent, 120*time.Millisecond)
	c.RecordNotifDelivery("WEBHOOK", NotifDeliveryStatusDeadLetter, 2*time.Second)
	c.ObserveNotifDeliveryDuration("INBOX", 5*time.Millisecond)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	c.Handler().ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code)

	body := rec.Body.String()
	for _, metricName := range []string{
		"blade_sse_connections_active",
		"blade_sse_events_total",
		"blade_sse_disconnects_total",
		"blade_notif_events_total",
		"blade_notif_deliveries_total",
		"blade_notif_delivery_duration_seconds",
	} {
		assert.Contains(t, body, metricName)
	}
	assert.Contains(t, body, `blade_sse_connections_active{service="gateway"} 12`)
	assert.Contains(t, body, `blade_sse_events_total{event="payment.updated",result="delivered",service="gateway"} 1`)
	assert.Contains(t, body, `blade_sse_events_total{event="other",result="other",service="gateway"} 1`)
	assert.Contains(t, body, `blade_sse_disconnects_total{reason="session_revoked",service="gateway"} 1`)
	assert.Contains(t, body, `blade_sse_disconnects_total{reason="other",service="gateway"} 1`)
	assert.Contains(t, body, `blade_notif_events_total{event_code="commerce.refund.pending",result="accepted"} 1`)
	assert.Contains(t, body, `blade_notif_events_total{event_code="commerce.refund.result",result="duplicate"} 1`)
	assert.Contains(t, body, `blade_notif_events_total{event_code="other",result="accepted"} 1`)
	assert.Contains(t, body, `blade_notif_events_total{event_code="other",result="failed"} 1`)
	assert.Contains(t, body, `blade_notif_deliveries_total{channel="email",status="sent"} 1`)
	assert.Contains(t, body, `blade_notif_deliveries_total{channel="webhook",status="dead_letter"} 1`)
	assert.Contains(t, body, `blade_notif_delivery_duration_seconds_count{channel="inbox"} 1`)
}
