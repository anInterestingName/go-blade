package httpclient

import (
	"errors"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

type rejectedTransport struct{}

func (rejectedTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errors.New("sensitive transport diagnostic")
}

// TestDoWithRouteRedactsVPNAccount 验证动态路径、查询和错误原文不会进入出站 Span。
func TestDoWithRouteRedactsVPNAccount(t *testing.T) {
	previous := otel.GetTracerProvider()
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	otel.SetTracerProvider(provider)
	t.Cleanup(func() {
		otel.SetTracerProvider(previous)
		_ = provider.Shutdown(t.Context())
	})

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://panel.invalid/api/user/private-name?key=private-token", nil)
	require.NoError(t, err)
	client := NewClient(Config{}, &http.Client{Transport: rejectedTransport{}})
	_, err = client.DoWithRoute(req, "/api/user/:username")
	require.Error(t, err)
	require.ErrorContains(t, err, "sensitive transport diagnostic")
	ended := recorder.Ended()
	require.Len(t, ended, 1)
	require.Equal(t, "http.client/GET /api/user/:username", ended[0].Name())
	require.NotContains(t, ended[0].Status().Description, "sensitive")
	require.NotContains(t, ended[0].Attributes(), req.URL.String())
	for _, attr := range ended[0].Attributes() {
		require.NotContains(t, attr.Value.Emit(), "private-")
	}
	for _, event := range ended[0].Events() {
		for _, attr := range event.Attributes {
			require.NotContains(t, attr.Value.Emit(), "private-")
			require.NotContains(t, attr.Value.Emit(), "sensitive")
		}
	}
}
