package httputil

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type deadlineRecorder struct {
	*httptest.ResponseRecorder
	deadlineSet bool
}

func (d *deadlineRecorder) SetWriteDeadline(time.Time) error {
	d.deadlineSet = true
	return nil
}

func TestStatusWriter_FlushAndUnwrap(t *testing.T) {
	base := &deadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
	sw := NewStatusWriter(base)

	rc := http.NewResponseController(sw)
	require.NoError(t, rc.SetWriteDeadline(time.Now().Add(time.Second)))
	assert.True(t, base.deadlineSet, "http.ResponseController 应通过 Unwrap 访问底层 SetWriteDeadline")

	require.NoError(t, rc.Flush())
	assert.True(t, base.Flushed, "Flush 应透传到底层 ResponseWriter")

	sw.Flush()
	sw.WriteHeader(http.StatusAccepted)
	assert.Equal(t, http.StatusAccepted, sw.StatusCode())
	assert.True(t, sw.Written())
	assert.Same(t, base, sw.Unwrap())
}

func TestExtractClientIP_TrustBoundary(t *testing.T) {
	cases := []struct {
		name  string
		peer  string
		xff   string
		xrip  string
		cidrs []string
		want  string
	}{
		{
			name:  "untrusted peer ignores XFF",
			peer:  "192.0.2.1:99",
			xff:   "198.51.100.1",
			cidrs: nil,
			want:  "192.0.2.1",
		},
		{
			name:  "trusted single proxy uses XFF",
			peer:  "10.0.0.2:99",
			xff:   "198.51.100.1",
			cidrs: []string{"10.0.0.2/32"},
			want:  "198.51.100.1",
		},
		{
			name:  "trusted proxy ignores spoofed leftmost XFF",
			peer:  "10.0.0.2:99",
			xff:   "203.0.113.7, 198.51.100.1",
			cidrs: []string{"10.0.0.2/32"},
			want:  "198.51.100.1",
		},
		{
			name:  "multi-hop trusted proxies stop at untrusted client",
			peer:  "10.0.0.2:99",
			xff:   "198.51.100.1, 10.0.0.3",
			cidrs: []string{"10.0.0.0/24"},
			want:  "198.51.100.1",
		},
		{
			name:  "malformed XFF falls back to peer",
			peer:  "10.0.0.2:99",
			xff:   "invalid",
			cidrs: []string{"10.0.0.2/32"},
			want:  "10.0.0.2",
		},
		{
			name:  "trusted proxy falls back to X-Real-Ip when XFF absent",
			peer:  "10.0.0.2:99",
			xrip:  "198.51.100.88",
			cidrs: []string{"10.0.0.0/24"},
			want:  "198.51.100.88",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/", nil)
			req.RemoteAddr = tc.peer
			if tc.xff != "" {
				req.Header.Set("X-Forwarded-For", tc.xff)
			}
			if tc.xrip != "" {
				req.Header.Set("X-Real-Ip", tc.xrip)
			}
			assert.Equal(t, tc.want, ExtractClientIP(req, tc.cidrs...))
		})
	}
}

func TestExtractClientIP_MultiLineXFF(t *testing.T) {
	cases := []struct {
		name  string
		peer  string
		xffs  []string
		xrip  string
		cidrs []string
		want  string
	}{
		{
			name:  "spoofed first header ignored when second header has trusted proxy chain",
			peer:  "10.0.0.2:99",
			xffs:  []string{"203.0.113.7", "198.51.100.1, 10.0.0.3"},
			cidrs: []string{"10.0.0.0/24"},
			want:  "198.51.100.1",
		},
		{
			name:  "one IP per XFF header line walks right to left",
			peer:  "10.0.0.2:99",
			xffs:  []string{"203.0.113.9", "198.51.100.42", "10.0.0.3"},
			cidrs: []string{"10.0.0.0/24"},
			want:  "198.51.100.42",
		},
		{
			name:  "hop limit applies across multiple XFF header lines",
			peer:  "10.0.0.2:99",
			xffs:  []string{strings.Repeat("10.0.0.5, ", 10) + "10.0.0.5", strings.Repeat("10.0.0.6, ", 9) + "10.0.0.6"},
			cidrs: []string{"10.0.0.0/24"},
			want:  "10.0.0.2",
		},
		{
			name:  "blank XFF header lines fall back to X-Real-Ip",
			peer:  "10.0.0.2:99",
			xffs:  []string{"", "   "},
			xrip:  "198.51.100.55",
			cidrs: []string{"10.0.0.0/24"},
			want:  "198.51.100.55",
		},
		{
			name:  "blank XFF header line alongside valid line is skipped",
			peer:  "10.0.0.2:99",
			xffs:  []string{"   ", "198.51.100.77, 10.0.0.3"},
			cidrs: []string{"10.0.0.0/24"},
			want:  "198.51.100.77",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/", nil)
			req.RemoteAddr = tc.peer
			for _, xff := range tc.xffs {
				req.Header.Add("X-Forwarded-For", xff)
			}
			if tc.xrip != "" {
				req.Header.Set("X-Real-Ip", tc.xrip)
			}
			assert.Equal(t, tc.want, ExtractClientIP(req, tc.cidrs...))
		})
	}
}

type countReadCloser struct {
	io.Reader
	reads int
}

func (c *countReadCloser) Read(p []byte) (int, error) {
	c.reads++
	return c.Reader.Read(p)
}

func (c *countReadCloser) Close() error { return nil }

func TestCaptureRequestBody_BoundedAndContextReused(t *testing.T) {
	// 1. 正常大小正文只读一次并在上下文中复用，下游仍完整读取。
	src := &countReadCloser{Reader: strings.NewReader(`{"hello":"world"}`)}
	req := httptest.NewRequest(http.MethodPost, "/test", src)

	req1, b1, trunc1 := CaptureRequestBody(req, 1024)
	require.False(t, trunc1)
	assert.Equal(t, `{"hello":"world"}`, string(b1))

	readsAfterFirst := src.reads
	req2, b2, trunc2 := CaptureRequestBody(req1, 1024)
	require.False(t, trunc2)
	assert.Equal(t, b1, b2)
	assert.Equal(t, readsAfterFirst, src.reads, "二次采集应命中上下文缓存，不得重复读取 Body")

	downstream, err := io.ReadAll(req2.Body)
	require.NoError(t, err)
	assert.Equal(t, `{"hello":"world"}`, string(downstream))

	// 2. 超长正文有界采样截断，但下游仍可读取完整原始正文。
	payload := strings.Repeat("A", 128)
	bigReq := httptest.NewRequest(http.MethodPost, "/big", strings.NewReader(payload))
	bigReq, capBig, truncBig := CaptureRequestBody(bigReq, 32)
	assert.True(t, truncBig)
	assert.Len(t, capBig, 32)
	fullDownstream, err := io.ReadAll(bigReq.Body)
	require.NoError(t, err)
	assert.Equal(t, payload, string(fullDownstream))

	// 3. MaxBytesReader 错误保留给下游。
	w := httptest.NewRecorder()
	limitedReq := httptest.NewRequest(http.MethodPost, "/limit", strings.NewReader(strings.Repeat("x", 100)))
	limitedReq.Body = http.MaxBytesReader(w, limitedReq.Body, 16)
	limitedReq, _, truncLimited := CaptureRequestBody(limitedReq, 64)
	assert.True(t, truncLimited)
	_, readErr := io.ReadAll(limitedReq.Body)
	var maxErr *http.MaxBytesError
	require.True(t, errors.As(readErr, &maxErr), "应保留 *http.MaxBytesError 给下游处理器")
}
