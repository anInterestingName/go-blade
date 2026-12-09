// Package httputil 提供共享的 HTTP ResponseWriter 状态包装、可信代理感知客户端 IP 提取与有界请求体复用工具。
package httputil

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"strings"
)

const (
	// DefaultMaxBodyCaptureBytes 审计与异常中间件单次采样请求体的默认最大字节数（64 KiB）。
	DefaultMaxBodyCaptureBytes int64 = 64 << 10
	maxForwardedForHops              = 20
)

// StatusWriter 包装 http.ResponseWriter 以捕获响应状态码，同时完整实现 http.Flusher 与 Unwrap() 解包契约。
type StatusWriter struct {
	http.ResponseWriter
	statusCode int
	written    bool
}

// NewStatusWriter 创建初始状态码为 200 的 StatusWriter 包装器。
func NewStatusWriter(w http.ResponseWriter) *StatusWriter {
	return &StatusWriter{
		ResponseWriter: w,
		statusCode:     http.StatusOK,
	}
}

// StatusCode 返回捕获到的 HTTP 响应状态码（未显式写出前默认为 200）。
func (w *StatusWriter) StatusCode() int {
	if w == nil {
		return http.StatusOK
	}
	return w.statusCode
}

// Written 返回是否已有响应头或响应体写入。
func (w *StatusWriter) Written() bool {
	return w != nil && w.written
}

// WriteHeader 捕获首次写入的 HTTP 状态码并透传给底层 ResponseWriter。
func (w *StatusWriter) WriteHeader(code int) {
	if !w.written {
		w.statusCode = code
		w.written = true
	}
	w.ResponseWriter.WriteHeader(code)
}

// Write 写入响应体并在未显式调用 WriteHeader 时记录 200 状态码。
func (w *StatusWriter) Write(b []byte) (int, error) {
	if !w.written {
		w.statusCode = http.StatusOK
		w.written = true
	}
	return w.ResponseWriter.Write(b)
}

// Flush 透传流式响应刷新（如 SSE 心跳与首帧），避免中间件缓冲阻断流推送。
func (w *StatusWriter) Flush() {
	_ = http.NewResponseController(w.ResponseWriter).Flush()
}

// Unwrap 返回被包装的底层 http.ResponseWriter，支持标准库 http.ResponseController 链路解包。
func (w *StatusWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

// ExtractClientIP 结合可信代理 CIDR 列表安全提取客户端真实 IP：
// 仅当直连对端 IP 命中 trustedCIDRs 时才按从右向左顺序采信 X-Forwarded-For（最多 20 跳）或 X-Real-Ip；
// 未配置可信代理或对端不在可信网段内时，直接返回直连对端 IP，防止请求头伪造绕过限流与审计追踪。
func ExtractClientIP(r *http.Request, trustedCIDRs ...string) string {
	return ExtractClientIPWithNets(r, ParseTrustedCIDRs(trustedCIDRs))
}

// ParseTrustedCIDRs 预解析可信反向代理 CIDR 列表，供热路径中间件启动期一次构建、多次复用。
func ParseTrustedCIDRs(cidrs []string) []*net.IPNet {
	return parseTrustedCIDRs(cidrs)
}

// ExtractClientIPWithNets 使用预解析后的可信代理网段提取客户端真实 IP。
func ExtractClientIPWithNets(r *http.Request, networks []*net.IPNet) string {
	if r == nil {
		return ""
	}
	host, _, err := net.SplitHostPort(strings.TrimSpace(r.RemoteAddr))
	if err != nil {
		host = strings.TrimSpace(r.RemoteAddr)
	}
	peer := net.ParseIP(host)
	if peer == nil {
		return ""
	}
	if !ipInNetworks(peer, networks) {
		return peer.String()
	}
	if xffValues := r.Header.Values("X-Forwarded-For"); len(xffValues) > 0 {
		chain := make([]string, 0, len(xffValues))
		for _, raw := range xffValues {
			if strings.TrimSpace(raw) == "" {
				continue
			}
			for _, part := range strings.Split(raw, ",") {
				chain = append(chain, strings.TrimSpace(part))
				if len(chain) > maxForwardedForHops {
					return peer.String()
				}
			}
		}
		if len(chain) > 0 {
			current := peer
			for i := len(chain) - 1; i >= 0 && ipInNetworks(current, networks); i-- {
				next := net.ParseIP(chain[i])
				if next == nil {
					return peer.String()
				}
				current = next
			}
			return current.String()
		}
	}
	if xrip := strings.TrimSpace(r.Header.Get("X-Real-Ip")); xrip != "" {
		if realIP := net.ParseIP(xrip); realIP != nil {
			return realIP.String()
		}
	}
	return peer.String()
}

type clientIPKey struct{}

// WithClientIP 将当前请求解析得到的客户端 IP 缓存至上下文，供下游中间件与业务处理器零开销复用。
func WithClientIP(ctx context.Context, ip string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, clientIPKey{}, ip)
}

// ClientIPFromContext 从上下文读取已缓存的客户端 IP；第二个返回值区分“显式写入空值”与“尚未注入”。
func ClientIPFromContext(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	ip, ok := ctx.Value(clientIPKey{}).(string)
	return ip, ok
}

func parseTrustedCIDRs(cidrs []string) []*net.IPNet {
	if len(cidrs) == 0 {
		return nil
	}
	out := make([]*net.IPNet, 0, len(cidrs))
	for _, raw := range cidrs {
		clean := strings.TrimSpace(raw)
		if clean == "" {
			continue
		}
		if _, network, err := net.ParseCIDR(clean); err == nil {
			out = append(out, network)
		}
	}
	return out
}

func ipInNetworks(ip net.IP, networks []*net.IPNet) bool {
	for _, network := range networks {
		if network.Contains(ip) {
			return true
		}
	}
	return false
}

type bodyCaptureKey struct{}

type capturedBody struct {
	data      []byte
	truncated bool
}

type multiReadCloser struct {
	io.Reader
	io.Closer
}

// CaptureRequestBody 以有界内存采样请求正文并缓存至请求上下文，同一请求链中多个中间件复用同一采样副本且无损保留下游 r.Body。
// maxCaptureBytes <= 0 时使用 DefaultMaxBodyCaptureBytes（64 KiB）。
func CaptureRequestBody(r *http.Request, maxCaptureBytes int64) (*http.Request, []byte, bool) {
	if r == nil {
		return nil, nil, false
	}
	if cached, ok := r.Context().Value(bodyCaptureKey{}).(capturedBody); ok {
		return r, cached.data, cached.truncated
	}
	if r.Body == nil || r.Body == http.NoBody {
		ctx := context.WithValue(r.Context(), bodyCaptureKey{}, capturedBody{})
		return r.WithContext(ctx), nil, false
	}
	if maxCaptureBytes <= 0 {
		maxCaptureBytes = DefaultMaxBodyCaptureBytes
	}

	origBody := r.Body
	buf, err := io.ReadAll(io.LimitReader(origBody, maxCaptureBytes+1))

	var result capturedBody
	switch {
	case err != nil:
		// 保留已读字节及原始 Reader 错误（例如 *http.MaxBytesError）供下游业务链正常触发 413。
		r.Body = &multiReadCloser{
			Reader: io.MultiReader(bytes.NewReader(buf), origBody),
			Closer: origBody,
		}
		result = capturedBody{truncated: true}
	case int64(len(buf)) > maxCaptureBytes:
		// 超出采样上限时仅缓存截断副本，并将剩余原始流完整拼回 r.Body，避免破坏大文件或业务读取。
		r.Body = &multiReadCloser{
			Reader: io.MultiReader(bytes.NewReader(buf), origBody),
			Closer: origBody,
		}
		result = capturedBody{
			data:      buf[:maxCaptureBytes],
			truncated: true,
		}
	default:
		_ = origBody.Close()
		r.Body = io.NopCloser(bytes.NewReader(buf))
		result = capturedBody{
			data:      buf,
			truncated: false,
		}
	}

	ctx := context.WithValue(r.Context(), bodyCaptureKey{}, result)
	return r.WithContext(ctx), result.data, result.truncated
}
