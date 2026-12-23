package handler

import (
	"net/http"

	"github.com/zeromicro/go-zero/rest"
	"github.com/zeromicro/go-zero/rest/httpx"
	"github.com/zeromicro/go-zero/rest/router"
)

const (
	sseAcceptHeader = "Accept"
	sseContentType  = "text/event-stream"
)

// ConfigureGatewayRestConf 关闭与网关自研中间件重复的 go-zero 原生中间件，
// 既避免日志中间件缓冲正文，又消除不实现 Unwrap()/SetWriteDeadline 的 WithCodeResponseWriter 包装
// （含 Trace / Log / Prometheus / Breaker / Shedding 共 5 处），
// 使 SSE 处理器内 http.NewResponseController(w).SetWriteDeadline 返回 nil 并真实生效。
func ConfigureGatewayRestConf(conf *rest.RestConf) {
	if conf == nil {
		return
	}
	conf.Middlewares.Log = false
	conf.Middlewares.Trace = false
	conf.Middlewares.Prometheus = false
	conf.Middlewares.Breaker = false
	conf.Middlewares.Shedding = false
}

// WithGatewaySSERouter 包装 go-zero 默认路由器：对已知 SSE 流路径统一规范化 Accept: text/event-stream，
// 确保即使客户端或代理省略/改写 Accept 头，也能稳定绕过 go-zero TimeoutHandler 的缓冲与普通超时截断。
func WithGatewaySSERouter() rest.RunOption {
	return rest.WithRouter(&sseAcceptRouter{
		Router: router.NewRouter(),
	})
}

type sseAcceptRouter struct {
	httpx.Router
}

func (sr *sseAcceptRouter) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if isSSEStreamRequest(r) && r.Header.Get(sseAcceptHeader) != sseContentType {
		cloned := r.Clone(r.Context())
		cloned.Header = r.Header.Clone()
		cloned.Header.Set(sseAcceptHeader, sseContentType)
		r = cloned
	}
	sr.Router.ServeHTTP(w, r)
}

func isSSEStreamRequest(r *http.Request) bool {
	if r == nil || r.Method != http.MethodGet || r.URL == nil {
		return false
	}
	switch r.URL.Path {
	case "/blade-desk/notice/stream", "/blade-realtime/stream":
		return true
	default:
		return false
	}
}
