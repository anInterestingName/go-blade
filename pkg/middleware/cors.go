// Package middleware 提供微服务通用的 HTTP 中间件，包括 JWT 鉴权拦截、上下文注入与跨域支持。
package middleware

import (
	"net/http"
)

// CorsMiddleware 构造标准跨域资源共享 (CORS) 中间件。
// 全面放行 SpringBlade / Saber 前端常用的自定义请求头（Blade-Auth、Blade-Tenant-Id 等），
// 缺省不允许跨域凭据；需要凭据时必须通过 NewCorsMiddleware 指定来源。
func CorsMiddleware(next http.HandlerFunc) http.HandlerFunc {
	return NewCorsMiddleware(nil)(next)
}

// NewCorsMiddleware 仅对精确允许来源返回凭据 CORS，预检与实际响应使用相同规则。
func NewCorsMiddleware(origins []string) func(http.HandlerFunc) http.HandlerFunc {
	allowed := make(map[string]bool, len(origins))
	for _, origin := range origins {
		if origin != "" && origin != "*" && origin != "null" {
			allowed[origin] = true
		}
	}
	return func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			origin := r.Header.Get("Origin")
			w.Header().Add("Vary", "Origin")
			if allowed[origin] {
				w.Header().Set("Access-Control-Allow-Origin", origin)
				w.Header().Set("Access-Control-Allow-Credentials", "true")
			}

			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS, PATCH")
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Content-Length, Accept-Encoding, Accept-Language, X-CSRF-Token, Idempotency-Key, Authorization, accept, origin, Cache-Control, X-Requested-With, Blade-Auth, Blade-Tenant-Id")
			w.Header().Set("Access-Control-Expose-Headers", "Content-Length, Access-Control-Allow-Origin, Access-Control-Allow-Headers, Content-Type, Cache-Control")

			// 处理预检请求 (OPTIONS)
			if r.Method == http.MethodOptions {
				if origin != "" && !allowed[origin] {
					w.WriteHeader(http.StatusForbidden)
					return
				}
				w.WriteHeader(http.StatusNoContent)
				return
			}

			next(w, r)
		}
	}
}
