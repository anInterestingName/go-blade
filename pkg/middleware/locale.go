// Package middleware 提供微服务通用的 HTTP 中间件。
package middleware

import (
	"net/http"
	"strings"

	"github.com/go-blade/pkg/i18n"
)

// LocaleMiddleware 协商请求语言，并让缓存按 Accept-Language 区分响应。
func LocaleMiddleware(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Vary", "Accept-Language")
		locale := i18n.ParseAcceptLanguage(strings.Join(r.Header.Values("Accept-Language"), ","))
		next(w, r.WithContext(i18n.WithLocale(r.Context(), locale)))
	}
}
