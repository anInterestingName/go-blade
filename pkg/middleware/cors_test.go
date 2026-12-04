// Package middleware 验证凭据跨域来源白名单。
package middleware

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestCredentialCORSOriginAllowlist 验证实际响应和预检均不回显未知或 null 来源。
func TestCredentialCORSOriginAllowlist(t *testing.T) {
	for _, origin := range []string{"https://app.example.test", "https://evil.example.test", "null"} {
		for _, method := range []string{"GET", "OPTIONS"} {
			t.Run(origin+method, func(t *testing.T) {
				r := httptest.NewRequest(method, "https://api.example.test/", nil)
				r.Header.Set("Origin", origin)
				w := httptest.NewRecorder()
				NewCorsMiddleware([]string{"https://app.example.test"})(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) })(w, r)
				if origin == "https://app.example.test" {
					require.Equal(t, origin, w.Header().Get("Access-Control-Allow-Origin"))
					require.Equal(t, "true", w.Header().Get("Access-Control-Allow-Credentials"))
				} else {
					require.Empty(t, w.Header().Get("Access-Control-Allow-Origin"))
					require.Empty(t, w.Header().Get("Access-Control-Allow-Credentials"))
					if method == "OPTIONS" {
						require.Equal(t, 403, w.Code)
					}
				}
			})
		}
	}
}
