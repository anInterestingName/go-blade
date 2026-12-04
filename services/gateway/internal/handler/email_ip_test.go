// Package handler 验证邮箱频控只接受可信代理声明的来源IP。
package handler

import (
	"net/http/httptest"
	"testing"
)

// TestEmailClientIPTrustBoundary 验证直连伪造头、代理链和畸形头不能绕过IP频控。
func TestEmailClientIPTrustBoundary(t *testing.T) {
	for _, tc := range []struct {
		peer, forwarded string
		trusted         []string
		want            string
	}{
		{"192.0.2.1:99", "198.51.100.1", nil, "192.0.2.1"},
		{"10.0.0.2:99", "198.51.100.1", []string{"10.0.0.2/32"}, "198.51.100.1"},
		{"10.0.0.2:99", "203.0.113.7, 198.51.100.1", []string{"10.0.0.2/32"}, "198.51.100.1"},
		{"10.0.0.2:99", "198.51.100.1, 10.0.0.3", []string{"10.0.0.0/24"}, "198.51.100.1"},
		{"10.0.0.2:99", "invalid", []string{"10.0.0.2/32"}, "10.0.0.2"},
	} {
		r := httptest.NewRequest("POST", "/", nil)
		r.RemoteAddr = tc.peer
		r.Header.Set("X-Forwarded-For", tc.forwarded)
		if got := emailClientIP(r, tc.trusted); got != tc.want {
			t.Fatalf("peer %s got %s want %s", tc.peer, got, tc.want)
		}
	}
}
