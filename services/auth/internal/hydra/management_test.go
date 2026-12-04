// Package hydra 验证协议管理适配不转发远端错误正文或回显凭据。
package hydra

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestManagementMissingAndRedaction 验证404幂等与敏感错误隔离。
func TestManagementMissingAndRedaction(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "missing") {
			w.WriteHeader(404)
			return
		}
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(`{"client_id":"owned","client_secret":"must-not-return"}`))
			return
		}
		w.WriteHeader(500)
		_, _ = w.Write([]byte("private-client-secret"))
	}))
	defer server.Close()
	client := NewHTTPAdminClient(server.URL)
	ctx := context.Background()
	missing, err := client.ReadClient(ctx, "missing")
	if err != nil || missing != nil {
		t.Fatal(err)
	}
	if err = client.DeleteClient(ctx, "missing"); err != nil {
		t.Fatal(err)
	}
	owned, err := client.ReadClient(ctx, "owned")
	if err != nil || owned.ClientSecret != "" {
		t.Fatal("remote secret returned")
	}
	if err = client.CreateClient(ctx, ManagedClient{ClientID: "test"}); err == nil || strings.Contains(err.Error(), "private-client-secret") {
		t.Fatal("unsafe error")
	}
}
