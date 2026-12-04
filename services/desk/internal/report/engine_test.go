// Package report 验证jsreport适配的认证、白名单载荷与有界错误。
package report

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestHTTPEngineControlledPayload 验证模板映射、Basic认证、限定配方和远端删除。
func TestHTTPEngineControlledPayload(t *testing.T) {
	exists := false
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, password, ok := r.BasicAuth()
		if !ok || user != "renderer" || password != "private" {
			t.Error("missing engine authentication")
			w.WriteHeader(401)
			return
		}
		calls++
		if r.Method == http.MethodGet {
			if exists {
				_, _ = w.Write([]byte(`{"value":[{"_id":"template-one"}]}`))
			} else {
				_, _ = w.Write([]byte(`{"value":[]}`))
			}
			return
		}
		if r.URL.Path == "/api/report" {
			var body struct {
				Template map[string]string `json:"template"`
				Data     Dataset           `json:"data"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
			}
			if body.Template["recipe"] != "html" || body.Template["engine"] != "handlebars" || body.Template["content"] != "<p>{{title}}</p>" || body.Data.Title != "月报" {
				t.Error("uncontrolled engine payload")
			}
			_, _ = w.Write([]byte("<p>月报</p>"))
			return
		}
		if r.Method == http.MethodDelete {
			exists = false
			w.WriteHeader(204)
			return
		}
		exists = true
		w.WriteHeader(201)
	}))
	defer server.Close()
	engine := NewEngine(Config{Enabled: true, URL: server.URL, Username: "renderer", Password: "private"})
	if engine == nil {
		t.Fatal("engine not configured")
	}
	ctx := context.Background()
	if err := engine.Put(ctx, "blade_catalog", "<p>{{title}}</p>"); err != nil {
		t.Fatal(err)
	}
	if err := engine.Put(ctx, "blade_catalog", "<p>{{title}}</p>"); err != nil {
		t.Fatal(err)
	}
	result, err := engine.Render(ctx, "blade_catalog", "<p>{{title}}</p>", Dataset{Title: "月报"})
	if err != nil || !strings.Contains(result, "月报") {
		t.Fatal(err)
	}
	if err = engine.Delete(ctx, "blade_catalog"); err != nil {
		t.Fatal(err)
	}
	if err = engine.Delete(ctx, "blade_catalog"); err != nil {
		t.Fatal(err)
	}
	if exists || calls < 8 {
		t.Fatal("missing actual engine operations")
	}
}
