// Package marzban 验证经过 HTTPS 的最小面板 HTTP 契约。
package marzban

import (
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-blade/services/vpn/internal/config"
	"github.com/zeromicro/go-zero/core/conf"
)

func mockPanel(t *testing.T, handler http.HandlerFunc) *Client {
	t.Helper()
	client, err := NewClient(panelFixture(t, handler))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return client
}

func panelFixture(t *testing.T, handler http.HandlerFunc) config.PanelConfig {
	t.Helper()
	upstream := httptest.NewTLSServer(handler)
	t.Cleanup(upstream.Close)
	dir := t.TempDir()
	certFile, secret := filepath.Join(dir, "ca.pem"), filepath.Join(dir, "secret.json")
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: upstream.Certificate().Raw}), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(secret, []byte(`{"username":"fixture","password":"test+& password"}`), 0600); err != nil {
		t.Fatal(err)
	}
	return config.PanelConfig{Origin: upstream.URL, CAFile: certFile, CredentialsFile: secret}
}

func emitToken(w http.ResponseWriter, scope string, expiry int64) {
	claims, _ := json.Marshal(map[string]any{"sub": "fixture", "access": scope, "exp": expiry})
	_ = json.NewEncoder(w).Encode(map[string]string{
		"access_token": "eyJhbGciOiJIUzI1NiJ9." + base64.RawURLEncoding.EncodeToString(claims) + ".signature",
		"token_type":   "bearer",
	})
}

// TestVersionUsesConfiguredProxyAndTimeout 验证 HTTPS 隧道及超过原 1.5 秒预算的面板响应。
func TestVersionUsesConfiguredProxyAndTimeout(t *testing.T) {
	panel := panelFixture(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/admin/token":
			select {
			case <-time.After(1650 * time.Millisecond):
				emitToken(w, "admin", 0)
			case <-r.Context().Done():
			}
		case "/api/system":
			fmt.Fprint(w, `{"version":"0.8.4"}`)
		default:
			http.NotFound(w, r)
		}
	})
	var tunnels atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect || r.Host != strings.TrimPrefix(panel.Origin, "https://") {
			t.Error("unexpected CONNECT destination")
			http.Error(w, "invalid destination", http.StatusBadRequest)
			return
		}
		upstream, err := net.DialTimeout("tcp", r.Host, time.Second)
		if err != nil {
			http.Error(w, "test panel unreachable", http.StatusBadGateway)
			return
		}
		defer upstream.Close()
		conn, buffer, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Error("cannot establish test tunnel")
			return
		}
		defer conn.Close()
		_, _ = buffer.WriteString("HTTP/1.1 200 Connection Established\r\n\r\n")
		if err := buffer.Flush(); err != nil {
			return
		}
		tunnels.Add(1)
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, _ = io.Copy(upstream, buffer)
			_ = upstream.Close()
		}()
		_, _ = io.Copy(conn, upstream)
		_ = conn.Close()
		<-done
	}))
	t.Cleanup(proxy.Close)
	raw := fmt.Sprintf("Origin: %q\nCAFile: %q\nCredentialsFile: %q\nProxyURL: %q\nTimeout: 4s\n",
		panel.Origin, panel.CAFile, panel.CredentialsFile, proxy.URL)
	var cfg config.PanelConfig
	if err := conf.LoadConfigFromYamlBytes([]byte(raw), &cfg); err != nil {
		t.Fatal(err)
	}
	client, err := NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	if version, err := client.Version(t.Context()); err != nil || version != "0.8.4" {
		t.Fatalf("Version = %q, %v", version, err)
	}
	if tunnels.Load() == 0 {
		t.Fatal("configured proxy did not receive a CONNECT request")
	}
}

// TestVersionCachesToken 验证并发复用令牌、提前失效和只返回版本。
func TestVersionCachesToken(t *testing.T) {
	var logins atomic.Int32
	start := time.Now()
	client := mockPanel(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/admin/token":
			if r.ParseForm() != nil || r.PostForm.Get("username") != "fixture" ||
				r.PostForm.Get("password") != "test+& password" || r.PostForm.Get("grant_type") != "password" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			n := logins.Add(1)
			emitToken(w, "admin", start.Add(time.Duration(n)*time.Minute).Unix())
		case r.Method == http.MethodGet && r.URL.Path == "/api/system" && r.Header.Get("Authorization") != "":
			fmt.Fprint(w, `{"version":"0.8.4","online_users":37,"private":"should-not-be-returned"}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})
	now := start
	client.now = func() time.Time { return now }
	var wg sync.WaitGroup
	for range 6 {
		wg.Go(func() {
			version, err := client.Version(t.Context())
			if err != nil || version != "0.8.4" {
				t.Errorf("Version = %q, %v", version, err)
			}
		})
	}
	wg.Wait()
	if logins.Load() != 1 {
		t.Fatalf("initial login calls = %d", logins.Load())
	}
	now = start.Add(56 * time.Second)
	if _, err := client.Version(t.Context()); err != nil || logins.Load() != 2 {
		t.Fatalf("expiry login calls = %d, error = %v", logins.Load(), err)
	}
}

// TestVersionRejectsUnsafeOrUnavailablePanel 验证 401、超时、重定向及非管理员令牌的降级。
func TestVersionRejectsUnsafeOrUnavailablePanel(t *testing.T) {
	tests := []struct {
		name       string
		login      func(http.ResponseWriter, *http.Request)
		get        func(http.ResponseWriter, *http.Request)
		want       error
		wantChecks int32
	}{
		{
			name: "token_401",
			login: func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusUnauthorized)
				fmt.Fprint(w, "private-password-echo")
			},
			want: ErrAuthentication,
		},
		{
			name: "subscription_token",
			login: func(w http.ResponseWriter, _ *http.Request) {
				emitToken(w, "subscription", 0)
			},
			want: ErrAuthentication,
		},
		{
			name: "status_401",
			get: func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusUnauthorized)
			},
			want: ErrAuthentication, wantChecks: 1,
		},
		{
			name: "timeout",
			get: func(w http.ResponseWriter, r *http.Request) {
				<-r.Context().Done()
			},
			want: ErrUnavailable, wantChecks: 2,
		},
		{
			name: "redirect",
			get: func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, "/unsafe", http.StatusTemporaryRedirect)
			},
			want: ErrUnavailable, wantChecks: 2,
		},
		{
			name: "invalid_version",
			get: func(w http.ResponseWriter, _ *http.Request) {
				fmt.Fprint(w, `{"version":"some credentials and arbitrary content"}`)
			},
			want: ErrResponse, wantChecks: 2,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var logins, checks atomic.Int32
			client := mockPanel(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/admin/token":
					logins.Add(1)
					if tt.login != nil {
						tt.login(w, r)
					} else {
						emitToken(w, "admin", 0)
					}
				case "/api/system":
					checks.Add(1)
					if tt.get == nil {
						t.Error("unexpected system request")
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					tt.get(w, r)
				default:
					t.Error("request to undeclared path")
				}
			})
			if tt.name == "timeout" {
				client.raw.Timeout = 200 * time.Millisecond
			}
			for range 2 {
				if got, err := client.Version(t.Context()); got != "" || !errors.Is(err, tt.want) {
					t.Fatalf("Version = %q, %v; want %v", got, err, tt.want)
				}
			}
			if logins.Load() != 1 || checks.Load() != tt.wantChecks {
				t.Fatalf("login requests = %d, system requests = %d", logins.Load(), checks.Load())
			}
		})
	}
}
