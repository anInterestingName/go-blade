package server

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/services/vpn/internal/config"
	"github.com/go-blade/services/vpn/internal/marzban"
)

// TestPanelAccountsContextBudget 验证单面板批量查询超时预算随批次数增长并受上限与父上下文约束。
func TestPanelAccountsContextBudget(t *testing.T) {
	sDefault := &Server{}
	tests := []struct {
		name      string
		server    *Server
		userCount int
		minBudget time.Duration
		maxBudget time.Duration
	}{
		{
			name:      "single batch uses default sample budget with slack",
			server:    sDefault,
			userCount: 20,
			minBudget: 2700 * time.Millisecond,
			maxBudget: 2900 * time.Millisecond,
		},
		{
			name:      "three batches scale linearly",
			server:    sDefault,
			userCount: 120,
			minBudget: 7600 * time.Millisecond,
			maxBudget: 8000 * time.Millisecond,
		},
		{
			name:      "large panel capped at max budget",
			server:    sDefault,
			userCount: 500,
			minBudget: 9800 * time.Millisecond,
			maxBudget: 10100 * time.Millisecond,
		},
		{
			name: "configured timeout scales per batch",
			server: &Server{
				panels: &panelRegistry{config: config.PanelStoreConfig{Timeout: 300 * time.Millisecond}},
			},
			userCount: 120,
			minBudget: 800 * time.Millisecond,
			maxBudget: 1000 * time.Millisecond,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := tc.server.panelAccountsContext(context.Background(), tc.userCount)
			defer cancel()
			deadline, ok := ctx.Deadline()
			if !ok {
				t.Fatal("panelAccountsContext must attach a deadline")
			}
			rem := time.Until(deadline)
			if rem < tc.minBudget || rem > tc.maxBudget {
				t.Fatalf("budget = %v, want in [%v, %v]", rem, tc.minBudget, tc.maxBudget)
			}
		})
	}

	parentCtx, parentCancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer parentCancel()
	tightCtx, tightCancel := sDefault.panelAccountsContext(parentCtx, 500)
	defer tightCancel()
	tightDeadline, ok := tightCtx.Deadline()
	if !ok || time.Until(tightDeadline) > 160*time.Millisecond {
		t.Fatalf("tight parent deadline was not respected: %v", time.Until(tightDeadline))
	}
}

// TestResolveAccountViewsLargePanelBatchAndTimeout 验证 resolveAccountViews 通过分批查询拉取大面板全量快照及超时隔离。
func TestResolveAccountViewsLargePanelBatchAndTimeout(t *testing.T) {
	const createdAt = "2026-11-20T01:02:03.123456Z"
	var batchCalls atomic.Int32
	var stall atomic.Bool

	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/admin/token":
			claims, _ := json.Marshal(map[string]any{"sub": "fixture", "access": "admin", "exp": 0})
			_ = json.NewEncoder(w).Encode(map[string]string{
				"access_token": "eyJhbGciOiJIUzI1NiJ9." + base64.RawURLEncoding.EncodeToString(claims) + ".sig",
				"token_type":   "bearer",
			})
		case "/api/users":
			if stall.Load() {
				<-r.Context().Done()
				return
			}
			batchCalls.Add(1)
			names := r.URL.Query()["username"]
			if len(names) > 50 || len(r.URL.RequestURI()) >= 2560 {
				t.Errorf("batch exceeded safe bounds: count=%d uriLen=%d", len(names), len(r.URL.RequestURI()))
			}
			users := make([]map[string]any, 0, len(names))
			for _, name := range names {
				users = append(users, map[string]any{
					"username":              name,
					"status":                "active",
					"used_traffic":          100,
					"lifetime_used_traffic": 100,
					"data_limit":            1000,
					"expire":                1900000000,
					"created_at":            "2026-11-20T01:02:03.123456",
				})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"total": len(users), "users": users})
		default:
			http.NotFound(w, r)
		}
	}))
	defer upstream.Close()

	dir := t.TempDir()
	caFile := filepath.Join(dir, "ca.pem")
	secretFile := filepath.Join(dir, "secret.json")
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: upstream.Certificate().Raw}), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(secretFile, []byte(`{"username":"fixture","password":"pw"}`), 0600); err != nil {
		t.Fatal(err)
	}
	client, err := marzban.NewClient(config.PanelConfig{
		Origin: upstream.URL, CAFile: caFile, CredentialsFile: secretFile, Timeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	srv := New(nil, client, nil)
	rows := make([]accountBinding, 0, 120)
	for i := range 120 {
		rows = append(rows, accountBinding{
			ID:              snowflake.ID(1000 + i),
			PanelKey:        panelKey,
			Username:        fmt.Sprintf("vpn_user_%03d", i),
			RemoteCreatedAt: createdAt,
			OwnerUserID:     snowflake.ID(2000 + i),
		})
	}

	views, err := srv.resolveAccountViews(context.Background(), rows)
	if err != nil {
		t.Fatalf("resolveAccountViews failed: %v", err)
	}
	if len(views) != 120 || batchCalls.Load() != 3 {
		t.Fatalf("views=%d batchCalls=%d, want 120 and 3", len(views), batchCalls.Load())
	}
	for _, view := range views {
		if view.GetRemoteState() != "available" || view.GetSnapshot().GetUsedBytes() != 100 {
			t.Fatalf("unexpected view state: %+v", view)
		}
	}

	stall.Store(true)
	shortCtx, cancel := context.WithTimeout(context.Background(), 220*time.Millisecond)
	defer cancel()
	views, err = srv.resolveAccountViews(shortCtx, rows)
	if err != nil {
		t.Fatalf("resolveAccountViews on stalled panel failed: %v", err)
	}
	if shortCtx.Err() != nil {
		t.Fatal("resolveAccountViews exhausted outer RPC deadline")
	}
	if len(views) != 120 || views[0].GetRemoteState() != "unavailable" || views[119].GetRemoteState() != "unavailable" {
		t.Fatalf("stalled panel should mark all views unavailable, got first=%+v", views[0])
	}
}
