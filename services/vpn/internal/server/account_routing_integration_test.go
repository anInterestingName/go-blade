//go:build integration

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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/vpn/internal/config"
	"google.golang.org/grpc/codes"
)

type routingPanelMock struct {
	*httptest.Server
	mu           sync.Mutex
	users        map[string]map[string]any
	hideCreated  atomic.Bool
	loseCreate   atomic.Bool
	loseChange   atomic.Bool
	failChange   atomic.Bool
	loseReset    atomic.Bool
	hideVPNNodes atomic.Bool
	rejectCreate atomic.Bool
	rejectReset  atomic.Bool
	creates      atomic.Int32
	changes      atomic.Int32
	resets       atomic.Int32
}

func mockInt64(v any) int64 {
	switch n := v.(type) {
	case int:
		return int64(n)
	case int64:
		return n
	case float64:
		return int64(n)
	default:
		return 0
	}
}

func newRoutingPanel(t *testing.T, identity, protocol string) *routingPanelMock {
	t.Helper()
	admin := map[string]string{"username": identity}
	mock := &routingPanelMock{users: map[string]map[string]any{
		"shared": {"username": "shared", "status": "active", "used_traffic": 0, "lifetime_used_traffic": 0, "data_limit": 10,
			"expire": 0, "created_at": testPanelAccountVersion, "admin": admin, "next_plan": nil},
	}}
	claims := base64.RawURLEncoding.EncodeToString([]byte(fmt.Sprintf(`{"sub":%q,"access":"admin"}`, identity)))
	token := "header." + claims + ".signature"
	mock.Server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/admin/token" {
			if r.FormValue("username") != identity || r.FormValue("password") != identity+"-secret" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			fmt.Fprintf(w, `{"access_token":%q,"token_type":"bearer"}`, token)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+token {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.URL.Path == "/api/system" {
			fmt.Fprint(w, `{"version":"0.8.4"}`)
			return
		}
		if r.URL.Path == "/api/inbounds" {
			nodes := []map[string]string{{"tag": "Hong Kong", "protocol": protocol, "network": "tcp", "tls": "none"}}
			if !mock.hideVPNNodes.Load() {
				nodes = append(nodes, map[string]string{"tag": "United States", "protocol": protocol, "network": "tcp", "tls": "none"})
			}
			_ = json.NewEncoder(w).Encode(map[string][]map[string]string{protocol: nodes})
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/api/users" {
			mock.mu.Lock()
			defer mock.mu.Unlock()
			users := make([]map[string]any, 0)
			for _, name := range r.URL.Query()["username"] {
				if user := mock.users[name]; user != nil {
					users = append(users, user)
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"users": users, "total": len(users)})
			return
		}
		if r.Method == http.MethodPost && r.URL.Path == "/api/user" {
			if mock.rejectCreate.Swap(false) {
				w.WriteHeader(http.StatusUnprocessableEntity)
				return
			}
			var body map[string]any
			if json.NewDecoder(r.Body).Decode(&body) != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			name, _ := body["username"].(string)
			proxies, _ := body["proxies"].(map[string]any)
			if name == "" || proxies[protocol] == nil {
				w.WriteHeader(http.StatusUnprocessableEntity)
				return
			}
			body["status"], body["used_traffic"], body["lifetime_used_traffic"], body["created_at"] = "active", 0, 0, testPanelAccountVersion
			body["subscription_url"] = "/sub/fixture-native-link"
			body["admin"], body["next_plan"] = admin, nil
			mock.mu.Lock()
			mock.users[name] = body
			mock.mu.Unlock()
			mock.creates.Add(1)
			if mock.loseCreate.Load() {
				select {
				case <-r.Context().Done():
				case <-time.After(2 * time.Second):
				}
				return
			}
			_ = json.NewEncoder(w).Encode(body)
			return
		}
		rest, found := strings.CutPrefix(r.URL.Path, "/api/user/")
		if !found {
			http.NotFound(w, r)
			return
		}
		name := rest
		isReset := false
		if r.Method == http.MethodPost && strings.HasSuffix(rest, "/reset") {
			name = strings.TrimSuffix(rest, "/reset")
			isReset = true
		}
		if name != "shared" && mock.hideCreated.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		mock.mu.Lock()
		defer mock.mu.Unlock()
		user, found := mock.users[name]
		if !found {
			http.NotFound(w, r)
			return
		}
		if isReset {
			if mock.rejectReset.Swap(false) {
				w.WriteHeader(http.StatusUnprocessableEntity)
				return
			}
			usedVal := mockInt64(user["used_traffic"])
			lifeVal := mockInt64(user["lifetime_used_traffic"])
			if lifeVal < usedVal {
				lifeVal = usedVal
			}
			user["lifetime_used_traffic"] = lifeVal
			user["used_traffic"] = int64(0)
			if user["status"] == "limited" {
				user["status"] = "active"
			}
			mock.resets.Add(1)
			if mock.loseReset.Swap(false) {
				select {
				case <-r.Context().Done():
				case <-time.After(2 * time.Second):
				}
				return
			}
			_ = json.NewEncoder(w).Encode(user)
			return
		}
		if r.Method == http.MethodPut {
			if mock.failChange.Swap(false) {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			var change map[string]any
			if json.NewDecoder(r.Body).Decode(&change) != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			for key, value := range change {
				user[key] = value
			}
			mock.changes.Add(1)
			if mock.loseChange.Swap(false) {
				select {
				case <-r.Context().Done():
				case <-time.After(2 * time.Second):
				}
				return
			}
		}
		_ = json.NewEncoder(w).Encode(user)
	}))
	t.Cleanup(mock.Close)
	return mock
}

// TestIntegration_VPNPanelWriteRaces 验证新建操作与同面板停用、删除并发时的事务顺序。
func TestIntegration_VPNPanelWriteRaces(t *testing.T) {
	db := newVPNPostgreSQLDB(t)
	dir := t.TempDir()
	for _, mode := range []string{"disable", "delete"} {
		t.Run(mode, func(t *testing.T) {
			mock := newRoutingPanel(t, mode, "vless")
			caPath, keyPath := filepath.Join(dir, mode+".pem"), filepath.Join(dir, mode+".json")
			checkErr(t, os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: mock.Certificate().Raw}), 0600))
			key := base64.StdEncoding.EncodeToString(make([]byte, 32))
			checkErr(t, os.WriteFile(keyPath, []byte(fmt.Sprintf(`{"active":1,"keys":{"1":%q}}`, key)), 0600))
			s := New(inventoryAccess(func(ctx context.Context, _ *systemv1.ResolveBusinessAccessRequest) (*systemv1.ResolveBusinessAccessResponse, error) {
				return &systemv1.ResolveBusinessAccessResponse{Allowed: true, UserId: jwt.FromClaims(ctx).UserID, AllData: true, TargetUserValid: true}, nil
			}), nil, db)
			checkErr(t, s.EnablePanelStore(config.PanelStoreConfig{KeyFile: keyPath, CAFile: caPath, AllowedOrigins: []string{mock.URL}}, true))
			t.Cleanup(s.ClosePanelStore)
			s.EnableAccountManagement(nil, "")
			s.SetRuntimeSettings(defaultOperatorGrantReader{})
			ctx := fixtureIdentity(t, tenant.DefaultTenantID, 7)
			input := &v1.SavePanelRequest{Key: mode, Name: mode, Origin: mock.URL, Enabled: true, Username: mode, Password: mode + "-secret", CreateProtocol: "vless"}
			view, err := s.SavePanel(ctx, input)
			checkErr(t, err)
			zero := int64(0)
			create := &v1.AccountChangeRequest{
				Action: "create", RequestId: "concurrency-test-" + mode, OwnerUserId: 22, PanelId: &view.Id, ExpiresAt: &zero, QuotaBytes: &zero,
			}
			start := make(chan struct{})
			panelResult := make(chan error, 1)
			go func() {
				<-start
				if mode == "delete" {
					_, err := s.DeletePanel(ctx, &v1.PanelRevisionRequest{Id: view.Id, Revision: view.Revision})
					panelResult <- err
					return
				}
				input.Enabled, input.Id, input.Revision, input.Username, input.Password = false, view.Id, view.Revision, "", ""
				_, err := s.SavePanel(ctx, input)
				panelResult <- err
			}()
			close(start)
			result, createErr := s.SubmitAccountChange(ctx, create)
			panelErr := <-panelResult
			if mode == "delete" {
				if panelErr == nil {
					expectStatus(t, createErr, codes.NotFound)
				} else {
					expectStatus(t, panelErr, codes.FailedPrecondition)
					checkErr(t, createErr)
				}
			} else {
				checkErr(t, panelErr)
				if createErr != nil {
					expectStatus(t, createErr, codes.FailedPrecondition)
				} else if result.GetState() == "rejected" && result.GetReason() != "panel_disabled" {
					t.Fatalf("停用竞态被归为其他拒绝原因 %q", result.GetReason())
				}
				create.RequestId += "-after"
				_, err := s.SubmitAccountChange(ctx, create)
				expectStatus(t, err, codes.FailedPrecondition)
			}
			var wantCalls int32
			if result.GetState() == "configured" {
				wantCalls = 1
			}
			if mock.creates.Load() != wantCalls {
				t.Fatalf("并发操作发送 HTTP 创建 %d 次，应为 %d 次", mock.creates.Load(), wantCalls)
			}
		})
	}
}
