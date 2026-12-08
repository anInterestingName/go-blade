//go:build integration

package server

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/vpn/internal/config"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

func testPanelStore(t *testing.T, db *gorm.DB) {
	t.Helper()
	dir := t.TempDir()
	keyPath, caPath := filepath.Join(dir, "keys.json"), filepath.Join(dir, "ca.pem")
	keyJSON := fmt.Sprintf(`{"active":1,"keys":{"1":"%s"}}`, base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{3}, 32)))
	checkErr(t, os.WriteFile(keyPath, []byte(keyJSON), 0600))
	var password atomic.Value
	password.Store("panel-password-before")
	var logins atomic.Int32
	hk := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/admin/token":
			logins.Add(1)
			if r.FormValue("username") != "panel-user" || r.FormValue("password") != password.Load().(string) {
				http.Error(w, "private-diagnostic", http.StatusUnauthorized)
				return
			}
			payload := base64.RawURLEncoding.EncodeToString([]byte(`{"sub":"panel-user","access":"admin"}`))
			fmt.Fprintf(w, `{"access_token":"header.%s.signature","token_type":"bearer"}`, payload)
		case "/api/system":
			fmt.Fprint(w, `{"version":"0.8.4"}`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(hk.Close)
	broken := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(time.Second):
		}
	}))
	t.Cleanup(broken.Close)
	checkErr(t, os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: hk.Certificate().Raw}), 0600))
	cfg := config.PanelStoreConfig{KeyFile: keyPath, CAFile: caPath, AllowedOrigins: []string{hk.URL, broken.URL}, Timeout: 400 * time.Millisecond}
	access := inventoryAccess(func(ctx context.Context, req *systemv1.ResolveBusinessAccessRequest) (*systemv1.ResolveBusinessAccessResponse, error) {
		id := jwt.FromClaims(ctx).UserID
		return &systemv1.ResolveBusinessAccessResponse{Allowed: id == 7 || req.Permission == v1.PermissionPanelView, AllData: true, UserId: id, DeptId: 9}, nil
	})
	first, second := New(access, nil, db), New(access, nil, db)
	for _, s := range []*Server{first, second} {
		checkErr(t, s.EnablePanelStore(cfg, true))
		t.Cleanup(s.ClosePanelStore)
	}
	ctx := fixtureIdentity(t, tenant.DefaultTenantID, 7)
	_, err := first.ListPanels(t.Context(), &v1.ListPanelsRequest{Current: 1, Size: 10})
	expectStatus(t, err, codes.Unauthenticated)
	empty, err := first.ListPanels(ctx, &v1.ListPanelsRequest{Current: 1, Size: 10})
	checkErr(t, err)
	if empty.Total != 0 {
		t.Fatal("面板存储必须支持空库")
	}
	req := &v1.SavePanelRequest{Key: panelKey, Name: "测试 HK", Origin: hk.URL, Username: "panel-user", Password: password.Load().(string), Enabled: true, CreateProtocol: "vless"}
	_, err = first.SavePanel(fixtureIdentity(t, tenant.DefaultTenantID, 8), req)
	expectStatus(t, err, codes.PermissionDenied)
	allowedOrigin := req.Origin
	req.Origin = "https://outside.example"
	_, err = first.SavePanel(ctx, req)
	expectStatus(t, err, codes.InvalidArgument)
	if !strings.Contains(status.Convert(err).Message(), "面板源站不在部署允许列表中") {
		t.Fatalf("unexpected allowlist rejection message: %v", err)
	}
	req.Origin = allowedOrigin
	view, err := first.SavePanel(ctx, req)
	checkErr(t, err)
	if view.MaskedUsername != "******" || !view.CredentialsSet || view.Probe != nil {
		t.Fatal("新增的凭据视图不符合脱敏契约")
	}
	raw, err := loadPanel(ctx, db, view.Id, "", false)
	checkErr(t, err)
	if strings.Contains(string(raw.AdminUsername), req.Username) || strings.Contains(string(raw.AdminPassword), req.Password) || raw.CreateDept != 9 {
		t.Fatal("凭据明文落库或审计字段错误")
	}
	before, err := second.GetPanelStatus(ctx, &v1.GetPanelStatusRequest{})
	checkErr(t, err)
	if before.Status != v1.GetPanelStatusResponse_PANEL_STATUS_CONNECTED {
		t.Fatal("HK 兼容入口没有从数据库连接面板")
	}
	bad, err := first.SavePanel(ctx, &v1.SavePanelRequest{Key: "second", Name: "第二块面板", Origin: broken.URL, Username: "fixture-user", Password: "fixture-password"})
	checkErr(t, err)
	badID := &v1.PanelIDRequest{Id: bad.Id}
	bad, err = second.ProbePanel(ctx, badID)
	checkErr(t, err)
	if bad.Enabled || bad.GetProbe().GetStatus() != v1.GetPanelStatusResponse_PANEL_STATUS_UNREACHABLE {
		t.Fatal("停用状态与连接采样未独立保存")
	}
	probe, err := first.ProbePanel(ctx, &v1.PanelIDRequest{Id: view.Id})
	checkErr(t, err)
	if probe.GetProbe().GetStatus() != v1.GetPanelStatusResponse_PANEL_STATUS_CONNECTED || logins.Load() != 2 {
		t.Fatal("第二块面板故障污染 HK，或探测复用了令牌")
	}
	req.Id, req.Revision, req.Username, req.Password = view.Id, view.Revision, "", ""
	results := make(chan error, 2)
	go func() { _, e := first.SavePanel(ctx, req); results <- e }()
	go func() { _, e := second.SavePanel(ctx, req); results <- e }()
	a, b := <-results, <-results
	if a != nil {
		a, b = b, a
	}
	checkErr(t, a)
	expectStatus(t, b, codes.Aborted)
	after, err := loadPanel(ctx, db, view.Id, "", false)
	checkErr(t, err)
	if !bytes.Equal(raw.AdminUsername, after.AdminUsername) || !bytes.Equal(raw.AdminPassword, after.AdminPassword) {
		t.Fatal("留空编辑覆盖了原凭据")
	}
	_, err = second.GetPanelStatus(ctx, &v1.GetPanelStatusRequest{})
	checkErr(t, err)
	password.Store("panel-password-after")
	req.Revision, req.Password = after.Revision, password.Load().(string)
	view, err = first.SavePanel(ctx, req)
	checkErr(t, err)
	reloaded, err := second.GetPanelStatus(ctx, &v1.GetPanelStatusRequest{})
	checkErr(t, err)
	if reloaded.Status != v1.GetPanelStatusResponse_PANEL_STATUS_CONNECTED || logins.Load() != 4 {
		t.Fatal("数据库修订变更后另一副本没有使用新凭据")
	}
	account := accountBinding{ID: 10009, PanelKey: panelKey, Username: "protected", OwnerUserID: 22, TenantID: "100001", CreateTime: time.Now(), UpdateTime: time.Now(), Status: 1}
	checkErr(t, db.WithContext(tenant.WithTenant(t.Context(), account.TenantID)).Create(&account).Error)
	_, err = first.DeletePanel(ctx, &v1.PanelRevisionRequest{Id: view.Id, Revision: view.Revision})
	expectStatus(t, err, codes.FailedPrecondition)
	checkErr(t, db.WithContext(tenant.WithTenant(t.Context(), account.TenantID)).Model(&accountBinding{}).Where("id = ?", account.ID).Update("is_deleted", 1).Error)
	_, err = first.DeletePanel(ctx, &v1.PanelRevisionRequest{Id: view.Id, Revision: view.Revision})
	checkErr(t, err)
	_, err = first.DeletePanel(ctx, &v1.PanelRevisionRequest{Id: bad.Id, Revision: bad.Revision})
	checkErr(t, err)
	_, err = second.GetPanel(ctx, badID)
	expectStatus(t, err, codes.NotFound)
	_, err = second.SavePanel(ctx, &v1.SavePanelRequest{Key: "second", Name: "新名称", Origin: broken.URL, Username: "fixture-user", Password: "fixture-password"})
	expectStatus(t, err, codes.AlreadyExists)
}
