//go:build integration

package server

import (
	"context"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/vpn/internal/config"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const testPanelAccountVersion = "2026-11-20T01:02:03Z"

type inventoryPanelMock struct {
	*httptest.Server
	failing atomic.Bool
	calls   atomic.Int64
}

func setupInventoryPanelMock(t *testing.T, identity string, bytes int64) *inventoryPanelMock {
	t.Helper()
	mock := &inventoryPanelMock{}
	access := "admin"
	if identity == "hk-fixture" {
		access = "sudo"
	}
	claims := base64.RawURLEncoding.EncodeToString([]byte(fmt.Sprintf(`{"sub":%q,"access":%q}`, identity, access)))
	token := "header." + claims + ".signature"
	snapshot := fmt.Sprintf(`{"username":"shared","status":"active","used_traffic":%d,"lifetime_used_traffic":%d,"data_limit":987,"expire":1800000000,"created_at":%q}`, bytes, bytes, testPanelAccountVersion)
	mock.Server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mock.calls.Add(1)
		if mock.failing.Load() {
			<-r.Context().Done()
			return
		}
		if r.URL.Path == "/api/admin/token" {
			if r.ParseForm() != nil || r.Form.Get("username") != identity || r.Form.Get("password") != identity+"-secret" {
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
		switch r.URL.Path {
		case "/api/users":
			wanted := r.URL.Query()["username"]
			if len(wanted) == 0 {
				if identity == "hk-fixture" {
					fmt.Fprint(w, `{"total":4,"users":[{"username":"SHARED"},{"username":"new_hk"},{"username":"bladevpn_123"},{"username":"staratlas-2k9f8x1m7q3a"}]}`)
				} else {
					fmt.Fprint(w, `{"total":5,"users":[{"username":"foreign-user"},{"username":"DELETED-USER"},{"username":"inactive-user"},{"username":"new_sg"},{"username":"shared"}]}`)
				}
				return
			}
			if len(wanted) != 1 || wanted[0] != "shared" {
				t.Errorf("面板 %s 收到越界查询 %v", identity, wanted)
			}
			fmt.Fprintf(w, `{"users":[%s],"total":9999}`, snapshot)
		case "/api/user/shared":
			fmt.Fprint(w, snapshot)
		case "/api/user/shared/usage":
			fmt.Fprintf(w, `{"username":"shared","usages":[{"used_traffic":%d}]}`, bytes*10)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(mock.Close)
	return mock
}

// TestIntegration_VPNPanelInventory 验证双面板同名账户、真实 PostgreSQL 分页隔离及上游超时降级。
func TestIntegration_VPNPanelInventory(t *testing.T) {
	db := newVPNPostgreSQLDB(t)

	hk := setupInventoryPanelMock(t, "hk-fixture", 11)
	sg := setupInventoryPanelMock(t, "sg-fixture", 22)
	dir := t.TempDir()
	ca := filepath.Join(dir, "panel-ca.pem")
	certs := append(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: hk.Certificate().Raw}),
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: sg.Certificate().Raw})...)
	checkErr(t, os.WriteFile(ca, certs, 0600))
	keyFile := filepath.Join(dir, "panel-keys.json")
	key := base64.StdEncoding.EncodeToString(make([]byte, 32))
	checkErr(t, os.WriteFile(keyFile, []byte(fmt.Sprintf(`{"active":1,"keys":{"1":%q}}`, key)), 0600))
	server := New(inventoryAccess(func(ctx context.Context, req *systemv1.ResolveBusinessAccessRequest) (*systemv1.ResolveBusinessAccessResponse, error) {
		actor := jwt.FromClaims(ctx)
		policy := &systemv1.ResolveBusinessAccessResponse{Allowed: true, UserId: actor.UserID, DeptId: 21}
		switch req.GetPermission() {
		case v1.PermissionPanelView:
			policy.AllData = true
			if actor.UserID == 8 {
				return nil, status.Error(codes.PermissionDenied, "没有面板权限")
			}
		case v1.PermissionAccountView:
			if actor.UserID == 9 {
				return nil, status.Error(codes.PermissionDenied, "没有账户权限")
			}
			if actor.UserID != 10 {
				policy.DeptIds = []int64{21}
			}
		case v1.PermissionAccountBind:
			if !req.GetCheckPermissionOnly() || actor.UserID == 9 {
				return nil, status.Error(codes.PermissionDenied, "没有认领权限")
			}
		default:
			return nil, status.Error(codes.PermissionDenied, "无操作权限")
		}
		return policy, nil
	}), nil, db)
	checkErr(t, server.EnablePanelStore(config.PanelStoreConfig{
		AllowedOrigins: []string{hk.URL, sg.URL}, KeyFile: keyFile, CAFile: ca, Timeout: 300 * time.Millisecond,
	}, true))
	t.Cleanup(server.ClosePanelStore)

	now := time.Now().UTC()
	for _, panel := range []struct {
		id       snowflake.ID
		key      string
		identity string
		mock     *inventoryPanelMock
		status   int16
	}{
		{101, "hk", "hk-fixture", hk, 1},
		{102, "sg", "sg-fixture", sg, 2},
	} {
		user, err := server.panels.keys.seal(panel.id, "username", panel.identity)
		checkErr(t, err)
		pass, err := server.panels.keys.seal(panel.id, "password", panel.identity+"-secret")
		checkErr(t, err)
		checkErr(t, db.WithContext(t.Context()).Create(&panelRow{
			ID: panel.id, PanelKey: panel.key, Name: panel.key, Origin: panel.mock.URL, AdminUsername: user,
			AdminPassword: pass, Revision: 1, Status: panel.status, CreateTime: now, UpdateTime: now,
		}).Error)
	}

	for _, item := range []struct {
		id     snowflake.ID
		key    string
		name   string
		tid    string
		dept   snowflake.ID
		status int16
		gone   int16
	}{
		{201, "hk", "shared", tenant.DefaultTenantID, 21, 1, 0},
		{202, "sg", "shared", tenant.DefaultTenantID, 21, 1, 0},
		{203, "sg", "wrong-dept", tenant.DefaultTenantID, 22, 1, 0},
		{204, "sg", "foreign-user", "100001", 21, 1, 0},
		{205, "sg", "deleted-user", tenant.DefaultTenantID, 21, 1, 1},
		{206, "hk", "inactive-user", tenant.DefaultTenantID, 21, 2, 0},
	} {
		ctx := tenant.WithTenant(t.Context(), item.tid)
		checkErr(t, db.WithContext(ctx).Create(&accountBinding{
			ID: item.id, PanelKey: item.key, Username: item.name, RemoteCreatedAt: testPanelAccountVersion,
			TenantID: item.tid, OwnerUserID: item.id, OwnerDeptID: item.dept, Status: item.status, IsDeleted: item.gone,
			CreateTime: now, UpdateTime: now,
		}).Error)
	}

	ctx := fixtureIdentity(t, tenant.DefaultTenantID, 7)
	secondID, forgedID := int64(102), int64(9999)
	firstPage := &v1.ListAccountsRequest{Current: 1, Size: 1, PanelId: &secondID}
	for _, tc := range []struct {
		tid   string
		actor int64
	}{
		{tenant.DefaultTenantID, 8},
		{tenant.DefaultTenantID, 9},
		{"100001", 7},
	} {
		_, err := server.ListAccounts(fixtureIdentity(t, tc.tid, tc.actor), firstPage)
		expectStatus(t, err, codes.PermissionDenied)
	}
	_, err := server.ListAccounts(ctx, &v1.ListAccountsRequest{Current: 1, Size: 1, PanelId: &forgedID})
	expectStatus(t, err, codes.NotFound)
	noScope := fixtureIdentity(t, tenant.DefaultTenantID, 10)
	page, err := server.ListAccounts(noScope, firstPage)
	checkErr(t, err)
	if page.GetTotal() != 0 || sg.calls.Load() != 0 || hk.calls.Load() != 0 {
		t.Fatal("伪造面板或空授权范围触发了远端查询")
	}

	assertRecord := func(row *v1.AccountView, id, panelID, bytes int64) {
		t.Helper()
		if row.GetId() != id || row.GetPanelId() != panelID || row.GetSnapshot().GetUsedBytes() != bytes ||
			row.GetSnapshot().GetQuotaBytes() != 987 || row.GetSnapshot().GetExpiresAt() != 1800000000 ||
			row.GetUsername() != "shared" || row.GetRemoteState() != "available" {
			t.Fatalf("面板账户或快照异常 %v", row)
		}
	}
	page, err = server.ListAccounts(ctx, firstPage)
	checkErr(t, err)
	if page.GetTotal() != 1 || len(page.GetRecords()) != 1 || hk.calls.Load() != 0 {
		t.Fatalf("面板条件未在租户、DataScope、逻辑删除之前共同约束 %v", page)
	}
	assertRecord(page.Records[0], 202, 102, 22)
	page, err = server.ListAccounts(ctx, &v1.ListAccountsRequest{Current: 2, Size: 1, PanelId: &secondID})
	checkErr(t, err)
	if page.GetTotal() != 1 || len(page.GetRecords()) != 0 {
		t.Fatalf("面板筛选分页不一致 %v", page)
	}
	page, err = server.ListAccounts(ctx, &v1.ListAccountsRequest{Current: 1, Size: 2})
	checkErr(t, err)
	if page.GetTotal() != 2 || len(page.GetRecords()) != 2 {
		t.Fatalf("两块面板的授权分页异常 %v", page)
	}
	assertRecord(page.Records[0], 202, 102, 22)
	assertRecord(page.Records[1], 201, 101, 11)

	for _, tc := range []struct{ id, panel, bytes int64 }{{201, 101, 11}, {202, 102, 22}} {
		req := &v1.AccountIDRequest{Id: tc.id}
		detail, err := server.GetAccount(ctx, req)
		checkErr(t, err)
		assertRecord(detail, tc.id, tc.panel, tc.bytes)
		usage, err := server.GetAccountUsage(ctx, req)
		checkErr(t, err)
		if usage.GetUsedBytes() != tc.bytes*10 {
			t.Fatalf("同名账户的近期用量路由异常 %v", usage)
		}
	}
	for _, id := range []int64{203, 204, 205, 206} {
		req := &v1.AccountIDRequest{Id: id}
		_, err := server.GetAccount(ctx, req)
		expectStatus(t, err, codes.NotFound)
		_, err = server.GetAccountUsage(ctx, req)
		expectStatus(t, err, codes.NotFound)
	}
	t.Run("claimable usernames", func(t *testing.T) {
		sgCalls := sg.calls.Load()
		request := &v1.ListClaimableAccountsRequest{PanelId: &secondID}
		_, err := server.ListClaimableAccounts(fixtureIdentity(t, "100001", 7), request)
		expectStatus(t, err, codes.PermissionDenied)
		_, err = server.ListClaimableAccounts(fixtureIdentity(t, tenant.DefaultTenantID, 9), request)
		expectStatus(t, err, codes.PermissionDenied)
		_, err = server.ListClaimableAccounts(fixtureIdentity(t, tenant.DefaultTenantID, 8), request)
		expectStatus(t, err, codes.PermissionDenied)
		_, err = server.ListClaimableAccounts(ctx, request)
		expectStatus(t, err, codes.FailedPrecondition)
		if sg.calls.Load() != sgCalls {
			t.Fatal("无权访问或已停用的面板触发了候选查询")
		}
		list, err := server.ListClaimableAccounts(ctx, &v1.ListClaimableAccountsRequest{})
		checkErr(t, err)
		if !slices.Equal(list.GetUsernames(), []string{"new_hk"}) || sg.calls.Load() != sgCalls {
			t.Fatalf("默认认领候选未按 HK 及全局占用过滤: %v", list)
		}
		checkErr(t, db.Model(&panelRow{}).Where("id = ?", secondID).Update("status", 1).Error)
		list, err = server.ListClaimableAccounts(ctx, request)
		checkErr(t, err)
		if !slices.Equal(list.GetUsernames(), []string{"inactive-user", "new_sg"}) {
			t.Fatalf("指定面板的候选项包含跨租户或已删除的永久占用键: %v", list)
		}
	})
	sg.failing.Store(true)
	shortCtx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	page, err = server.ListAccounts(shortCtx, &v1.ListAccountsRequest{Current: 1, Size: 2})
	checkErr(t, err)
	if shortCtx.Err() != nil {
		t.Fatal("面板超时后已用尽返回本地记录的 RPC 预算")
	}
	if page.GetTotal() != 2 || len(page.GetRecords()) != 2 || page.Records[0].GetId() != 202 ||
		page.Records[0].GetRemoteState() != "unavailable" || page.Records[0].GetSnapshot() != nil {
		t.Fatalf("第二块面板超时后丢失本地记录 %v", page)
	}
	assertRecord(page.Records[1], 201, 101, 11)
	req := &v1.AccountIDRequest{Id: 202}
	detail, err := server.GetAccount(ctx, req)
	checkErr(t, err)
	if detail.GetPanelId() != 102 || detail.GetRemoteState() != "unavailable" || detail.GetSnapshot() != nil {
		t.Fatalf("不可达面板的本地账户详情异常 %v", detail)
	}
	_, err = server.GetAccountUsage(ctx, req)
	expectStatus(t, err, codes.Unavailable)
}
