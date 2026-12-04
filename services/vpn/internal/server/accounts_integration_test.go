//go:build integration

package server

import (
	"context"
	"strconv"
	"testing"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/vpn/internal/marzban"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

type inventoryAccess func(context.Context, *systemv1.ResolveBusinessAccessRequest) (*systemv1.ResolveBusinessAccessResponse, error)

func (f inventoryAccess) ResolveBusinessAccess(ctx context.Context, in *systemv1.ResolveBusinessAccessRequest, _ ...grpc.CallOption) (*systemv1.ResolveBusinessAccessResponse, error) {
	return f(ctx, in)
}

type inventoryPanel struct {
	accounts  map[string]marzban.AccountSnapshot
	lastBatch []string
	failed    bool
}

func (*inventoryPanel) Version(context.Context) (string, error) { return "0.8.4", nil }

func (p *inventoryPanel) Account(_ context.Context, name string) (marzban.AccountSnapshot, error) {
	if p.failed {
		return marzban.AccountSnapshot{}, marzban.ErrUnavailable
	}
	if account, ok := p.accounts[name]; ok {
		return account, nil
	}
	return marzban.AccountSnapshot{}, marzban.ErrNotFound
}

func (p *inventoryPanel) Accounts(_ context.Context, names []string) (map[string]marzban.AccountSnapshot, error) {
	p.lastBatch = names
	if p.failed {
		return nil, marzban.ErrUnavailable
	}
	out := make(map[string]marzban.AccountSnapshot)
	for _, name := range names {
		if account, ok := p.accounts[name]; ok {
			out[name] = account
		}
	}
	return out, nil
}

func (p *inventoryPanel) AccountUsage(ctx context.Context, name, version string) (int64, error) {
	account, err := p.Account(ctx, name)
	if err == nil && account.CreatedAt != version {
		err = marzban.ErrNotFound
	}
	return 100, err
}

// SearchUsernames 补齐读面板接口，定向账户用例不调用远端候选查询。
func (*inventoryPanel) SearchUsernames(context.Context, string, int32) ([]string, *int32, error) {
	return nil, nil, marzban.ErrUnavailable
}

func fixtureIdentity(t *testing.T, tenantID string, userID int64) context.Context {
	t.Helper()
	ctx := jwt.WithClaims(tenant.WithTenant(t.Context(), tenantID), &jwt.BladeClaims{TenantID: tenantID, UserID: userID})
	ctx = metadata.NewIncomingContext(ctx, metadata.Pairs(rpc.MetadataTenantID, tenantID, rpc.MetadataUserID, strconv.FormatInt(userID, 10)))
	return ctx
}

func checkErr(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func expectStatus(t *testing.T, got error, want codes.Code) {
	t.Helper()
	if status.Code(got) != want {
		t.Fatalf("status = %v, want %v", got, want)
	}
}

func runInventoryBindings(t *testing.T, db *gorm.DB) {
	t.Helper()
	const version = "2026-11-20T04:03:02Z"
	const firstTenant, secondTenant = "100001", "100002"
	const firstOwner, secondOwner, thirdOwner, operator = int64(11), int64(12), int64(13), int64(7)
	var used int64 = 9
	panel := &inventoryPanel{accounts: map[string]marzban.AccountSnapshot{
		"tenant-a": {Username: "tenant-a", Status: "active", UsedBytes: &used, CreatedAt: version},
		"Tenant-A": {Username: "Tenant-A", Status: "active", UsedBytes: &used, CreatedAt: version},
		"tenant-b": {Username: "tenant-b", Status: "expired", UsedBytes: &used, CreatedAt: version},
		"tenant-c": {Username: "tenant-c", Status: "active", UsedBytes: &used, CreatedAt: version},
	}}
	restrict := false
	server := New(inventoryAccess(func(ctx context.Context, req *systemv1.ResolveBusinessAccessRequest) (*systemv1.ResolveBusinessAccessResponse, error) {
		id := jwt.FromClaims(ctx).UserID
		out := &systemv1.ResolveBusinessAccessResponse{Allowed: true, UserId: id, DeptId: 88}
		if req.Permission == v1.PermissionAccountBind {
			out.TargetUserValid = req.TargetTenantId == firstTenant && (req.TargetUserId == firstOwner || req.TargetUserId == thirdOwner) ||
				req.TargetTenantId == secondTenant && req.TargetUserId == secondOwner
			out.TargetDeptId = 30
			return out, nil
		}
		if !restrict {
			out.AllData = true
		} else if id == firstOwner {
			out.IncludeSelf = true
		}
		return out, nil
	}), panel, db)
	platform := fixtureIdentity(t, tenant.DefaultTenantID, operator)
	unauthenticated := t.Context()
	first := fixtureIdentity(t, firstTenant, firstOwner)
	second := fixtureIdentity(t, secondTenant, secondOwner)

	aReq := &v1.BindAccountRequest{Username: "tenant-a", TenantId: firstTenant, OwnerUserId: firstOwner}
	_, err := server.PreviewAccount(unauthenticated, aReq)
	expectStatus(t, err, codes.Unauthenticated)
	_, err = server.PreviewAccount(first, aReq)
	expectStatus(t, err, codes.PermissionDenied)
	_, err = server.PreviewAccount(platform, &v1.BindAccountRequest{Username: "tenant-a", TenantId: firstTenant, OwnerUserId: secondOwner})
	expectStatus(t, err, codes.PermissionDenied)
	_, err = server.BindAccount(platform, aReq)
	expectStatus(t, err, codes.InvalidArgument)
	preview, err := server.PreviewAccount(platform, aReq)
	checkErr(t, err)
	page, err := server.ListAccounts(first, &v1.ListAccountsRequest{Current: 1, Size: 1})
	checkErr(t, err)
	if page.Total != 0 || len(panel.lastBatch) != 0 || preview.GetVersion() != version {
		t.Fatal("预览改动了归属或读入未授权面板账户")
	}
	aReq.PreviewVersion = preview.GetVersion()

	type result struct {
		item *v1.AccountView
		err  error
	}
	results := make(chan result, 8)
	for range cap(results) {
		go func() {
			item, err := server.BindAccount(platform, aReq)
			results <- result{item, err}
		}()
	}
	var id int64
	for range cap(results) {
		got := <-results
		if got.err == nil {
			if id != 0 {
				t.Fatal("并发确认写入了多个绑定")
			}
			id = got.item.GetId()
		} else {
			expectStatus(t, got.err, codes.AlreadyExists)
		}
	}
	if id == 0 {
		t.Fatal("未写入账户绑定")
	}
	ctx := tenant.WithTenant(t.Context(), firstTenant)
	var stored accountBinding
	checkErr(t, db.WithContext(ctx).First(&stored, "id = ?", id).Error)
	if stored.OwnerDeptID != 30 || stored.OwnerUserID != snowflake.ID(firstOwner) || stored.CreateUser != snowflake.ID(operator) || stored.CreateDept != 88 || stored.IsDeleted != 0 {
		t.Fatalf("归属或审计数据异常 %v", stored)
	}
	_, err = server.BindAccount(platform, &v1.BindAccountRequest{Username: "Tenant-A", TenantId: secondTenant, OwnerUserId: secondOwner, PreviewVersion: version})
	expectStatus(t, err, codes.AlreadyExists)
	_, err = server.BindAccount(platform, &v1.BindAccountRequest{Username: "tenant-b", TenantId: secondTenant, OwnerUserId: secondOwner, PreviewVersion: version})
	checkErr(t, err)
	_, err = server.BindAccount(platform, &v1.BindAccountRequest{Username: "tenant-c", TenantId: firstTenant, OwnerUserId: firstOwner, PreviewVersion: version})
	expectStatus(t, err, codes.AlreadyExists)
	_, err = server.BindAccount(platform, &v1.BindAccountRequest{Username: "tenant-c", TenantId: firstTenant, OwnerUserId: thirdOwner, PreviewVersion: version})
	checkErr(t, err)

	page, err = server.ListAccounts(first, &v1.ListAccountsRequest{Current: 1, Size: 1})
	checkErr(t, err)
	if page.GetTotal() != 2 || len(page.GetRecords()) != 1 || len(panel.lastBatch) != 1 || panel.lastBatch[0] != "tenant-c" {
		t.Fatal("分页前授权或批量面板查询错误")
	}
	detail := &v1.AccountIDRequest{Id: id}
	_, err = server.GetAccount(second, detail)
	expectStatus(t, err, codes.NotFound)
	_, err = server.GetAccountUsage(second, detail)
	expectStatus(t, err, codes.NotFound)
	restrict = true
	panel.lastBatch = nil
	page, err = server.ListAccounts(second, &v1.ListAccountsRequest{Current: 1, Size: 2})
	checkErr(t, err)
	if page.GetTotal() != 0 || len(panel.lastBatch) != 0 {
		t.Fatal("空 DataScope 发出了远端查询")
	}
	if _, err = server.GetAccount(first, detail); err != nil {
		t.Fatal(err)
	}
	panel.failed = true
	_, err = server.GetAccountUsage(first, detail)
	expectStatus(t, err, codes.Unavailable)
	panel.failed = false
	delete(panel.accounts, "tenant-a")
	_, err = server.GetAccount(first, detail)
	expectStatus(t, err, codes.NotFound)
	checkErr(t, db.WithContext(ctx).Model(&accountBinding{}).Where("id = ?", id).Update("is_deleted", 1).Error)
	_, err = server.GetAccount(first, detail)
	expectStatus(t, err, codes.NotFound)
	page, err = server.ListAccounts(first, &v1.ListAccountsRequest{Current: 1, Size: 10})
	checkErr(t, err)
	if page.Total != 0 {
		t.Fatalf("已删除账户仍占用有效分页 %d", page.Total)
	}
	_, err = server.BindAccount(platform, &v1.BindAccountRequest{Username: "Tenant-A", TenantId: firstTenant, OwnerUserId: firstOwner, PreviewVersion: version})
	expectStatus(t, err, codes.AlreadyExists)
}
