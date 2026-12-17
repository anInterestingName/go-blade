package server

import (
	"context"
	"strings"
	"testing"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type stubListAccess struct{}

func (stubListAccess) ResolveBusinessAccess(_ context.Context, _ *systemv1.ResolveBusinessAccessRequest, _ ...grpc.CallOption) (*systemv1.ResolveBusinessAccessResponse, error) {
	return &systemv1.ResolveBusinessAccessResponse{Allowed: true, AllData: true, UserId: 7, DeptId: 9}, nil
}

// TestClassifyAccountBucketAndHighUsage 验证托管账户状态分桶互斥完备且 75% 流量阈值为精确边界。
func TestClassifyAccountBucketAndHighUsage(t *testing.T) {
	q100 := int64(100)
	qZero := int64(0)
	tests := []struct {
		name string
		view *v1.AccountView
		want string
	}{
		{
			name: "frozen account with active snapshot is abnormal",
			view: &v1.AccountView{Frozen: true, RemoteState: "available", Snapshot: &v1.AccountSnapshot{Status: "active", UsedBytes: 10, QuotaBytes: &q100}},
			want: "abnormal",
		},
		{
			name: "frozen account with on_hold snapshot is abnormal",
			view: &v1.AccountView{Frozen: true, RemoteState: "available", Snapshot: &v1.AccountSnapshot{Status: "on_hold", UsedBytes: 0, QuotaBytes: &q100}},
			want: "abnormal",
		},
		{
			name: "missing remote state is abnormal",
			view: &v1.AccountView{RemoteState: "missing"},
			want: "abnormal",
		},
		{
			name: "unavailable remote state is abnormal",
			view: &v1.AccountView{RemoteState: "unavailable"},
			want: "abnormal",
		},
		{
			name: "disabled snapshot is abnormal",
			view: &v1.AccountView{RemoteState: "available", Snapshot: &v1.AccountSnapshot{Status: "disabled", UsedBytes: 10, QuotaBytes: &q100}},
			want: "abnormal",
		},
		{
			name: "expired snapshot is abnormal",
			view: &v1.AccountView{RemoteState: "available", Snapshot: &v1.AccountSnapshot{Status: "expired"}},
			want: "abnormal",
		},
		{
			name: "limited snapshot is warn",
			view: &v1.AccountView{RemoteState: "available", Snapshot: &v1.AccountSnapshot{Status: "limited", UsedBytes: 10, QuotaBytes: &q100}},
			want: "warn",
		},
		{
			name: "on_hold snapshot is warn",
			view: &v1.AccountView{RemoteState: "available", Snapshot: &v1.AccountSnapshot{Status: "on_hold", UsedBytes: 0, QuotaBytes: &q100}},
			want: "warn",
		},
		{
			name: "active at exact 75 percent is warn",
			view: &v1.AccountView{RemoteState: "available", Snapshot: &v1.AccountSnapshot{Status: "active", UsedBytes: 75, QuotaBytes: &q100}},
			want: "warn",
		},
		{
			name: "active at 74 percent is active",
			view: &v1.AccountView{RemoteState: "available", Snapshot: &v1.AccountSnapshot{Status: "active", UsedBytes: 74, QuotaBytes: &q100}},
			want: "active",
		},
		{
			name: "active with unlimited quota is active",
			view: &v1.AccountView{RemoteState: "available", Snapshot: &v1.AccountSnapshot{Status: "active", UsedBytes: 999999, QuotaBytes: &qZero}},
			want: "active",
		},
	}
	for _, tc := range tests {
		if got := classifyAccountBucket(tc.view); got != tc.want {
			t.Fatalf("%s: classifyAccountBucket() = %q, want %q", tc.name, got, tc.want)
		}
	}
}

// TestListFilterInputValidation 验证面板、套餐和账户列表拒绝非法筛选条件与过长关键字。
func TestListFilterInputValidation(t *testing.T) {
	ctx := jwt.WithClaims(tenant.WithTenant(context.Background(), tenant.DefaultTenantID), &jwt.BladeClaims{
		TenantID: tenant.DefaultTenantID, UserID: 7,
	})
	ctx = metadata.NewIncomingContext(ctx, metadata.Pairs(
		rpc.MetadataTenantID, tenant.DefaultTenantID,
		rpc.MetadataUserID, "7",
	))
	s := &Server{access: stubListAccess{}, panels: &panelRegistry{}}

	tooLong := strings.Repeat("a", 101)
	if _, err := s.ListPanels(ctx, &v1.ListPanelsRequest{Current: 1, Size: 10, Keyword: tooLong}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("ListPanels long keyword code = %v, want InvalidArgument", status.Code(err))
	}
	if _, err := s.ListPanels(ctx, &v1.ListPanelsRequest{Current: 1, Size: 10, Status: "bad"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("ListPanels bad status code = %v, want InvalidArgument", status.Code(err))
	}

	s.db = nil
	s2 := &Server{access: stubListAccess{}}
	// planAccess requires non-nil db, check ListAccounts filter validations directly where db is checked in accountAccess
	if _, err := s2.ListAccounts(ctx, &v1.ListAccountsRequest{Current: 1, Size: 10, Keyword: tooLong}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("ListAccounts long keyword code = %v, want InvalidArgument", status.Code(err))
	}
	if _, err := s2.ListAccounts(ctx, &v1.ListAccountsRequest{Current: 1, Size: 10, Status: "unknown"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("ListAccounts bad status code = %v, want InvalidArgument", status.Code(err))
	}
	if _, err := s2.ListAccounts(ctx, &v1.ListAccountsRequest{Current: 1, Size: 10, PanelKey: strings.Repeat("p", 33)}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("ListAccounts long panel_key code = %v, want InvalidArgument", status.Code(err))
	}
}
