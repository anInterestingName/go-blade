// Package access 验证实时后台授权适配器失败关闭及身份、目标和范围边界。
package access

import (
	"context"
	"testing"

	v1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/contract"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var _ rpc.BusinessAuthorizer = ContractAuthorizer{}

type policyClient struct {
	response *v1.ResolveBusinessAccessResponse
	err      error
	calls    int
}

// ResolveBusinessAccess 返回测试授权结果并核对请求action和目标。
func (p *policyClient) ResolveBusinessAccess(ctx context.Context, r *v1.ResolveBusinessAccessRequest, _ ...grpc.CallOption) (*v1.ResolveBusinessAccessResponse, error) {
	p.calls++
	if r.Permission != "commerce:asset:adjust" || r.TargetUserId != 8 {
		panic("unexpected authorization request")
	}
	return p.response, p.err
}

// TestBusinessPolicy 验证授权失败、返回错身份、无效范围和目标均不降级放行。
func TestBusinessPolicy(t *testing.T) {
	ctx := jwt.WithClaims(tenant.WithTenant(t.Context(), "shop"), &jwt.BladeClaims{TenantID: "shop", UserID: 7, DeptID: 999, RoleName: "admin"})
	good := func() *v1.ResolveBusinessAccessResponse {
		return &v1.ResolveBusinessAccessResponse{Allowed: true, UserId: 7, DeptId: 81, DeptIds: []int64{81, 82}, IncludeSelf: true, TargetUserValid: true, TargetDeptId: 82}
	}
	for _, test := range []struct {
		name   string
		mutate func(*v1.ResolveBusinessAccessResponse)
		err    error
		want   codes.Code
	}{
		{name: "union", want: codes.OK}, {name: "unavailable", err: status.Error(codes.Internal, "secret raw"), want: codes.Unavailable},
		{name: "revoked", err: status.Error(codes.PermissionDenied, "raw"), want: codes.PermissionDenied},
		{name: "wrong actor", mutate: func(r *v1.ResolveBusinessAccessResponse) { r.UserId = 8 }, want: codes.PermissionDenied},
		{name: "target invalid", mutate: func(r *v1.ResolveBusinessAccessResponse) { r.TargetUserValid = false }, want: codes.PermissionDenied},
		{name: "bad departments", mutate: func(r *v1.ResolveBusinessAccessResponse) { r.DeptIds = []int64{0} }, want: codes.PermissionDenied},
	} {
		t.Run(test.name, func(t *testing.T) {
			r := good()
			if test.mutate != nil {
				test.mutate(r)
			}
			p := &policyClient{response: r, err: test.err}
			next, dept, err := (BusinessPolicy{System: p}).Authorize(ctx, "commerce:asset:adjust", 8)
			if status.Code(err) != test.want {
				t.Fatal(err)
			}
			if test.want == codes.OK {
				scope, ok := database.FromDataScope(next)
				if !ok || scope.Type != database.DataScopeUnion || !scope.IncludeSelf || len(scope.DeptIDs) != 2 || dept != 82 || jwt.FromClaims(next).DeptID != 81 {
					t.Fatal(scope, dept)
				}
			}
		})
	}
	_, _, err := (BusinessPolicy{}).Authorize(ctx, "commerce:asset:adjust", 8)
	if status.Code(err) != codes.Unavailable {
		t.Fatal(err)
	}
}

type multiPolicyClient struct {
	calls  []string
	target []int64
	fn     func(ctx context.Context, r *v1.ResolveBusinessAccessRequest) (*v1.ResolveBusinessAccessResponse, error)
}

func (m *multiPolicyClient) ResolveBusinessAccess(ctx context.Context, r *v1.ResolveBusinessAccessRequest, _ ...grpc.CallOption) (*v1.ResolveBusinessAccessResponse, error) {
	m.calls = append(m.calls, r.Permission)
	m.target = append(m.target, r.TargetUserId)
	return m.fn(ctx, r)
}

// TestContractAuthorizer 验证 ContractAuthorizer 对多权限组合模式、目标用户及 Fail-Closed 边界的适配行为。
func TestContractAuthorizer(t *testing.T) {
	ctx := jwt.WithClaims(tenant.WithTenant(t.Context(), "shop"), &jwt.BladeClaims{
		TenantID: "shop",
		UserID:   7,
		DeptID:   999,
		RoleName: "admin",
	})

	t.Run("input guards and zero-value fail closed", func(t *testing.T) {
		authz := (BusinessPolicy{System: &multiPolicyClient{
			fn: func(context.Context, *v1.ResolveBusinessAccessRequest) (*v1.ResolveBusinessAccessResponse, error) {
				t.Fatal("should not call system on invalid inputs")
				return nil, nil
			},
		}}).ContractAuthorizer()

		_, _, err := authz.Authorize(nil, []string{"p1"}, contract.PermissionModeAll, 0)
		if status.Code(err) != codes.Unauthenticated {
			t.Fatalf("expected Unauthenticated for nil ctx, got %v", err)
		}

		_, _, err = authz.Authorize(tenant.WithTenant(t.Context(), "shop"), []string{"p1"}, contract.PermissionModeAll, 0)
		if status.Code(err) != codes.Unauthenticated {
			t.Fatalf("expected Unauthenticated for missing claims, got %v", err)
		}

		mismatchCtx := jwt.WithClaims(tenant.WithTenant(t.Context(), "other"), &jwt.BladeClaims{TenantID: "shop", UserID: 7})
		_, _, err = authz.Authorize(mismatchCtx, []string{"p1"}, contract.PermissionModeAll, 0)
		if status.Code(err) != codes.Unauthenticated {
			t.Fatalf("expected Unauthenticated for mismatched tenant, got %v", err)
		}

		_, _, err = authz.Authorize(ctx, []string{"p1"}, contract.PermissionModeAll, -1)
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("expected InvalidArgument for negative targetUserID, got %v", err)
		}

		_, _, err = authz.Authorize(ctx, nil, contract.PermissionModeAll, 0)
		if status.Code(err) != codes.PermissionDenied {
			t.Fatalf("expected PermissionDenied for empty permissions, got %v", err)
		}

		_, _, err = authz.Authorize(ctx, []string{"p1", "  "}, contract.PermissionModeAny, 0)
		if status.Code(err) != codes.PermissionDenied {
			t.Fatalf("expected PermissionDenied for blank permission, got %v", err)
		}

		_, _, err = authz.Authorize(ctx, []string{"p1"}, contract.PermissionMode(99), 0)
		if status.Code(err) != codes.PermissionDenied {
			t.Fatalf("expected PermissionDenied for unsupported mode, got %v", err)
		}

		_, _, err = (ContractAuthorizer{}).Authorize(ctx, []string{"p1"}, contract.PermissionModeAny, 0)
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("expected Unavailable for zero-value ContractAuthorizer, got %v", err)
		}
	})

	t.Run("PermissionModeAll and Unspecified", func(t *testing.T) {
		client := &multiPolicyClient{
			fn: func(_ context.Context, r *v1.ResolveBusinessAccessRequest) (*v1.ResolveBusinessAccessResponse, error) {
				if r.Permission == "p:all" {
					return &v1.ResolveBusinessAccessResponse{Allowed: true, UserId: 7, DeptId: 81, AllData: true, TargetUserValid: true, TargetDeptId: 82}, nil
				}
				return &v1.ResolveBusinessAccessResponse{Allowed: true, UserId: 7, DeptId: 83, DeptIds: []int64{83}, IncludeSelf: true, TargetUserValid: true, TargetDeptId: 84}, nil
			},
		}
		authz := (BusinessPolicy{System: client}).ContractAuthorizer()

		next, dept, err := authz.Authorize(ctx, []string{"p:all", "p:union"}, contract.PermissionModeAll, snowflake.ID(8))
		if err != nil {
			t.Fatal(err)
		}
		scope, ok := database.FromDataScope(next)
		if !ok || scope.Type != database.DataScopeUnion || dept != 84 || jwt.FromClaims(next).DeptID != 83 {
			t.Fatalf("unexpected narrowed scope=%+v dept=%d claims=%+v", scope, dept, jwt.FromClaims(next))
		}
		if len(client.calls) != 2 || client.target[0] != 8 || client.target[1] != 8 {
			t.Fatalf("unexpected calls=%v targets=%v", client.calls, client.target)
		}

		client.calls = nil
		_, _, err = authz.Authorize(ctx, []string{"p:all"}, contract.PermissionModeUnspecified, 0)
		if err != nil {
			t.Fatal(err)
		}
		if len(client.calls) != 1 {
			t.Fatalf("expected 1 call, got %d", len(client.calls))
		}

		failClient := &multiPolicyClient{
			fn: func(_ context.Context, r *v1.ResolveBusinessAccessRequest) (*v1.ResolveBusinessAccessResponse, error) {
				if r.Permission == "p1" {
					return &v1.ResolveBusinessAccessResponse{Allowed: true, UserId: 7, DeptId: 81, AllData: true}, nil
				}
				return nil, status.Error(codes.PermissionDenied, "denied")
			},
		}
		_, _, err = (BusinessPolicy{System: failClient}).ContractAuthorizer().Authorize(ctx, []string{"p1", "p2", "p3"}, contract.PermissionModeAll, 0)
		if status.Code(err) != codes.PermissionDenied || len(failClient.calls) != 2 {
			t.Fatalf("expected short-circuit PermissionDenied at 2nd call, got err=%v calls=%v", err, failClient.calls)
		}
	})

	t.Run("PermissionModeAny short-circuits and preserves failures", func(t *testing.T) {
		client := &multiPolicyClient{
			fn: func(_ context.Context, r *v1.ResolveBusinessAccessRequest) (*v1.ResolveBusinessAccessResponse, error) {
				switch r.Permission {
				case "p1":
					return nil, status.Error(codes.PermissionDenied, "nope")
				case "p2":
					return &v1.ResolveBusinessAccessResponse{Allowed: true, UserId: 7, DeptId: 91, DeptIds: []int64{91}, TargetUserValid: true, TargetDeptId: 92}, nil
				default:
					t.Fatalf("unexpected 3rd call %s", r.Permission)
					return nil, nil
				}
			},
		}
		next, dept, err := (BusinessPolicy{System: client}).ContractAuthorizer().Authorize(ctx, []string{"p1", "p2", "p3"}, contract.PermissionModeAny, 15)
		if err != nil {
			t.Fatal(err)
		}
		scope, ok := database.FromDataScope(next)
		if !ok || scope.Type != database.DataScopeUnion || dept != 92 || len(client.calls) != 2 {
			t.Fatalf("unexpected result scope=%+v dept=%d calls=%v", scope, dept, client.calls)
		}

		allDenied := &multiPolicyClient{
			fn: func(context.Context, *v1.ResolveBusinessAccessRequest) (*v1.ResolveBusinessAccessResponse, error) {
				return nil, status.Error(codes.PermissionDenied, "denied")
			},
		}
		_, _, err = (BusinessPolicy{System: allDenied}).ContractAuthorizer().Authorize(ctx, []string{"p1", "p2"}, contract.PermissionModeAny, 0)
		if status.Code(err) != codes.PermissionDenied || len(allDenied.calls) != 2 {
			t.Fatalf("expected PermissionDenied after 2 calls, got err=%v calls=%v", err, allDenied.calls)
		}

		unauthClient := &multiPolicyClient{
			fn: func(_ context.Context, r *v1.ResolveBusinessAccessRequest) (*v1.ResolveBusinessAccessResponse, error) {
				return nil, status.Error(codes.Unauthenticated, "expired")
			},
		}
		_, _, err = (BusinessPolicy{System: unauthClient}).ContractAuthorizer().Authorize(ctx, []string{"p1", "p2"}, contract.PermissionModeAny, 0)
		if status.Code(err) != codes.Unauthenticated || len(unauthClient.calls) != 1 {
			t.Fatalf("expected Unauthenticated short-circuit at 1st call, got err=%v calls=%v", err, unauthClient.calls)
		}

		mixedErrClient := &multiPolicyClient{
			fn: func(_ context.Context, r *v1.ResolveBusinessAccessRequest) (*v1.ResolveBusinessAccessResponse, error) {
				if r.Permission == "p1" {
					return nil, status.Error(codes.Internal, "down")
				}
				return nil, status.Error(codes.PermissionDenied, "denied")
			},
		}
		_, _, err = (BusinessPolicy{System: mixedErrClient}).ContractAuthorizer().Authorize(ctx, []string{"p1", "p2"}, contract.PermissionModeAny, 0)
		if status.Code(err) != codes.Unavailable || len(mixedErrClient.calls) != 2 {
			t.Fatalf("expected Unavailable when p1 failed with internal error and p2 denied, got err=%v calls=%v", err, mixedErrClient.calls)
		}
	})
}

// TestContractAuthorizerRecordsVerifiedPermissions 验证契约授权上下文标记防伪造、防越权与防重复授权契约。
func TestContractAuthorizerRecordsVerifiedPermissions(t *testing.T) {
	ctx := jwt.WithClaims(tenant.WithTenant(t.Context(), "shop"), &jwt.BladeClaims{TenantID: "shop", UserID: 7, DeptID: 999, RoleName: "operator"})
	p := &policyClient{
		response: &v1.ResolveBusinessAccessResponse{
			Allowed:         true,
			UserId:          7,
			DeptId:          81,
			DeptIds:         []int64{81, 82},
			IncludeSelf:     true,
			TargetUserValid: true,
			TargetDeptId:    82,
		},
	}
	authCtx, dept, err := (BusinessPolicy{System: p}).ContractAuthorizer().Authorize(ctx, []string{"commerce:asset:adjust"}, contract.PermissionModeAll, 8)
	if err != nil {
		t.Fatalf("unexpected authorize error: %v", err)
	}
	if dept != 82 || p.calls != 1 {
		t.Fatalf("unexpected dept=%d calls=%d", dept, p.calls)
	}
	if !HasContractPermission(authCtx, "commerce:asset:adjust", 8) {
		t.Fatal("expected verified permission for target 8")
	}
	if HasContractPermission(authCtx, "commerce:asset:adjust", 9) {
		t.Fatal("different target user must not reuse verified permission")
	}
	if HasContractPermission(authCtx, "commerce:catalog:publish", 8) {
		t.Fatal("ungranted conditional permission must not be marked verified")
	}
	tamperedTenant := tenant.WithTenant(authCtx, "other")
	if HasContractPermission(tamperedTenant, "commerce:asset:adjust", 8) {
		t.Fatal("tenant mismatch must invalidate verified permission")
	}
	tamperedUser := jwt.WithClaims(authCtx, &jwt.BladeClaims{TenantID: "shop", UserID: 99, DeptID: 81})
	if HasContractPermission(tamperedUser, "commerce:asset:adjust", 8) {
		t.Fatal("user mismatch must invalidate verified permission")
	}
}
