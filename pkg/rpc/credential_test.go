// Package rpc_test 验证基于机器 JWT 身份的设置命名空间与租户白名单授权。
package rpc_test

import (
	"context"
	"testing"

	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/rpc/rpctest"
	"github.com/go-blade/pkg/tenant"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// TestHasUserIdentityMetadata 验证任意用户身份 Metadata 键识别（含空值键）。
func TestHasUserIdentityMetadata(t *testing.T) {
	if rpc.HasUserIdentityMetadata(metadata.Pairs(rpc.MetadataTenantID, "000000")) {
		t.Fatal("仅包含租户头不应被识别为用户身份")
	}
	for _, key := range []string{rpc.MetadataUserID, rpc.MetadataDeptID, rpc.MetadataRoleID, rpc.MetadataRoleName, rpc.MetadataAccount, rpc.MetadataUserName, rpc.MetadataNickName} {
		if !rpc.HasUserIdentityMetadata(metadata.MD{key: {""}}) {
			t.Fatalf("键 %q 应被识别为用户身份头", key)
		}
	}
}

// TestAuthorizeServiceNamespace 验证基于机器 JWT 的调用方、命名空间隔离与租户白名单授权。
func TestAuthorizeServiceNamespace(t *testing.T) {
	rules := []rpctest.TestMachineRule{{
		Target:   "system",
		Methods:  []string{"/settings.v1.SettingsService/GetRuntimeSetting"},
		Scope:    "blade.rpc.system.runtime-settings",
		Callers:  []string{"vpn", "demo", "unknown"},
		Identity: "either",
	}}
	issuer := rpctest.NewTestMachineIssuer(t, "vpn", "demo", "unknown")
	sec := issuer.ScopedSecurity(t, "system", rules, false)

	policies := map[string]rpc.ServiceCallerPolicy{
		"service-vpn": {
			Caller:            "service-vpn",
			AllowedNamespaces: map[string]struct{}{"vpn": {}},
			AllowedTenants:    map[string]struct{}{"100001": {}},
		},
		"service-demo": {
			Caller:            "service-demo",
			AllowedNamespaces: map[string]struct{}{"demo": {}},
		},
	}

	makeMachineCtx := func(service, tid string) context.Context {
		tok := issuer.SignToken(t, service, "service-system", jwt.RPCMachineScope, "blade.rpc.system.runtime-settings", jwt.RPCTenantScope(tid))
		md := metadata.Pairs(rpc.MetadataAuthorization, "Bearer "+tok, rpc.MetadataTenantID, tid)
		ctx, err := sec.Authorize(metadata.NewIncomingContext(t.Context(), md), "/settings.v1.SettingsService/GetRuntimeSetting")
		if err != nil {
			t.Fatalf("签发合法测试机器 JWT 校验失败: %v", err)
		}
		return tenant.WithTenant(ctx, tid)
	}

	// 1. 无机器身份上下文直接返回 Unauthenticated
	if _, _, err := rpc.AuthorizeServiceNamespace(tenant.WithTenant(t.Context(), "100001"), "vpn", policies); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("无机器身份时必须返回 Unauthenticated，实际 %v", err)
	}

	// 2. 合法 VPN 调用方读取 vpn 命名空间与允许租户
	caller, tid, err := rpc.AuthorizeServiceNamespace(makeMachineCtx("vpn", "100001"), "vpn", policies)
	if err != nil || caller != "service-vpn" || tid != "100001" {
		t.Fatalf("期望授权 service-vpn，实际 caller=%q tid=%q err=%v", caller, tid, err)
	}

	// 3. 跨命名空间拒绝
	if _, _, err := rpc.AuthorizeServiceNamespace(makeMachineCtx("vpn", "100001"), "demo", policies); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("跨命名空间应返回 PermissionDenied，实际 %v", err)
	}

	// 4. 空命名空间拒绝
	if _, _, err := rpc.AuthorizeServiceNamespace(makeMachineCtx("vpn", "100001"), "", policies); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("空命名空间应返回 PermissionDenied，实际 %v", err)
	}

	// 5. 非白名单租户拒绝
	if _, _, err := rpc.AuthorizeServiceNamespace(makeMachineCtx("vpn", "100002"), "vpn", policies); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("非白名单租户应返回 PermissionDenied，实际 %v", err)
	}

	// 6. 空租户白名单的 service-demo 允许已签名的任意租户，但仍受命名空间约束
	if caller, tid, err = rpc.AuthorizeServiceNamespace(makeMachineCtx("demo", "100002"), "demo", policies); err != nil || caller != "service-demo" || tid != "100002" {
		t.Fatalf("期望授权 service-demo，实际 caller=%q tid=%q err=%v", caller, tid, err)
	}
	if _, _, err := rpc.AuthorizeServiceNamespace(makeMachineCtx("demo", "100002"), "vpn", policies); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("service-demo 跨命名空间应返回 PermissionDenied，实际 %v", err)
	}

	// 7. 未登记调用方拒绝
	if _, _, err := rpc.AuthorizeServiceNamespace(makeMachineCtx("unknown", "100001"), "vpn", policies); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("未登记调用方应返回 PermissionDenied，实际 %v", err)
	}
}
