// Package rpc 验证内网服务凭证与租户授权。
package rpc

import (
	"context"
	"encoding/base64"
	"os"
	"path/filepath"
	"testing"

	"github.com/go-blade/pkg/tenant"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// TestServiceCredential 核验合法凭证、被篡改租户和重复身份头。
func TestServiceCredential(t *testing.T) {
	value := base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	path := filepath.Join(t.TempDir(), "credential")
	if err := os.WriteFile(path, []byte(value+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	credential, err := LoadServiceCredential(path)
	if err != nil || credential != value {
		t.Fatal("service credential was not loaded")
	}
	outgoing := WithServiceCredential(context.Background(), credential)
	md, _ := metadata.FromOutgoingContext(outgoing)
	md.Set(MetadataTenantID, "shop")
	ctx := tenant.WithTenant(metadata.NewIncomingContext(t.Context(), md), "shop")
	allowed := map[string]struct{}{"shop": {}}
	if tenantID, err := AuthorizeServiceCredential(ctx, credential, allowed); err != nil || tenantID != "shop" {
		t.Fatalf("expected authorized tenant: %v", err)
	}
	if _, err := AuthorizeServiceCredential(tenant.WithTenant(ctx, "other"), credential, allowed); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected tenant rejection: %v", err)
	}
	if _, err := AuthorizeServiceCredential(ctx, "wrong", allowed); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected identity rejection: %v", err)
	}
	md.Append(serviceCredentialKey, credential)
	if _, err := AuthorizeServiceCredential(ctx, credential, allowed); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected ambiguous identity rejection: %v", err)
	}
}

// TestResolveServiceCredential 验证内联凭证与文件凭证使用同样的格式校验。
func TestResolveServiceCredential(t *testing.T) {
	value := base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	if got, err := ResolveServiceCredential(value, ""); err != nil || got != value {
		t.Fatal("valid inline credential was rejected")
	}
	for _, candidate := range []struct{ value, path string }{{value, "duplicate"}, {"invalid", ""}, {value + "=", ""}} {
		if _, err := ResolveServiceCredential(candidate.value, candidate.path); err == nil {
			t.Fatal("invalid or ambiguous inline credential was accepted")
		}
	}
}

// TestAuthorizeServiceNamespace 验证多调用方服务凭证、命名空间隔离、租户白名单及多值头拒绝。
func TestAuthorizeServiceNamespace(t *testing.T) {
	credVPN := base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	credDemoBytes := make([]byte, 32)
	credDemoBytes[0] = 9
	credDemo := base64.RawURLEncoding.EncodeToString(credDemoBytes)

	policies := map[string]ServiceCallerPolicy{
		"service-vpn": {
			Caller:            "service-vpn",
			Credential:        credVPN,
			AllowedNamespaces: map[string]struct{}{"vpn": {}},
			AllowedTenants:    map[string]struct{}{"100001": {}},
		},
		"service-demo": {
			Caller:            "service-demo",
			Credential:        credDemo,
			AllowedNamespaces: map[string]struct{}{"demo": {}},
		},
	}

	makeCtx := func(caller, cred, mdTenant, ctxTenant string) context.Context {
		out := WithServiceCaller(context.Background(), caller, cred)
		md, _ := metadata.FromOutgoingContext(out)
		if mdTenant != "" {
			md.Set(MetadataTenantID, mdTenant)
		}
		return tenant.WithTenant(metadata.NewIncomingContext(t.Context(), md), ctxTenant)
	}

	// 1. 合法 VPN 调用方读取 vpn 命名空间与允许租户
	caller, tid, err := AuthorizeServiceNamespace(makeCtx("service-vpn", credVPN, "100001", "100001"), "vpn", policies)
	if err != nil || caller != "service-vpn" || tid != "100001" {
		t.Fatalf("expected authorized service-vpn, got caller=%q tid=%q err=%v", caller, tid, err)
	}

	// 2. 跨命名空间拒绝
	if _, _, err := AuthorizeServiceNamespace(makeCtx("service-vpn", credVPN, "100001", "100001"), "demo", policies); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected namespace PermissionDenied, got %v", err)
	}

	// 3. 非白名单租户拒绝
	if _, _, err := AuthorizeServiceNamespace(makeCtx("service-vpn", credVPN, "100002", "100002"), "vpn", policies); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected tenant whitelist PermissionDenied, got %v", err)
	}

	// 4. 空租户白名单的 service-demo 允许已核验的任意租户，但仍受命名空间约束
	if caller, tid, err = AuthorizeServiceNamespace(makeCtx("service-demo", credDemo, "100002", "100002"), "demo", policies); err != nil || caller != "service-demo" || tid != "100002" {
		t.Fatalf("expected authorized service-demo, got caller=%q tid=%q err=%v", caller, tid, err)
	}
	if _, _, err := AuthorizeServiceNamespace(makeCtx("service-demo", credDemo, "100002", "100002"), "vpn", policies); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected service-demo cross-namespace PermissionDenied, got %v", err)
	}

	// 5. 错误凭证、未知调用方、缺失租户头、租户声明不一致及多值头拒绝
	if _, _, err := AuthorizeServiceNamespace(makeCtx("service-vpn", credDemo, "100001", "100001"), "vpn", policies); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected wrong credential Unauthenticated, got %v", err)
	}
	if _, _, err := AuthorizeServiceNamespace(makeCtx("unknown", credVPN, "100001", "100001"), "vpn", policies); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected unknown caller Unauthenticated, got %v", err)
	}
	if _, _, err := AuthorizeServiceNamespace(makeCtx("service-vpn", credVPN, "", "100001"), "vpn", policies); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected missing tenant header Unauthenticated, got %v", err)
	}
	if _, _, err := AuthorizeServiceNamespace(makeCtx("service-vpn", credVPN, "100001", "000000"), "vpn", policies); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected tenant mismatch Unauthenticated, got %v", err)
	}

	dupMD := metadata.Pairs(MetadataServiceCaller, "service-vpn", serviceCredentialKey, credVPN, serviceCredentialKey, credVPN, MetadataTenantID, "100001")
	dupCtx := tenant.WithTenant(metadata.NewIncomingContext(t.Context(), dupMD), "100001")
	if _, _, err := AuthorizeServiceNamespace(dupCtx, "vpn", policies); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected duplicate credential header Unauthenticated, got %v", err)
	}
}
