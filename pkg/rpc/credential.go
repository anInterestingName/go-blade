// Package rpc 提供统一的 gRPC 治理、身份传递和内网服务鉴权。
package rpc

import (
	"context"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"os"
	"strings"

	"github.com/go-blade/pkg/tenant"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	serviceCredentialKey = "blade-service-credential"
	// MetadataServiceCaller 表示内网服务调用方名称的 gRPC Metadata 键名。
	MetadataServiceCaller = "blade-service-name"
)

// ServiceCallerPolicy 定义单个受信内网调用方允许访问的设置命名空间与租户白名单。
type ServiceCallerPolicy struct {
	// Caller 调用方唯一服务标识（如 "service-vpn"）。
	Caller string
	// Credential 与调用方共享的 32 字节 Base64URL 服务凭证。
	Credential string
	// AllowedNamespaces 允许该调用方读取的设置命名空间白名单（如 "vpn"）。
	AllowedNamespaces map[string]struct{}
	// AllowedTenants 限定调用方可访问的租户。机器设置读取要求名单非空。
	AllowedTenants map[string]struct{}
}

// HasUserIdentityMetadata 判断元数据是否包含任意用户身份键，包括没有有效值的键。
func HasUserIdentityMetadata(md metadata.MD) bool {
	for key := range md {
		switch strings.ToLower(key) {
		case MetadataUserID, MetadataDeptID, MetadataRoleID, MetadataRoleName, MetadataAccount, MetadataUserName, MetadataNickName:
			return true
		}
	}
	return false
}

// LoadServiceCredential 从部署挂载的密钥文件读取 32 字节随机凭证的无填充 Base64URL 表示。
func LoadServiceCredential(path string) (string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", errors.New("service credential file is unavailable")
	}
	return validateServiceCredential(strings.TrimSpace(string(raw)))
}

// ResolveServiceCredential 校验配置中心凭证，或从部署文件读取凭证。
func ResolveServiceCredential(value, path string) (string, error) {
	if value == "" {
		return LoadServiceCredential(path)
	}
	if path != "" {
		return "", errors.New("service credential has multiple sources")
	}
	return validateServiceCredential(value)
}

func validateServiceCredential(value string) (string, error) {
	decoded, err := base64.RawURLEncoding.Strict().DecodeString(value)
	if err != nil || len(decoded) != 32 || base64.RawURLEncoding.EncodeToString(decoded) != value {
		return "", errors.New("service credential is invalid")
	}
	return value, nil
}

// WithServiceCredential 在出站调用上设置仅供目标服务使用的凭证。
func WithServiceCredential(ctx context.Context, credential string) context.Context {
	md, _ := metadata.FromOutgoingContext(ctx)
	if md == nil {
		md = metadata.MD{}
	} else {
		md = md.Copy()
	}
	md.Set(serviceCredentialKey, credential)
	return metadata.NewOutgoingContext(ctx, md)
}

// WithServiceCaller 在出站调用 Metadata 中附加调用方服务名与凭证，并保留原有租户及用户声明。
func WithServiceCaller(ctx context.Context, caller, credential string) context.Context {
	md, _ := metadata.FromOutgoingContext(ctx)
	if md == nil {
		md = metadata.MD{}
	} else {
		md = md.Copy()
	}
	md.Set(MetadataServiceCaller, strings.TrimSpace(caller))
	md.Set(serviceCredentialKey, strings.TrimSpace(credential))
	return metadata.NewOutgoingContext(ctx, md)
}

// AuthorizeServiceCredential 核验固定服务凭证和明确声明的租户授权。
func AuthorizeServiceCredential(ctx context.Context, credential string, allowedTenants map[string]struct{}) (string, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	secrets := md.Get(serviceCredentialKey)
	tenants := md.Get(MetadataTenantID)
	if credential == "" || len(secrets) != 1 || subtle.ConstantTimeCompare([]byte(secrets[0]), []byte(credential)) != 1 || len(tenants) != 1 || tenants[0] == "" {
		return "", status.Error(codes.Unauthenticated, "内网服务身份无效")
	}
	if _, ok := allowedTenants[tenants[0]]; !ok || tenants[0] != tenant.FromTenant(ctx) {
		return "", status.Error(codes.PermissionDenied, "租户无履约授权")
	}
	return tenants[0], nil
}

// AuthorizeServiceNamespace 校验入站 gRPC 调用方凭证、目标设置命名空间及明确租户授权。
func AuthorizeServiceNamespace(ctx context.Context, namespace string, policies map[string]ServiceCallerPolicy) (string, string, error) {
	if machine := MachineCaller(ctx); machine != "" {
		caller := "service-" + machine
		policy, ok := policies[caller]
		if _, allowed := policy.AllowedNamespaces[namespace]; !ok || !allowed {
			return "", "", status.Error(codes.PermissionDenied, "调用方无权访问该设置命名空间")
		}
		tid := tenant.FromTenant(ctx)
		if _, allowed := policy.AllowedTenants[tid]; len(policy.AllowedTenants) != 0 && !allowed {
			return "", "", status.Error(codes.PermissionDenied, "当前调用方无权读取该租户配置")
		}
		return caller, tid, nil
	}
	md, _ := metadata.FromIncomingContext(ctx)
	callers := md.Get(MetadataServiceCaller)
	secrets := md.Get(serviceCredentialKey)
	tenants := md.Get(MetadataTenantID)
	if len(callers) != 1 || len(secrets) != 1 || len(tenants) != 1 {
		return "", "", status.Error(codes.Unauthenticated, "内网服务身份无效")
	}
	caller := strings.TrimSpace(callers[0])
	secret := secrets[0]
	mdTenant := strings.TrimSpace(tenants[0])
	if caller == "" || secret == "" || mdTenant == "" {
		return "", "", status.Error(codes.Unauthenticated, "内网服务身份无效")
	}
	policy, exists := policies[caller]
	if !exists || policy.Credential == "" || subtle.ConstantTimeCompare([]byte(secret), []byte(policy.Credential)) != 1 {
		return "", "", status.Error(codes.Unauthenticated, "内网服务身份无效")
	}
	if mdTenant != tenant.FromTenant(ctx) {
		return "", "", status.Error(codes.Unauthenticated, "内网服务租户声明不一致")
	}
	if len(policy.AllowedTenants) > 0 {
		if _, ok := policy.AllowedTenants[mdTenant]; !ok {
			return "", "", status.Error(codes.PermissionDenied, "当前调用方无权读取该租户配置")
		}
	}
	if namespace == "" {
		return "", "", status.Error(codes.PermissionDenied, "设置命名空间未授权")
	}
	if _, ok := policy.AllowedNamespaces[namespace]; !ok {
		return "", "", status.Error(codes.PermissionDenied, "调用方无权访问该设置命名空间")
	}
	return caller, mdTenant, nil
}
