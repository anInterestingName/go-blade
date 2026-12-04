// Package rpc 提供统一的 gRPC 治理、身份传递和内网服务鉴权。
package rpc

import (
	"context"
	"strings"

	"github.com/go-blade/pkg/tenant"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// ServiceCallerPolicy 定义单个受信内网调用方允许访问的设置命名空间与租户白名单。
type ServiceCallerPolicy struct {
	// Caller 调用方唯一服务标识（如 "service-vpn"）。
	Caller string
	// AllowedNamespaces 允许该调用方读取的设置命名空间白名单（如 "vpn"）。
	AllowedNamespaces map[string]struct{}
	// AllowedTenants 限定调用方可访问的租户。为空时由机器令牌已签名的租户 scope 控制。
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

// AuthorizeServiceNamespace 基于已验证的机器 JWT 身份核对调用方服务名、目标设置命名空间及租户白名单。
// 未携带有效机器身份时返回 codes.Unauthenticated；未授权的调用方、命名空间或租户返回 codes.PermissionDenied。
func AuthorizeServiceNamespace(ctx context.Context, namespace string, policies map[string]ServiceCallerPolicy) (string, string, error) {
	machine := MachineCaller(ctx)
	if machine == "" {
		return "", "", status.Error(codes.Unauthenticated, "缺少已授权的机器身份")
	}
	caller := "service-" + machine
	policy, ok := policies[caller]
	if !ok || namespace == "" {
		return "", "", status.Error(codes.PermissionDenied, "调用方无权访问该设置命名空间")
	}
	if _, allowed := policy.AllowedNamespaces[namespace]; !allowed {
		return "", "", status.Error(codes.PermissionDenied, "调用方无权访问该设置命名空间")
	}
	tid := tenant.FromTenant(ctx)
	if tid == "" {
		return "", "", status.Error(codes.Unauthenticated, "缺少租户上下文")
	}
	if len(policy.AllowedTenants) != 0 {
		if _, allowed := policy.AllowedTenants[tid]; !allowed {
			return "", "", status.Error(codes.PermissionDenied, "当前调用方无权读取该租户配置")
		}
	}
	return caller, tid, nil
}
