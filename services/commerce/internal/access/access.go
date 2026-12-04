// Package access 验证内部 RPC 转发的身份，并对接 System 实时授权。
package access

import (
	"context"
	"strconv"
	"strings"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// ForwardedIdentity 提取经过网关转发的用户及经营租户标识。
type ForwardedIdentity struct {
	// Tenant 是服务唯一经营租户。
	Tenant string
}

// Unary 验证转发身份字段并注入上下文，实际授权由 System 复核。
func (a ForwardedIdentity) Unary() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		if !strings.HasPrefix(info.FullMethod, "/commerce.v1.CommerceService/") && !strings.HasPrefix(info.FullMethod, "/commerce.v1.CommercePaymentService/") {
			return next(ctx, req)
		}
		md, _ := metadata.FromIncomingContext(ctx)
		tids, uids := md.Get(rpc.MetadataTenantID), md.Get(rpc.MetadataUserID)
		if info.FullMethod == v1.CommercePaymentService_NotifyPayment_FullMethodName {
			if rpc.MachineCaller(ctx) != "gateway" || rpc.HasUserIdentityMetadata(md) {
				return nil, status.Error(codes.PermissionDenied, "支付通知需要网关机器身份")
			}
			if len(tids) != 1 || a.Tenant == "" || tids[0] != a.Tenant {
				return nil, status.Error(codes.PermissionDenied, "经营租户不匹配")
			}
			return next(tenant.WithTenant(ctx, a.Tenant), req)
		}
		if len(tids) != 1 || len(uids) != 1 {
			return nil, status.Error(codes.Unauthenticated, "缺少明确身份")
		}
		uid, err := strconv.ParseInt(uids[0], 10, 64)
		if err != nil || uid <= 0 || strconv.FormatInt(uid, 10) != uids[0] {
			return nil, status.Error(codes.Unauthenticated, "身份无效")
		}
		if a.Tenant == "" || tids[0] != a.Tenant {
			return nil, status.Error(codes.PermissionDenied, "经营租户不匹配")
		}
		ctx = tenant.WithTenant(ctx, a.Tenant)
		ctx = jwt.WithClaims(ctx, &jwt.BladeClaims{UserID: uid, TenantID: a.Tenant, Category: jwt.TokenTypeAccess})
		return next(ctx, req)
	}
}
