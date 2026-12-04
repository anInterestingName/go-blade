// Package access 验证内部 gRPC 转发身份的边界。
package access

import (
	"context"
	"net"
	"testing"
	"time"

	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type probeServer struct {
	commercev1.UnimplementedCommerceServiceServer
}

// ListCategories 实现隔离测试所需的契约响应。
func (*probeServer) ListCategories(ctx context.Context, _ *commercev1.Empty) (*commercev1.CategoryList, error) {
	c := jwt.FromClaims(ctx)
	if c == nil || c.UserID != 7 || c.TenantID != "shop" || tenant.FromTenant(ctx) != "shop" || c.DeptID != 0 || c.RoleName != "" {
		return nil, status.Error(codes.Internal, "转发身份上下文不正确")
	}
	return &commercev1.CategoryList{}, nil
}

// TestPlainRPCRequiresExplicitTenantAndUser 验证转发身份只采用唯一明确的租户和用户标识。
func TestPlainRPCRequiresExplicitTenantAndUser(t *testing.T) {
	a := ForwardedIdentity{Tenant: "shop"}
	s := rpc.NewServer(grpc.ChainUnaryInterceptor(a.Unary()))
	commercev1.RegisterCommerceServiceServer(s, &probeServer{})
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go s.Serve(lis)
	t.Cleanup(s.Stop)
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	client := commercev1.NewCommerceServiceClient(conn)
	for _, tc := range []struct {
		name string
		md   metadata.MD
		code codes.Code
	}{
		{"valid", metadata.Pairs(rpc.MetadataTenantID, "shop", rpc.MetadataUserID, "7", rpc.MetadataDeptID, "999", rpc.MetadataRoleName, "admin"), codes.OK},
		{"missing", nil, codes.Unauthenticated},
		{"tenant missing", metadata.Pairs(rpc.MetadataUserID, "7"), codes.Unauthenticated},
		{"cross tenant", metadata.Pairs(rpc.MetadataTenantID, "other", rpc.MetadataUserID, "7"), codes.PermissionDenied},
		{"duplicate tenant", metadata.Pairs(rpc.MetadataTenantID, "shop", rpc.MetadataTenantID, "other", rpc.MetadataUserID, "7"), codes.Unauthenticated},
		{"invalid user", metadata.Pairs(rpc.MetadataTenantID, "shop", rpc.MetadataUserID, "-1"), codes.Unauthenticated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(metadata.NewOutgoingContext(context.Background(), tc.md), time.Second)
			defer cancel()
			_, err := client.ListCategories(ctx, &commercev1.Empty{})
			if status.Code(err) != tc.code {
				t.Fatalf("got %v, want %v", err, tc.code)
			}
		})
	}
}
