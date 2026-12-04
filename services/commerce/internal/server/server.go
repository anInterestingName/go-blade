// Package server 实现商城 RPC，通过 System 统一校验操作权限和数据范围。
package server

import (
	"context"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/access"
	"github.com/go-blade/services/commerce/internal/asset"
	"github.com/go-blade/services/commerce/internal/catalog"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/entitlement"
	"github.com/go-blade/services/commerce/internal/inventory"
	"github.com/go-blade/services/commerce/internal/order"
	"github.com/go-blade/services/commerce/internal/reconciliation"
	"github.com/go-blade/services/commerce/internal/servicefulfillment"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

// Policy 由 System 内部授权契约适配器提供操作权限、数据范围和目标用户部门。
type Policy interface {
	// Authorize 返回可信数据范围及目标部门，权限失败使用已收敛的 gRPC 状态。
	Authorize(context.Context, string, snowflake.ID) (context.Context, snowflake.ID, error)
}

// Server 隐藏领域编排；不会把内部SQL或密文错误直出RPC。
type Server struct {
	v1.UnimplementedCommerceServiceServer
	db        *gorm.DB
	tenant    string
	policy    Policy
	catalog   catalog.Service
	asset     asset.Service
	inventory inventory.Service
	order     order.Service
	files     entitlement.Service
	reconcile reconciliation.Service
}

// New 装配商城业务及授权策略。
func New(db *gorm.DB, tenant string, keys *inventory.Keyring, resource entitlement.Resource, policy Policy) *Server {
	return NewWithProviders(db, tenant, keys, resource, policy, nil)
}

// NewWithProviders 装配可选的业务服务交付方。
func NewWithProviders(db *gorm.DB, tenant string, keys *inventory.Keyring, resource entitlement.Resource, policy Policy, providers servicefulfillment.Providers) *Server {
	f := entitlement.Service{DB: db, Tenant: tenant, Resource: resource}
	i := inventory.Service{DB: db, Tenant: tenant, Keys: keys}
	c := catalog.Service{DB: db, Tenant: tenant, Files: f, Providers: providers}
	return &Server{db: db, tenant: tenant, policy: policy, catalog: c, asset: asset.Service{DB: db, Tenant: tenant}, inventory: i, order: order.Service{DB: db, Tenant: tenant, Inventory: i, Catalog: c}, files: f, reconcile: reconciliation.Service{DB: db, Tenant: tenant}}
}

// WithUserDirectory 装配后台积分用户目录，须在注册 RPC 前调用。
func (s *Server) WithUserDirectory(directory asset.UserDirectory) *Server {
	s.asset.Directory = directory
	return s
}

// WithBuyerDirectory 装配订单名称专用目录，须在注册 RPC 前调用。
func (s *Server) WithBuyerDirectory(directory order.BuyerDirectory) *Server {
	s.order.Directory = directory
	return s
}

func (s *Server) authorize(ctx context.Context, permission, targetRaw string) (context.Context, snowflake.ID, error) {
	if _, err := domain.Open(ctx, s.db, s.tenant); err != nil {
		return ctx, 0, domain.PublicError(err)
	}
	target, e := domain.OptionalID(targetRaw)
	if e != nil {
		return ctx, 0, domain.PublicError(e)
	}
	id := snowflake.ID(0)
	if target != nil {
		id = *target
	}
	if access.HasContractPermission(ctx, permission, id) {
		return ctx, rpc.TargetDeptFromContext(ctx), nil
	}
	if s.policy == nil {
		return ctx, 0, domain.PublicError(domain.Fail(xerr.CommerceScopeUnavailable))
	}
	next, dept, e := s.policy.Authorize(ctx, permission, id)
	if e != nil {
		switch status.Code(e) {
		case codes.PermissionDenied, codes.Unauthenticated, codes.Unavailable:
			return ctx, 0, e
		default:
			return ctx, 0, domain.PublicError(e)
		}
	}
	scope, ok := database.FromDataScope(next)
	before, after := jwt.FromClaims(ctx), jwt.FromClaims(next)
	if !ok || scope.Type == 0 || after == nil || before.UserID != after.UserID || before.TenantID != after.TenantID {
		return ctx, 0, domain.PublicError(domain.Fail(xerr.CommerceScopeUnavailable))
	}
	if _, err := domain.Open(next, s.db, s.tenant); err != nil {
		return ctx, 0, domain.PublicError(err)
	}
	return next, dept, nil
}
