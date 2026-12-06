// Package testkit 提供跨服务工程测试装配；只供独立测试库使用，不参与生产启动。
package testkit

import (
	"context"
	"strings"
	"testing"

	cv1 "github.com/go-blade/api/proto/commerce/v1"
	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	sv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/contract"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/rpc/rpctest"
	"github.com/go-blade/services/commerce/internal/access"
	"github.com/go-blade/services/commerce/internal/config"
	"github.com/go-blade/services/commerce/internal/inventory"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/order"
	"github.com/go-blade/services/commerce/internal/server"
	"github.com/go-blade/services/commerce/internal/servicefulfillment"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"gorm.io/gorm"
)

// SettledVPNPurchases 经真实商城结算查询读取已核对的 VPN 成交，用于跨服务测试。
func SettledVPNPurchases(ctx context.Context, db *gorm.DB, tenantID string, buyerID int64) ([]fulfillment.SettledPurchase, error) {
	return servicefulfillment.SettledVPNPurchases(ctx, db, tenantID, buyerID)
}

func embeddedContractAuth(operating string, system sv1.SystemServiceClient) (grpc.UnaryServerInterceptor, error) {
	reg, err := contract.Load(
		cv1.File_api_proto_commerce_v1_commerce_proto,
		cv1.File_api_proto_commerce_v1_payment_proto,
		cv1.File_api_proto_commerce_v1_promo_proto,
	)
	if err != nil {
		return nil, err
	}
	contractAuth, err := rpc.NewContractAuthInterceptor(rpc.ContractAuthOptions{
		Registry: reg,
		Services: []string{
			cv1.CommerceService_ServiceDesc.ServiceName,
			cv1.CommercePaymentService_ServiceDesc.ServiceName,
			cv1.CommercePromoService_ServiceDesc.ServiceName,
		},
		FixedTenant: operating,
		Authorizer:  (access.BusinessPolicy{System: system}).ContractAuthorizer(),
	})
	if err != nil {
		return nil, err
	}
	// 共享嵌入式测试 gRPC 服务可能同时托管其他未迁移服务，仅拦截商城、支付与优惠码方法。
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if info == nil || (!strings.HasPrefix(info.FullMethod, "/commerce.v1.CommerceService/") &&
			!strings.HasPrefix(info.FullMethod, "/commerce.v1.CommercePaymentService/") &&
			!strings.HasPrefix(info.FullMethod, "/commerce.v1.CommercePromoService/")) {
			return handler(ctx, req)
		}
		return contractAuth(ctx, req, info, handler)
	}, nil
}

// NewEmbeddedCommerceServer 装配真实领域逻辑及System实时策略；密钥由测试独立提供。
func NewEmbeddedCommerceServer(ctx context.Context, db *gorm.DB, operating string, system sv1.SystemServiceClient, key, hash string) (cv1.CommerceServiceServer, grpc.UnaryServerInterceptor, error) {
	keys, err := inventory.NewKeyring("test", map[string]string{"test": key}, hash)
	if err != nil {
		return nil, nil, err
	}
	auth, err := embeddedContractAuth(operating, system)
	if err != nil {
		return nil, nil, err
	}
	return server.New(db, operating, keys, nil, access.BusinessPolicy{System: system}), auth, nil
}

// FulfillmentProvider 是跨服务测试使用的生产注册配置。
type FulfillmentProvider = config.FulfillmentProvider

// FulfillmentSettingsReader 为跨服务测试提供已配置的商城销售开关。
type FulfillmentSettingsReader = servicefulfillment.SettingsReader

// NewEmbeddedCommerceWithFulfillment 装配真实注册客户端与可单步运行的持久任务派发。
// 当提供 issuer 时，通过内存 RSA JWK 出站拦截器为全部交付方自动签发机器 JWT；否则沿用进程级 DialOAuth。
func NewEmbeddedCommerceWithFulfillment(
	t testing.TB,
	db *gorm.DB,
	operating string,
	system sv1.SystemServiceClient,
	key, hash string,
	registrations map[string]FulfillmentProvider,
	issuer *rpctest.TestMachineIssuer,
	rules []rpctest.TestMachineRule,
	readers ...FulfillmentSettingsReader,
) (cv1.CommerceServiceServer, grpc.UnaryServerInterceptor, func(context.Context) (bool, error), error) {
	t.Helper()
	keys, err := inventory.NewKeyring("test", map[string]string{"test": key}, hash)
	if err != nil {
		return nil, nil, nil, err
	}
	var providers servicefulfillment.Providers
	var connections []*grpc.ClientConn
	if issuer != nil {
		providers = make(servicefulfillment.Providers, len(registrations))
		connections = make([]*grpc.ClientConn, 0, len(registrations))
		for code, reg := range registrations {
			targetSvc := code
			if len(rules) > 0 {
				matched := false
				for _, r := range rules {
					if r.Target == code {
						matched = true
						break
					}
				}
				if !matched {
					targetSvc = rules[0].Target
				}
			}
			conn, dialErr := rpc.DialWithConfig(
				reg.RPC,
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithChainUnaryInterceptor(issuer.ClientInterceptor(t, "commerce", targetSvc, rules)),
			)
			if dialErr != nil {
				for _, opened := range connections {
					_ = opened.Close()
				}
				return nil, nil, nil, dialErr
			}
			connections = append(connections, conn)
			providers[code] = servicefulfillment.Provider{
				Config: reg,
				Client: fulfillment.NewClient(fv1.NewFulfillmentServiceClient(conn), reg.TenantIDs),
			}
		}
	} else {
		providers, connections, err = servicefulfillment.DialProviders(registrations)
	}
	t.Cleanup(func() {
		for _, conn := range connections {
			_ = conn.Close()
		}
	})
	if err != nil {
		return nil, nil, nil, err
	}
	if provider, ok := providers[config.VPNProviderCode]; ok && len(readers) != 0 {
		provider.Settings = readers[0]
		providers[config.VPNProviderCode] = provider
	}
	commerce := server.NewWithProviders(db, operating, keys, nil, access.BusinessPolicy{System: system}, providers).
		WithBuyerDirectory(order.BuyerDirectory{Client: system})
	auth, err := embeddedContractAuth(operating, system)
	if err != nil {
		return nil, nil, nil, err
	}
	worker := servicefulfillment.Worker{DB: db, Tenant: operating, Providers: providers}
	return commerce, auth, worker.DispatchOne, nil
}

// CreateSQLiteSchema 仅在临时SQLite测试库建立模型等价表；不替代真实 PostgreSQL 迁移验收。
func CreateSQLiteSchema(ctx context.Context, db *gorm.DB) error {
	for _, entity := range []any{&model.Category{}, &model.Product{}, &model.ShopPolicy{}, &model.SKU{}, &model.ProductAsset{}, &model.CardBatch{}, &model.AssetAccount{}, &model.Order{}, &model.OrderItem{}, &model.Card{}, &model.AssetEntry{}, &model.Settlement{}, &model.Entitlement{}, &model.Delivery{}, &model.Request{}, &model.ServiceBinding{}, &model.FulfillmentTask{}} {
		stmt := &gorm.Statement{DB: db}
		if err := stmt.Parse(entity); err != nil {
			return err
		}
		columns := []string{}
		for _, f := range stmt.Schema.Fields {
			decl := f.DBName + " " + strings.ReplaceAll(db.Dialector.DataTypeOf(f), "datetime(3)", "datetime")
			if f.PrimaryKey {
				decl += " PRIMARY KEY"
			}
			if f.NotNull {
				decl += " NOT NULL"
			}
			columns = append(columns, decl)
		}
		if err := db.WithContext(ctx).Exec("CREATE TABLE " + stmt.Schema.Table + " (" + strings.Join(columns, ",") + ")").Error; err != nil {
			return err
		}
	}
	for _, index := range []struct{ table, cols string }{{"request", "tenant_id,actor_id,operation,request_id"}, {"product", "tenant_id,code"}, {"sku", "tenant_id,code"}, {"asset_account", "tenant_id,owner_id,asset_type"}, {"asset_entry", "tenant_id,reversal_of_id"}, {"card", "tenant_id,sku_id,content_hash"}} {
		if err := db.WithContext(ctx).Exec("CREATE UNIQUE INDEX test_" + index.table + " ON blade_commerce_" + index.table + " (" + index.cols + ")").Error; err != nil {
			return err
		}
	}
	return db.WithContext(ctx).Exec("CREATE UNIQUE INDEX test_shop_policy ON blade_commerce_shop_policy (tenant_id) WHERE is_deleted = 0").Error
}
