//go:build integration

// Package testkit 装配使用隔离数据库和模拟支付渠道的跨服务验收环境。
package testkit

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	sv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/commerce/internal/access"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/go-blade/services/commerce/internal/payment/configuration"
	"github.com/go-blade/services/commerce/internal/payment/promo"
	"github.com/go-blade/services/commerce/internal/payment/recharge"
	"github.com/go-blade/services/commerce/internal/server"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

// RegisterRechargeFixture 在指定 gRPC 服务注册真实商城，使用模拟上游并返回档位。
func RegisterRechargeFixture(t *testing.T, db *gorm.DB, grpcServer *grpc.Server, system sv1.SystemServiceClient) *v1.RechargePackage {
	t.Helper()
	key := filepath.Join(t.TempDir(), "payment.yaml")
	require.NoError(t, os.WriteFile(key, []byte("Active: fixture\nKeys:\n  fixture: AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=\n"), 0600))
	keys, err := configuration.LoadKeyring(key)
	require.NoError(t, err)
	config := configuration.Service{DB: db, Tenant: "shop", Keys: keys, Settings: enabledFixture{}, Supports: channel.Supports,
		DefaultNotifyOrigin: "https://gateway.example.test",
		ValidateCredentials: func(string, string, string, map[string]string) error { return nil }}
	setup := jwt.WithClaims(tenant.WithTenant(t.Context(), "shop"), &jwt.BladeClaims{UserID: 7, DeptID: 8, TenantID: "shop"})
	merchant := &v1.SavePaymentMerchantRequest{Channel: channel.WeChat, MerchantRef: "fixture-merchant", AppRef: "fixture-app", Name: "原商户", Revision: "0"}
	saved, err := config.SavePaymentMerchant(setup, merchant)
	require.NoError(t, err)
	saved, err = config.ReplacePaymentCredential(setup, &v1.ReplacePaymentCredentialRequest{Id: saved.Id, Revision: saved.Revision,
		CredentialFields: map[string]string{"private_key": "isolated-test-only"}})
	require.NoError(t, err)
	merchant.Id, merchant.Revision, merchant.Enabled = saved.Id, saved.Revision, true
	saved, err = config.SavePaymentMerchant(setup, merchant)
	require.NoError(t, err)
	_, err = config.SavePaymentBinding(setup, &v1.SavePaymentBindingRequest{MerchantId: saved.Id, Method: channel.WeChat, Revision: "0", Enabled: true})
	require.NoError(t, err)
	pkg, err := config.SaveRechargePackage(setup, &v1.SaveRechargePackageRequest{Name: "隔离测试档位", AmountFen: "500", Points: "800", Revision: "0", Enabled: true})
	require.NoError(t, err)
	service := recharge.Service{Configuration: config,
		NewAdapter: func(channel.Merchant) (channel.Adapter, error) { return gatewayFixtureChannel{}, nil }}
	app := server.New(db, "shop", nil, nil, access.BusinessPolicy{System: system})
	v1.RegisterCommerceServiceServer(grpcServer, app)
	v1.RegisterCommercePaymentServiceServer(grpcServer, server.NewPaymentServer(app, service))
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		service.Run(ctx)
	}()
	t.Cleanup(func() { cancel(); <-done })
	return pkg
}

// RechargeFixtureIdentity 为测试夹具验证并提取网关转发的用户与固定经营租户身份。
func RechargeFixtureIdentity() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		md, _ := metadata.FromIncomingContext(ctx)
		tids := md.Get(rpc.MetadataTenantID)
		uids := md.Get(rpc.MetadataUserID)
		if len(tids) != 1 || tids[0] == "" {
			return nil, status.Error(codes.Unauthenticated, "缺少明确租户身份")
		}
		if tids[0] != "shop" {
			return nil, status.Error(codes.PermissionDenied, "经营租户不匹配")
		}
		if len(uids) != 1 {
			return nil, status.Error(codes.Unauthenticated, "缺少明确用户身份")
		}
		uid, err := strconv.ParseInt(uids[0], 10, 64)
		if err != nil || uid <= 0 || strconv.FormatInt(uid, 10) != uids[0] {
			return nil, status.Error(codes.Unauthenticated, "用户身份无效")
		}
		next := tenant.WithTenant(ctx, "shop")
		next = jwt.WithClaims(next, &jwt.BladeClaims{
			TenantID: "shop",
			UserID:   uid,
			Account:  firstFixtureMeta(md, rpc.MetadataAccount),
			UserName: firstFixtureMeta(md, rpc.MetadataUserName),
			NickName: firstFixtureMeta(md, rpc.MetadataNickName),
		})
		return handler(next, req)
	}
}

func firstFixtureMeta(md metadata.MD, key string) string {
	vals := md.Get(key)
	if len(vals) == 0 {
		return ""
	}
	return vals[0]
}

type enabledFixture struct{ configuration.SettingsClient }

// GetBool 在隔离库开启买家充值。
func (enabledFixture) GetBool(context.Context, settings.Definition, settings.ReadMode) (settings.BoolResult, error) {
	return settings.BoolResult{Value: true}, nil
}

type gatewayFixtureChannel struct{ channel.Adapter }

// Checkout 返回模拟微信指引。
func (gatewayFixtureChannel) Checkout(context.Context, channel.CheckoutRequest) (channel.Checkout, error) {
	return channel.Checkout{State: channel.PaymentPending, Kind: "QR", Value: "weixin://wxpay/bizpayurl?pr=gateway-fixture"}, nil
}

// QueryPayment 确认原单已收取模拟款项。
func (gatewayFixtureChannel) QueryPayment(_ context.Context, orderNo string) (channel.Payment, error) {
	return channel.Payment{State: channel.PaymentPaid, OrderNo: orderNo, TradeNo: "fixture-" + orderNo,
		MerchantRef: "fixture-merchant", AppRef: "fixture-app", AmountFen: 500, Currency: channel.CNY, PaidAt: time.Now().UTC()}, nil
}

// QueryRefund 从稳定模拟退款单号返回已核对的原路退款结果。
func (gatewayFixtureChannel) QueryRefund(_ context.Context, req channel.RefundRequest) (channel.Refund, error) {
	return channel.Refund{State: channel.RefundSucceeded, OrderNo: req.OrderNo, TradeNo: req.TradeNo,
		RefundNo: req.RefundNo, ChannelNumber: "fixture-" + req.RefundNo, AmountFen: req.AmountFen,
		Currency: channel.CNY, RefundedAt: time.Now().UTC()}, nil
}

// PromoGatewayFixtureHandle 为跨网关优惠码集成测试提供模拟渠道状态与总开关控制。
type PromoGatewayFixtureHandle struct {
	Package *v1.RechargePackage
	enabled *atomic.Bool
}

// SetPromoEnabled 切换当前隔离环境中的 commerce.promo.recharge_enabled 开关状态。
func (h *PromoGatewayFixtureHandle) SetPromoEnabled(v bool) {
	h.enabled.Store(v)
}

type promoToggleFixture struct {
	configuration.SettingsClient
	promoEnabled *atomic.Bool
}

func (f promoToggleFixture) GetBool(_ context.Context, def settings.Definition, _ settings.ReadMode) (settings.BoolResult, error) {
	if def.Key == v1.PromoRechargeEnabled.Key {
		return settings.BoolResult{Value: f.promoEnabled.Load()}, nil
	}
	return settings.BoolResult{Value: true}, nil
}

type pendingCancelableChannel struct{ channel.Adapter }

func (pendingCancelableChannel) Checkout(context.Context, channel.CheckoutRequest) (channel.Checkout, error) {
	return channel.Checkout{State: channel.PaymentPending, Kind: "QR", Value: "weixin://wxpay/bizpayurl?pr=promo-gateway-fixture"}, nil
}

func (pendingCancelableChannel) QueryPayment(_ context.Context, orderNo string) (channel.Payment, error) {
	return channel.Payment{State: channel.PaymentPending, OrderNo: orderNo}, nil
}

func (pendingCancelableChannel) ClosePayment(context.Context, string) (channel.PaymentState, error) {
	return channel.PaymentClosed, nil
}

// RegisterPromoGatewayFixture 在指定 gRPC 服务同时注册真实 CommerceService、CommercePaymentService 与 CommercePromoService。
func RegisterPromoGatewayFixture(t *testing.T, db *gorm.DB, grpcServer *grpc.Server, system sv1.SystemServiceClient) *PromoGatewayFixtureHandle {
	t.Helper()
	key := filepath.Join(t.TempDir(), "payment.yaml")
	require.NoError(t, os.WriteFile(key, []byte("Active: fixture\nKeys:\n  fixture: AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=\n"), 0600))
	keys, err := configuration.LoadKeyring(key)
	require.NoError(t, err)
	promoEnabled := &atomic.Bool{}
	promoEnabled.Store(true)
	toggle := promoToggleFixture{promoEnabled: promoEnabled}
	cfg := configuration.Service{
		DB: db, Tenant: "shop", Keys: keys, Settings: toggle, Supports: channel.Supports,
		DefaultNotifyOrigin: "https://gateway.example.test",
		ValidateCredentials: func(string, string, string, map[string]string) error { return nil },
	}
	setup := jwt.WithClaims(tenant.WithTenant(t.Context(), "shop"), &jwt.BladeClaims{UserID: 7, DeptID: 8, TenantID: "shop"})
	merchant := &v1.SavePaymentMerchantRequest{Channel: channel.WeChat, MerchantRef: "promo-gw-merchant", AppRef: "fixture-app", Name: "优惠码测试商户", Revision: "0"}
	saved, err := cfg.SavePaymentMerchant(setup, merchant)
	require.NoError(t, err)
	saved, err = cfg.ReplacePaymentCredential(setup, &v1.ReplacePaymentCredentialRequest{
		Id: saved.Id, Revision: saved.Revision,
		CredentialFields: map[string]string{"private_key": "isolated-test-only"},
	})
	require.NoError(t, err)
	merchant.Id, merchant.Revision, merchant.Enabled = saved.Id, saved.Revision, true
	saved, err = cfg.SavePaymentMerchant(setup, merchant)
	require.NoError(t, err)
	_, err = cfg.SavePaymentBinding(setup, &v1.SavePaymentBindingRequest{MerchantId: saved.Id, Method: channel.WeChat, Revision: "0", Enabled: true})
	require.NoError(t, err)
	pkg, err := cfg.SaveRechargePackage(setup, &v1.SaveRechargePackageRequest{
		Name: "100元档", AmountFen: "10000", Points: "10000", Revision: "0", Enabled: true,
	})
	require.NoError(t, err)

	rechargeSvc := recharge.Service{
		Configuration: cfg,
		NewAdapter:    func(channel.Merchant) (channel.Adapter, error) { return pendingCancelableChannel{}, nil },
	}
	promoSvc := promo.Service{
		DB: db, Tenant: "shop", Settings: toggle, Config: cfg,
	}
	app := server.New(db, "shop", nil, nil, access.BusinessPolicy{System: system})
	v1.RegisterCommerceServiceServer(grpcServer, app)
	v1.RegisterCommercePaymentServiceServer(grpcServer, server.NewPaymentServer(app, rechargeSvc))
	v1.RegisterCommercePromoServiceServer(grpcServer, server.NewPromoServer(app, promoSvc))
	return &PromoGatewayFixtureHandle{Package: pkg, enabled: promoEnabled}
}
