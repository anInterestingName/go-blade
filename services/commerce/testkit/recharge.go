//go:build integration

// Package testkit 装配使用隔离数据库和模拟支付渠道的跨服务验收环境。
package testkit

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	sv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/commerce/internal/access"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/go-blade/services/commerce/internal/payment/configuration"
	"github.com/go-blade/services/commerce/internal/payment/recharge"
	"github.com/go-blade/services/commerce/internal/server"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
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

// RechargeFixtureIdentity 复用生产转发身份拦截器限制网关测试经营租户。
func RechargeFixtureIdentity() grpc.UnaryServerInterceptor {
	return (access.ForwardedIdentity{Tenant: "shop"}).Unary()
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
