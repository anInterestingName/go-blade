//go:build integration

// Package recharge 用独立 PostgreSQL 和模拟渠道验证充值成交事务。
package recharge

import (
	"context"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/asset"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/go-blade/services/commerce/internal/payment/configuration"
	"github.com/go-blade/services/commerce/internal/schema"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// TestPostgreSQLRechargeCheckout 验证持久快照、重复提交、历史支付指引和访问边界。
func TestPostgreSQLRechargeCheckout(t *testing.T) {
	first, second, opts := rechargeFixture(t)
	ctx := userContext(t.Context(), "shop", 701, 8)
	pkg := &v1.SaveRechargePackageRequest{Name: "原档位", AmountFen: "1234", Points: "9900", Enabled: true, Revision: "0"}
	offer, err := first.Configuration.SaveRechargePackage(ctx, pkg)
	require.NoError(t, err)
	oldMerchant := enableMerchant(t, ctx, first, "original")
	bind := &v1.SavePaymentBindingRequest{MerchantId: oldMerchant.Id, Method: channel.WeChat, Enabled: true, Revision: "0"}
	binding, err := first.Configuration.SavePaymentBinding(ctx, bind)
	require.NoError(t, err)

	var calls atomic.Int32
	var checkoutCall channel.CheckoutRequest
	factory := func(m channel.Merchant) (channel.Adapter, error) {
		require.Equal(t, "original", m.MerchantRef)
		return checkoutFixture{call: func(_ context.Context, in channel.CheckoutRequest) (channel.Checkout, error) {
			calls.Add(1)
			checkoutCall = in
			return channel.Checkout{State: channel.PaymentPending, Kind: "QR", Value: "weixin://wxpay/bizpayurl?pr=fixture"}, nil
		}}, nil
	}
	first.NewAdapter, second.NewAdapter = factory, factory
	req := &v1.CheckoutRechargeRequest{PackageId: offer.Id, PackageRevision: offer.Revision, Method: channel.WeChat, Terminal: channel.Desktop, RequestId: "checkout-fixture-0001"}
	var outputs [12]*v1.RechargeCheckout
	var results [12]error
	var wg sync.WaitGroup
	for i := range outputs {
		wg.Go(func() {
			svc := first
			if i%2 != 0 {
				svc = second
			}
			outputs[i], results[i] = svc.Checkout(ctx, req)
		})
	}
	wg.Wait()
	require.EqualValues(t, 1, calls.Load())
	for i := range outputs {
		require.NoError(t, results[i])
		require.Equal(t, outputs[0].Order.Id, outputs[i].Order.Id)
	}
	id := outputs[0].Order.Id
	require.EqualValues(t, 1234, checkoutCall.AmountFen)
	require.Equal(t, "https://gateway.example.test/blade-commerce/payment/notify/WECHAT/"+oldMerchant.Id, checkoutCall.NotifyURL)
	require.Contains(t, checkoutCall.ReturnURL, "recharge_id="+id)

	req2 := &v1.CheckoutRechargeRequest{PackageId: offer.Id, PackageRevision: offer.Revision, Method: channel.WeChat, Terminal: channel.Mobile, RequestId: req.RequestId}
	_, err = first.Checkout(ctx, req2)
	assertCode(t, err, xerr.CommerceRequestConflict)

	pkg.Id, pkg.Revision, pkg.AmountFen, pkg.Points, pkg.Enabled = offer.Id, offer.Revision, "9900", "9900", false
	changed, err := first.Configuration.SaveRechargePackage(ctx, pkg)
	require.NoError(t, err)
	_, err = first.Checkout(ctx, &v1.CheckoutRechargeRequest{PackageId: offer.Id, PackageRevision: offer.Revision, Method: channel.WeChat, Terminal: channel.Desktop, RequestId: "checkout-fixture-stale"})
	assertCode(t, err, xerr.CommerceSaleChanged)
	newMerchant := enableMerchant(t, ctx, first, "replacement")
	bind.MerchantId, bind.Revision = newMerchant.Id, binding.Revision
	_, err = first.Configuration.SavePaymentBinding(ctx, bind)
	require.NoError(t, err)
	opts.enabled.Store(false)
	again, err := second.Checkout(ctx, req)
	require.NoError(t, err)
	require.Equal(t, id, again.Order.Id)
	require.Equal(t, "1234", again.Order.AmountFen)
	require.Equal(t, "9900", again.Order.Points)
	require.Equal(t, "PENDING", again.Order.PaymentState)
	require.Equal(t, "UNPAID", again.Order.CreditState)
	require.NotNil(t, again.Instruction)
	mine, err := second.ListMine(ctx, &v1.RechargeListRequest{})
	require.NoError(t, err)
	require.Equal(t, "1", mine.Total)
	require.Len(t, mine.Records, 1)

	anotherBuyer := userContext(t.Context(), "shop", 702, 9)
	_, err = first.GetMine(anotherBuyer, id)
	require.ErrorIs(t, err, gorm.ErrRecordNotFound)
	_, err = first.GetMine(userContext(t.Context(), "other", 701, 8), id)
	assertCode(t, err, xerr.Unauthorized)
	ops := database.WithDataScope(anotherBuyer, database.DataScope{Type: database.DataScopeAll})
	admin, err := first.GetAdmin(ops, id)
	require.NoError(t, err)
	require.Equal(t, oldMerchant.Id, admin.MerchantId)
	require.Equal(t, checkoutCall.OrderNo, admin.MerchantOrderNo)
	limited := database.WithDataScope(anotherBuyer, database.DataScope{Type: database.DataScopeDept, DeptID: 9})
	_, err = first.GetAdmin(limited, id)
	require.ErrorIs(t, err, gorm.ErrRecordNotFound)
	list, err := first.ListAdmin(ops, &v1.AdminRechargeListRequest{MerchantOrderNo: checkoutCall.OrderNo, BuyerId: "701", PaymentState: "PENDING"})
	require.NoError(t, err)
	require.Equal(t, "1", list.Total)

	opts.enabled.Store(true)
	pkg.Enabled, pkg.Revision = true, changed.Revision
	changed, err = first.Configuration.SaveRechargePackage(ctx, pkg)
	require.NoError(t, err)
	require.NoError(t, first.Configuration.DB.Exec("UPDATE blade_commerce_asset_account SET status = 2 WHERE tenant_id = 'shop' AND owner_id = 701").Error)
	first.NewAdapter = func(m channel.Merchant) (channel.Adapter, error) {
		require.Equal(t, "replacement", m.MerchantRef)
		return checkoutFixture{call: func(_ context.Context, in channel.CheckoutRequest) (channel.Checkout, error) {
			calls.Add(1)
			require.NotEqual(t, checkoutCall.OrderNo, in.OrderNo)
			return channel.Checkout{}, channel.ErrUnknown
		}}, nil
	}
	failed := &v1.CheckoutRechargeRequest{PackageId: changed.Id, PackageRevision: changed.Revision, Method: channel.WeChat, Terminal: channel.Desktop, RequestId: "checkout-fixture-timeout"}
	_, err = first.Checkout(ctx, failed)
	assertCode(t, err, xerr.CommerceAccountFrozen)

	unknown, err := first.Checkout(anotherBuyer, failed)
	require.NoError(t, err)
	require.Equal(t, "UNKNOWN", unknown.Order.PaymentState)
	require.Nil(t, unknown.Instruction)
	recovered, err := second.Checkout(anotherBuyer, failed)
	require.NoError(t, err)
	require.Equal(t, unknown.Order.Id, recovered.Order.Id)
	require.EqualValues(t, 2, calls.Load())

	require.NoError(t, first.Configuration.DB.Exec("UPDATE blade_commerce_payment_order SET expires_at = ? WHERE tenant_id = 'shop' AND recharge_id = ?", time.Now().UTC().Add(-time.Minute), id).Error)
	expired, err := first.GetMine(ctx, id)
	require.NoError(t, err)
	require.Nil(t, expired.Instruction)
	require.Equal(t, "PENDING", expired.Order.PaymentState)
}

// TestPostgreSQLCustomRechargeEndToEnd 验证自定义金额下单、幂等重放、改参冲突、并发改规则/改档位 48206、回调入账与整笔原路退款全闭环。
func TestPostgreSQLCustomRechargeEndToEnd(t *testing.T) {
	first, second, _ := rechargeFixture(t)
	buyer := userContext(t.Context(), "shop", 721, 8)
	ops := database.WithDataScope(userContext(t.Context(), "shop", 722, 9), database.DataScope{Type: database.DataScopeAll})
	m := enableMerchantWithPolicy(t, ops, first, "custom-merchant", true, false)
	_, err := first.Configuration.SavePaymentBinding(ops, &v1.SavePaymentBindingRequest{
		MerchantId: m.Id, Method: channel.WeChat, Enabled: true, Revision: "0", Sort: 1,
	})
	require.NoError(t, err)
	// 配置 2 个推荐档位用于阶梯加赠：¥50 (+10%) 与 ¥100 (+20%)。
	_, err = first.Configuration.SaveRechargePackage(ops, &v1.SaveRechargePackageRequest{
		Name: "标准档", AmountFen: "5000", Points: "5500", Enabled: true, Revision: "0", Badge: "热门",
	})
	require.NoError(t, err)
	tier100, err := first.Configuration.SaveRechargePackage(ops, &v1.SaveRechargePackageRequest{
		Name: "进阶档", AmountFen: "10000", Points: "12000", Enabled: true, Revision: "0", Badge: "最划算",
	})
	require.NoError(t, err)
	policy, err := first.Configuration.SaveCustomRechargePolicy(ops, &v1.SaveCustomRechargePolicyRequest{
		Enabled: true, PointsPerYuan: "100", MinAmountFen: "500", MaxAmountFen: "500000",
		IntegerYuanOnly: true, ApplyTierBonus: true, QuickAmountsFen: []string{"2000", "5000", "20000"}, Revision: "0",
	})
	require.NoError(t, err)

	var checkoutCalls atomic.Int32
	paymentFact := channel.Payment{
		State: channel.PaymentPaid, TradeNo: "custom-trade-001", MerchantRef: "custom-merchant",
		AppRef: "fixture", AmountFen: 15000, Currency: channel.CNY, PaidAt: domain.Now(),
	}
	adapter := &refundFixture{
		confirmationFixture: confirmationFixture{fact: &paymentFact, allowOldSignature: true},
		outcome:             channel.RefundSucceeded,
	}
	factory := func(channel.Merchant) (channel.Adapter, error) {
		return &customEndToEndAdapter{
			refundFixture: adapter,
			onCheckout: func() {
				checkoutCalls.Add(1)
			},
		}, nil
	}
	first.NewAdapter, second.NewAdapter = factory, factory

	// 1. 参数混用拦截。
	_, err = first.Checkout(buyer, &v1.CheckoutRechargeRequest{
		PricingMode: PricingModeCustom, PackageId: tier100.Id, AmountFen: "15000", PolicyRevision: policy.Revision, ExpectedPoints: "18000",
		Method: channel.WeChat, Terminal: channel.Desktop, RequestId: "custom-invalid-mix01",
	})
	assertCode(t, err, xerr.RequestParamError)
	_, err = first.Checkout(buyer, &v1.CheckoutRechargeRequest{
		PricingMode: PricingModePackage, PackageId: tier100.Id, PackageRevision: tier100.Revision, AmountFen: "15000",
		Method: channel.WeChat, Terminal: channel.Desktop, RequestId: "custom-invalid-mix02",
	})
	assertCode(t, err, xerr.RequestParamError)

	// 2. 并发幂等下单（¥150 = 15000 分 -> 基础 15000 + 加赠 3000 = 18000 积分）。
	req := &v1.CheckoutRechargeRequest{
		PricingMode: PricingModeCustom, AmountFen: "15000", PolicyRevision: policy.Revision, ExpectedPoints: "18000",
		Method: channel.WeChat, Terminal: channel.Desktop, RequestId: "custom-checkout-0001",
	}
	var outs [8]*v1.RechargeCheckout
	var errs [8]error
	var wg sync.WaitGroup
	for i := range outs {
		wg.Go(func() {
			svc := first
			if i%2 == 1 {
				svc = second
			}
			outs[i], errs[i] = svc.Checkout(buyer, req)
		})
	}
	wg.Wait()
	require.EqualValues(t, 1, checkoutCalls.Load())
	for i := range outs {
		require.NoError(t, errs[i])
		require.Equal(t, outs[0].Order.Id, outs[i].Order.Id)
	}
	order := outs[0].Order
	require.Equal(t, PricingModeCustom, order.PricingMode)
	require.Equal(t, "自定义金额充值", order.PackageName)
	require.Equal(t, "15000", order.AmountFen)
	require.Equal(t, "18000", order.Points)
	require.Equal(t, "3000", order.BonusPoints)

	// 3. 改参冲突 48214。
	_, err = first.Checkout(buyer, &v1.CheckoutRechargeRequest{
		PricingMode: PricingModeCustom, AmountFen: "16000", PolicyRevision: policy.Revision, ExpectedPoints: "19200",
		Method: channel.WeChat, Terminal: channel.Desktop, RequestId: req.RequestId,
	})
	assertCode(t, err, xerr.CommerceRequestConflict)

	// 4. 报价漂移 48206：推荐档位加赠率变更导致同策略版本下权威积分变化。
	_, err = first.Configuration.SaveRechargePackage(ops, &v1.SaveRechargePackageRequest{
		Id: tier100.Id, Name: tier100.Name, AmountFen: "10000", Points: "12500", Enabled: true, Revision: tier100.Revision, Badge: "加赠25%",
	})
	require.NoError(t, err)
	_, err = first.Checkout(buyer, &v1.CheckoutRechargeRequest{
		PricingMode: PricingModeCustom, AmountFen: "15000", PolicyRevision: policy.Revision, ExpectedPoints: "18000",
		Method: channel.WeChat, Terminal: channel.Desktop, RequestId: "custom-drift-tier001",
	})
	assertCode(t, err, xerr.CommerceSaleChanged)

	// 策略版本变更也返回 48206（固定 100 分比例，调整上限使策略版本递增）。
	_, err = first.Configuration.SaveCustomRechargePolicy(ops, &v1.SaveCustomRechargePolicyRequest{
		Enabled: true, PointsPerYuan: "100", MinAmountFen: "500", MaxAmountFen: "600000",
		IntegerYuanOnly: true, ApplyTierBonus: true, QuickAmountsFen: []string{"5000"}, Revision: policy.Revision,
	})
	require.NoError(t, err)
	_, err = first.Checkout(buyer, &v1.CheckoutRechargeRequest{
		PricingMode: PricingModeCustom, AmountFen: "15000", PolicyRevision: policy.Revision, ExpectedPoints: "18750",
		Method: channel.WeChat, Terminal: channel.Desktop, RequestId: "custom-drift-pol0001",
	})
	assertCode(t, err, xerr.CommerceSaleChanged)

	// 5. 模拟回调确认收款 + 积分账本入账 18000 + 买家/运营查询视图核对。
	sysCtx, sysSession := first.systemSession(t.Context())
	var row orderRow
	require.NoError(t, orderQuery(sysSession).Where("r.id = ?", order.Id).Take(&row).Error)
	paymentFact.OrderNo = row.MerchantOrderNo
	reply, err := first.Notify(sysCtx, &v1.PaymentNotificationRequest{
		Channel: channel.WeChat, MerchantId: m.Id, Body: []byte("old-valid"),
	})
	require.NoError(t, err)
	require.EqualValues(t, 204, reply.Status)
	require.NoError(t, postCredit(sysCtx, sysSession, row.ID))

	assets := asset.Service{DB: first.Configuration.DB, Tenant: "shop"}
	bal, err := assets.MyAsset(buyer)
	require.NoError(t, err)
	require.Equal(t, "18000", bal.Available)

	mine, err := second.ListMine(buyer, &v1.RechargeListRequest{})
	require.NoError(t, err)
	require.Len(t, mine.Records, 1)
	require.Equal(t, PricingModeCustom, mine.Records[0].PricingMode)
	require.Equal(t, "3000", mine.Records[0].BonusPoints)
	require.Equal(t, "CREDITED", mine.Records[0].CreditState)

	adminOrder, err := first.GetAdmin(ops, order.Id)
	require.NoError(t, err)
	require.Equal(t, PricingModeCustom, adminOrder.Order.PricingMode)
	require.Equal(t, "3000", adminOrder.Order.BonusPoints)

	// 6. 运营整笔原路退款：占用全部 18000 积分并退款结案。
	refundView, err := first.Refund(ops, &v1.RefundRechargeRequest{
		RechargeId: order.Id, RequestId: "custom-refund-req001", Reason: "自定义订单整笔退款",
	})
	require.NoError(t, err)
	require.Equal(t, "18000", refundView.HeldPoints)
	require.Equal(t, "15000", refundView.AmountFen)
	refundID, err := domain.ID(refundView.Id)
	require.NoError(t, err)
	require.NoError(t, first.processRefund(sysCtx, sysSession, refundID))

	bal, err = assets.MyAsset(buyer)
	require.NoError(t, err)
	require.Equal(t, "0", bal.Available)
	finalAdmin, err := first.GetAdmin(ops, order.Id)
	require.NoError(t, err)
	require.Equal(t, "SUCCEEDED", finalAdmin.Order.RefundState)
}

type customEndToEndAdapter struct {
	*refundFixture
	onCheckout func()
}

func (a *customEndToEndAdapter) Checkout(ctx context.Context, req channel.CheckoutRequest) (channel.Checkout, error) {
	if a.onCheckout != nil {
		a.onCheckout()
	}
	return a.refundFixture.Checkout(ctx, req)
}

type checkoutFixture struct {
	channel.Adapter
	call func(context.Context, channel.CheckoutRequest) (channel.Checkout, error)
}

// Checkout 委托给各测试提供的模拟渠道。
func (f checkoutFixture) Checkout(ctx context.Context, req channel.CheckoutRequest) (channel.Checkout, error) {
	return f.call(ctx, req)
}

type paymentSettingsFixture struct {
	configuration.SettingsClient
	enabled atomic.Bool
}

// GetBool 模拟权威总开关。
func (f *paymentSettingsFixture) GetBool(context.Context, settings.Definition, settings.ReadMode) (settings.BoolResult, error) {
	return settings.BoolResult{Value: f.enabled.Load()}, nil
}

func rechargeFixture(t *testing.T) (Service, Service, *paymentSettingsFixture) {
	t.Helper()
	raw := os.Getenv("BLADE_TEST_POSTGRES_DSN")
	if raw == "" {
		t.Skip("需要可创建隔离数据库的 BLADE_TEST_POSTGRES_DSN")
	}
	dsn, err := url.Parse(raw)
	require.NoError(t, err)
	openDB := func() *gorm.DB {
		db, err := database.InitGorm(database.Config{Driver: database.DriverPostgres, DSN: dsn.String(), LogLevel: "silent"})
		require.NoError(t, err)
		pool, err := db.DB()
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, pool.Close()) })
		return db
	}
	root := openDB()
	name := "blade_recharge_" + strconv.FormatInt(time.Now().UnixNano(), 10)
	require.NoError(t, root.Exec("CREATE DATABASE "+name+" TEMPLATE template0 ENCODING 'UTF8' LOCALE_PROVIDER builtin BUILTIN_LOCALE 'C.UTF-8'").Error)
	t.Cleanup(func() { require.NoError(t, root.Exec("DROP DATABASE "+name).Error) })
	dsn.Path, dsn.RawPath = "/"+name, ""
	db := openDB()
	require.NoError(t, schema.ApplyPostgreSQL(t.Context(), db, filepath.Join("..", "..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")))
	file := filepath.Join(t.TempDir(), "keys.yaml")
	require.NoError(t, os.WriteFile(file, []byte("Active: fixture\nKeys:\n  fixture: AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=\n"), 0600))
	keys, err := configuration.LoadKeyring(file)
	require.NoError(t, err)
	opts := &paymentSettingsFixture{}
	opts.enabled.Store(true)
	c := configuration.Service{DB: db, Tenant: "shop", Keys: keys, Settings: opts, Supports: channel.Supports,
		DefaultNotifyOrigin: "https://gateway.example.test", DefaultReturnURL: "https://saber.example.test/commerce/my-points",
		ValidateCredentials: func(string, string, string, map[string]string) error { return nil }}
	first := Service{Configuration: c}
	second := first
	second.Configuration.DB = openDB()
	return first, second, opts
}

func enableMerchant(t *testing.T, ctx context.Context, s Service, ref string) *v1.PaymentMerchant {
	return enableMerchantWithPolicy(t, ctx, s, ref, false, false)
}

func enableMerchantWithPolicy(t *testing.T, ctx context.Context, s Service, ref string, allowRefund, allowUserRefund bool) *v1.PaymentMerchant {
	t.Helper()
	req := &v1.SavePaymentMerchantRequest{
		Channel: channel.WeChat, Name: ref, MerchantRef: ref, AppRef: "fixture", Revision: "0",
		AllowRefund: allowRefund, AllowUserRefund: allowUserRefund,
	}
	m, err := s.Configuration.SavePaymentMerchant(ctx, req)
	require.NoError(t, err)
	m, err = s.Configuration.ReplacePaymentCredential(ctx, &v1.ReplacePaymentCredentialRequest{
		Id: m.Id, Revision: m.Revision, CredentialFields: map[string]string{"private_key": "simulated"},
	})
	require.NoError(t, err)
	req.Id, req.Revision, req.Enabled = m.Id, m.Revision, true
	m, err = s.Configuration.SavePaymentMerchant(ctx, req)
	require.NoError(t, err)
	return m
}

func userContext(ctx context.Context, tid string, user, dept int64) context.Context {
	return jwt.WithClaims(tenant.WithTenant(ctx, tid), &jwt.BladeClaims{TenantID: tid, UserID: user, DeptID: dept})
}

func assertCode(t *testing.T, err error, code int) {
	t.Helper()
	var ce *xerr.CodeError
	require.ErrorAs(t, err, &ce)
	require.Equal(t, code, ce.Code)
}
