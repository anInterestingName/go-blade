//go:build integration

// Package server 在隔离 PostgreSQL 18 上验证 VPN 生命周期、直付升档兜底及对账一致性。
package server

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cv1 "github.com/go-blade/api/proto/commerce/v1"
	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/migration/testkit"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/config"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/go-blade/services/commerce/internal/payment/configuration"
	"github.com/go-blade/services/commerce/internal/payment/recharge"
	"github.com/go-blade/services/commerce/internal/schema"
	"github.com/go-blade/services/commerce/internal/servicefulfillment"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

type pgVPNDirectFulfiller struct {
	server *Server
}

func (f pgVPNDirectFulfiller) FulfillDirectPurchase(ctx context.Context, session *domain.Session, rechargeID snowflake.ID) (recharge.DirectFulfillOutcome, error) {
	res, err := f.server.order.FulfillDirectPurchase(ctx, session, rechargeID)
	if err != nil {
		return recharge.DirectFulfillOutcome{}, err
	}
	return recharge.DirectFulfillOutcome{
		Handled:        res.Handled,
		Transitioned:   res.Transitioned,
		Completed:      res.Completed,
		Fallback:       res.Fallback,
		DirectID:       res.DirectID,
		BuyerID:        res.BuyerID,
		OrderID:        res.OrderID,
		ProductName:    res.ProductName,
		SKUName:        res.SKUName,
		CashAmountFen:  res.CashAmountFen,
		FallbackReason: res.FallbackReason,
	}, nil
}

type pgVPNDirectChannelAdapter struct {
	channel.Adapter
	provider string
	appRef   string
	merchant string
}

func (a *pgVPNDirectChannelAdapter) Checkout(_ context.Context, req channel.CheckoutRequest) (channel.Checkout, error) {
	return channel.Checkout{
		State: channel.PaymentPending,
		Kind:  "QR",
		Value: "https://pay.example.test/qr/" + req.OrderNo,
	}, nil
}

func (a *pgVPNDirectChannelAdapter) QueryPayment(_ context.Context, orderNo string) (channel.Payment, error) {
	return channel.Payment{
		OrderNo:     orderNo,
		MerchantRef: a.merchant,
		AppRef:      a.appRef,
		State:       channel.PaymentPending,
		Currency:    channel.CNY,
	}, nil
}

func (a *pgVPNDirectChannelAdapter) ClosePayment(context.Context, string) (channel.PaymentState, error) {
	return channel.PaymentClosed, nil
}

func (a *pgVPNDirectChannelAdapter) VerifyPaymentNotice(_ context.Context, n channel.Notice) (channel.Payment, error) {
	var payload struct {
		OrderNo   string `json:"order_no"`
		Method    string `json:"method"`
		AmountFen int64  `json:"amount_fen"`
		TradeNo   string `json:"trade_no"`
	}
	if err := json.Unmarshal(n.Body, &payload); err != nil || payload.OrderNo == "" {
		return channel.Payment{}, channel.ErrSignature
	}
	return channel.Payment{
		State:       channel.PaymentPaid,
		OrderNo:     payload.OrderNo,
		TradeNo:     payload.TradeNo,
		MerchantRef: a.merchant,
		AppRef:      a.appRef,
		Method:      payload.Method,
		AmountFen:   payload.AmountFen,
		Currency:    channel.CNY,
		PaidAt:      domain.Now(),
	}, nil
}

func (a *pgVPNDirectChannelAdapter) AcknowledgePayment(persisted bool) channel.Acknowledgement {
	return channel.PaymentAcknowledgement(a.provider, persisted)
}

func setupPGCommerceVPNLifecycle(t *testing.T) (
	base *Server,
	s *Server,
	paymentSvc *PaymentServer,
	rechargeSvc recharge.Service,
	state *vpnLifecycleState,
	providers servicefulfillment.Providers,
	merchantID string,
	basicSKU string,
	proSKU string,
) {
	t.Helper()
	dir := filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	db := testkit.PostgreSQLDatabase(t, dir)
	require.NoError(t, schema.VerifyPostgreSQL(t.Context(), db))
	require.NoError(t, schema.VerifyPostgreSQLArchitectureRedlines(t.Context(), db))

	base = service(t, db)
	state, client := vpnLifecycleRPC(t)
	providers = servicefulfillment.Providers{
		config.VPNProviderCode: {
			Config:   config.FulfillmentProvider{Name: "VPN", TenantIDs: []string{"shop"}},
			Client:   fulfillment.NewClient(client, []string{"shop"}),
			Settings: salesSettingReader(func(context.Context, settings.ReadMode) (bool, error) { return true, nil }),
		},
	}
	s = NewWithProviders(base.db, "shop", base.inventory.Keys, nil, base.policy, providers)

	payKeyFile := filepath.Join(t.TempDir(), "pay_keys.yaml")
	require.NoError(t, os.WriteFile(payKeyFile, []byte("Active: fixture\nKeys:\n  fixture: AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=\n"), 0600))
	payKeys, err := configuration.LoadKeyring(payKeyFile)
	require.NoError(t, err)

	settingsStub := &viewsDirectPaySettingsStub{directPayEnabled: true}
	cfg := configuration.Service{
		DB:                  db,
		Tenant:              "shop",
		Keys:                payKeys,
		Settings:            settingsStub,
		Supports:            channel.Supports,
		DefaultNotifyOrigin: "https://gateway.example.test",
		DefaultReturnURL:    "https://saber.example.test/commerce/my-points",
		ValidateCredentials: func(string, string, string, map[string]string) error { return nil },
	}
	rechargeSvc = recharge.Service{
		Configuration:   cfg,
		DirectFulfiller: pgVPNDirectFulfiller{server: s},
	}
	paymentSvc = NewPaymentServer(s, rechargeSvc)

	ops := database.WithDataScope(actor(7), database.DataScope{Type: database.DataScopeAll})
	m, err := cfg.SavePaymentMerchant(ops, &cv1.SavePaymentMerchantRequest{
		Channel: channel.Alipay, Name: "pg-alipay-vpn", MerchantRef: "m-vpn-pg", AppRef: "app-vpn-pg",
		Revision: "0", AllowRefund: true, AllowUserRefund: true,
	})
	require.NoError(t, err)
	m, err = cfg.ReplacePaymentCredential(ops, &cv1.ReplacePaymentCredentialRequest{
		Id: m.Id, Revision: m.Revision, CredentialFields: map[string]string{"private_key": "simulated"},
	})
	require.NoError(t, err)
	m, err = cfg.SavePaymentMerchant(ops, &cv1.SavePaymentMerchantRequest{
		Id: m.Id, Revision: m.Revision, Channel: channel.Alipay, Name: "pg-alipay-vpn",
		MerchantRef: "m-vpn-pg", AppRef: "app-vpn-pg", Enabled: true, AllowRefund: true, AllowUserRefund: true,
	})
	require.NoError(t, err)
	_, err = cfg.SavePaymentBinding(ops, &cv1.SavePaymentBindingRequest{
		Method: channel.Alipay, MerchantId: m.Id, Enabled: true, Revision: "0", Sort: 1,
	})
	require.NoError(t, err)

	adapter := &pgVPNDirectChannelAdapter{provider: channel.Alipay, appRef: "app-vpn-pg", merchant: "m-vpn-pg"}
	rechargeSvc.NewAdapter = func(channel.Merchant) (channel.Adapter, error) { return adapter, nil }
	paymentSvc.recharge = rechargeSvc

	cat, err := s.SaveCategory(ops, &cv1.SaveCategoryRequest{Name: "PG VPN 套餐", Status: 1})
	require.NoError(t, err)
	prod, err := s.SaveProduct(ops, &cv1.SaveProductRequest{
		CategoryId: cat.GetId(), Code: "pg-vpn-prod", Name: "PG VPN 订阅", DeliveryType: "SERVICE",
	})
	require.NoError(t, err)
	bSKU, err := s.SaveSKU(ops, &cv1.SaveSKURequest{
		ProductId: prod.GetId(), Code: "pg-vpn-basic", Name: "基础版", PointsPrice: "100", Status: 1,
		ProviderCode: config.VPNProviderCode, EntitlementVersionId: "ver-basic",
	})
	require.NoError(t, err)
	pSKU, err := s.SaveSKU(ops, &cv1.SaveSKURequest{
		ProductId: prod.GetId(), Code: "pg-vpn-pro", Name: "专业版", PointsPrice: "300", Status: 1,
		ProviderCode: config.VPNProviderCode, EntitlementVersionId: "ver-pro",
	})
	require.NoError(t, err)
	_, err = s.SetProductStatus(ops, &cv1.SetProductStatusRequest{
		Id: prod.GetId(), LockVersion: prod.GetLockVersion(), Status: 2,
	})
	require.NoError(t, err)

	return base, s, paymentSvc, rechargeSvc, state, providers, m.GetId(), bSKU.GetId(), pSKU.GetId()
}

func notifyPGDirectPaid(t *testing.T, db *gorm.DB, rechargeSvc recharge.Service, merchantID, rechargeID, method string, amountFen int64, tradeNo string) {
	t.Helper()
	var payOrder struct {
		MerchantOrderNo string `gorm:"column:merchant_order_no"`
	}
	require.NoError(t, db.WithContext(tenant.WithTenant(t.Context(), "shop")).
		Table("blade_commerce_payment_order").
		Select("merchant_order_no").
		Where("tenant_id = 'shop' AND recharge_id = ?", rechargeID).
		Take(&payOrder).Error)
	body, err := json.Marshal(map[string]any{
		"order_no":   payOrder.MerchantOrderNo,
		"method":     method,
		"amount_fen": amountFen,
		"trade_no":   tradeNo,
	})
	require.NoError(t, err)
	reply, err := rechargeSvc.Notify(t.Context(), &cv1.PaymentNotificationRequest{
		Channel:    channel.Alipay,
		MerchantId: merchantID,
		Body:       body,
	})
	require.NoError(t, err)
	require.EqualValues(t, channel.PaymentAcknowledgement(method, true).Status, reply.GetStatus())
}

// TestPostgreSQLCommerceVPNLifecycle 在真实 PostgreSQL 18 上端到端验证直付升档报价过期兜底、并发双升档、48240 双通道拦截与对账零差异。
func TestPostgreSQLCommerceVPNLifecycle(t *testing.T) {
	t.Run("场景6_直付升档报价过期兜底入余额", func(t *testing.T) {
		startTime := domain.Now().UTC()
		base, s, paymentSvc, rechargeSvc, state, providers, merchantID, basicSKU, proSKU := setupPGCommerceVPNLifecycle(t)
		buyer := actor(881)
		fund(t, s, 881, "500", "pg_s6_fund_00001")

		// 1. 购买基础版 100 积分并完成履约，剩余余额 400。
		basicRedeem, err := s.Redeem(buyer, redeemRequest(t, s, basicSKU, "pg_s6_basic_0001"))
		require.NoError(t, err)
		basicOrderID := basicRedeem.GetOrder().GetId()
		worker := servicefulfillment.Worker{DB: base.db, Tenant: "shop", Providers: providers}
		require.NoError(t, base.db.Exec("UPDATE blade_commerce_fulfillment_task SET next_attempt = ? WHERE tenant_id = ? AND id = ?",
			time.Now().UTC().Add(-time.Minute), "shop", basicRedeem.GetFulfillment().GetId()).Error)
		found, err := worker.DispatchOne(t.Context())
		require.NoError(t, err)
		require.True(t, found)

		// 2. 预览专业版升档，锁定 5 分钟报价（折抵 60，实付 240）。
		state.mu.Lock()
		state.preview = func(req *fv1.PreviewPurchaseRequest) (*fv1.PurchasePreview, error) {
			return &fv1.PurchasePreview{
				Terms: &fv1.PurchaseTerms{
					Action: "upgrade",
					Upgrade: &fv1.UpgradeTerms{
						SourceSubscriptionId: "1001",
						SourceOrderId:        basicOrderID,
						SourceTier:           1,
						TargetTier:           2,
						SourceStartsAt:       1000,
						SourceExpiresAt:      3500,
						SourceQuotaBytes:     10000,
						SourceUsedBytes:      4000,
						PreviewedAt:          2000,
					},
				},
				CurrentTier:     1,
				TargetTier:      2,
				CurrentPlanName: "基础版",
				Version:         memberVersion(req.GetVersionId()),
				DurationDays:    30,
			}, nil
		}
		state.mu.Unlock()

		preview, err := s.PreviewShopPurchase(buyer, &cv1.ShopPurchasePreviewRequest{SkuId: proSKU})
		require.NoError(t, err)
		require.Equal(t, "upgrade", preview.GetAction())
		require.Equal(t, "240", preview.GetPayablePoints())
		require.Equal(t, "60", preview.GetUpgradeCredit().GetCreditPoints())

		// 3. 直付发起升档创建支付单（ALIPAY 实付 240 分）。
		checkout, err := paymentSvc.CheckoutDirectPurchase(buyer, &cv1.CheckoutDirectPurchaseRequest{
			SkuId:                 proSKU,
			Quantity:              1,
			SaleRevision:          preview.GetSaleRevision(),
			UseBalance:            false,
			ExpectedBalancePoints: "0",
			ExpectedCashAmountFen: "240",
			Method:                channel.Alipay,
			Terminal:              channel.Desktop,
			RequestId:             "pg_s6_dp_upgrade_0001",
			Confirmation:          preview.GetConfirmation(),
		})
		require.NoError(t, err)
		require.Equal(t, model.DirectPurchaseStateUnpaid, checkout.GetIntent().GetIntentState())
		dpID := checkout.GetIntent().GetId()
		rechargeID := checkout.GetIntent().GetRechargeId()

		var submitCallsBefore atomic.Int32
		state.mu.Lock()
		state.submit = func(req *fv1.SubmitFulfillmentRequest) (*fv1.FulfillmentResult, error) {
			submitCallsBefore.Add(1)
			return &fv1.FulfillmentResult{FulfillmentId: req.GetFulfillmentId(), Status: fv1.FulfillmentStatus_FULFILLMENT_STATUS_DELIVERED}, nil
		}
		state.mu.Unlock()

		// 4. 超过 5 分钟 quote_expires_at 后触发渠道实收回调。
		shopDB := base.db.WithContext(tenant.WithTenant(t.Context(), "shop"))
		expiredAt := domain.Now().Add(-6 * time.Minute)
		require.NoError(t, shopDB.Exec(
			"UPDATE blade_commerce_direct_purchase SET quote_expires_at = ? WHERE tenant_id = 'shop' AND id = ?",
			expiredAt, dpID).Error)
		require.NoError(t, shopDB.Exec(
			"UPDATE blade_commerce_upgrade_quote SET expires_at = ? WHERE tenant_id = 'shop' AND quote_token = ?",
			expiredAt, preview.GetConfirmation()).Error)

		notifyPGDirectPaid(t, base.db, rechargeSvc, merchantID, rechargeID, channel.Alipay, 240, "ALI-QUOTE-EXP-001")

		// 5. 等待异步核单进入终态并校验 FALLBACK_CREDITED + QUOTE_EXPIRED + 实付入余额 + 原单/原订阅未动。
		require.Eventually(t, func() bool {
			var dp model.DirectPurchase
			if err := shopDB.Table("blade_commerce_direct_purchase").Where("tenant_id = 'shop' AND id = ?", dpID).Take(&dp).Error; err != nil {
				return false
			}
			return dp.IntentState != model.DirectPurchaseStatePaidPendingFulfill && dp.IntentState != model.DirectPurchaseStateUnpaid
		}, 6*time.Second, 20*time.Millisecond)

		var dp model.DirectPurchase
		require.NoError(t, shopDB.Table("blade_commerce_direct_purchase").Where("tenant_id = 'shop' AND id = ?", dpID).Take(&dp).Error)
		require.Equal(t, model.DirectPurchaseStateFallbackCredited, dp.IntentState)
		require.Equal(t, model.FallbackReasonQuoteExpired, dp.FallbackReason)
		require.Nil(t, dp.OrderID)

		bal, err := s.GetMyAsset(buyer, &cv1.Empty{})
		require.NoError(t, err)
		require.Equal(t, "640", bal.GetAvailable(), "400 原余额 + 240 实付现金必须安全留存站内余额")

		var srcLocked bool
		require.NoError(t, shopDB.Table("blade_commerce_order").Select("upgrade_credit_locked").Where("id = ?", basicOrderID).Take(&srcLocked).Error)
		require.False(t, srcLocked, "报价过期兜底绝不能锁定原订单")
		require.Zero(t, submitCallsBefore.Load(), "报价过期兜底绝不能向 VPN 提交升档履约")

		var quote model.UpgradeQuote
		require.NoError(t, shopDB.Table("blade_commerce_upgrade_quote").Select("consumed_order_id").Where("quote_token = ?", preview.GetConfirmation()).Take(&quote).Error)
		require.Nil(t, quote.ConsumedOrderID)

		assertReconciledClean(t, base, startTime)
	})

	t.Run("场景3补充_直付开通后并发双升档与ApplyMyRefund和CancelMyVPNOrder双48240拦截", func(t *testing.T) {
		startTime := domain.Now().UTC()
		base, s, paymentSvc, rechargeSvc, state, providers, merchantID, basicSKU, proSKU := setupPGCommerceVPNLifecycle(t)
		buyer := actor(882)
		fund(t, s, 882, "1000", "pg_s3b_fund_0001")

		// 1. 直付开通基础版（使原单携带 DirectPurchaseID / RechargeID，用于覆盖 ApplyMyRefund 拦截）。
		pAct, err := s.PreviewShopPurchase(buyer, &cv1.ShopPurchasePreviewRequest{SkuId: basicSKU})
		require.NoError(t, err)
		dpAct, err := paymentSvc.CheckoutDirectPurchase(buyer, &cv1.CheckoutDirectPurchaseRequest{
			SkuId:                 basicSKU,
			Quantity:              1,
			SaleRevision:          pAct.GetSaleRevision(),
			UseBalance:            false,
			ExpectedBalancePoints: "0",
			ExpectedCashAmountFen: "100",
			Method:                channel.Alipay,
			Terminal:              channel.Desktop,
			RequestId:             "pg_s3b_dp_act_0001",
			Confirmation:          pAct.GetConfirmation(),
		})
		require.NoError(t, err)
		basicRechargeID := dpAct.GetIntent().GetRechargeId()
		notifyPGDirectPaid(t, base.db, rechargeSvc, merchantID, basicRechargeID, channel.Alipay, 100, "ALI-BASIC-ACT-882")

		shopDB := base.db.WithContext(tenant.WithTenant(t.Context(), "shop"))
		var basicDP model.DirectPurchase
		require.Eventually(t, func() bool {
			_ = shopDB.Table("blade_commerce_direct_purchase").Where("id = ?", dpAct.GetIntent().GetId()).Take(&basicDP).Error
			return basicDP.IntentState == model.DirectPurchaseStateCompleted
		}, 6*time.Second, 20*time.Millisecond)
		require.NotNil(t, basicDP.OrderID)
		basicOrderID := basicDP.OrderID.String()

		worker := servicefulfillment.Worker{DB: base.db, Tenant: "shop", Providers: providers}
		require.NoError(t, shopDB.Exec("UPDATE blade_commerce_fulfillment_task SET next_attempt = ? WHERE tenant_id = 'shop' AND order_id = ?",
			time.Now().UTC().Add(-time.Minute), basicOrderID).Error)
		found, err := worker.DispatchOne(t.Context())
		require.NoError(t, err)
		require.True(t, found)

		// 2. 并发双升档仅 1 笔成功，另一笔返回 48219。
		state.mu.Lock()
		state.preview = func(req *fv1.PreviewPurchaseRequest) (*fv1.PurchasePreview, error) {
			return &fv1.PurchasePreview{
				Terms: &fv1.PurchaseTerms{
					Action: "upgrade",
					Upgrade: &fv1.UpgradeTerms{
						SourceSubscriptionId: "1001",
						SourceOrderId:        basicOrderID,
						SourceTier:           1,
						TargetTier:           2,
						SourceStartsAt:       1000,
						SourceExpiresAt:      3500,
						SourceQuotaBytes:     10000,
						SourceUsedBytes:      4000,
						PreviewedAt:          2000,
					},
				},
				CurrentTier:     1,
				TargetTier:      2,
				CurrentPlanName: "基础版",
				Version:         memberVersion(req.GetVersionId()),
				DurationDays:    30,
			}, nil
		}
		state.mu.Unlock()

		q1, err := s.PreviewShopPurchase(buyer, &cv1.ShopPurchasePreviewRequest{SkuId: proSKU})
		require.NoError(t, err)
		q2, err := s.PreviewShopPurchase(buyer, &cv1.ShopPurchasePreviewRequest{SkuId: proSKU})
		require.NoError(t, err)

		var wg sync.WaitGroup
		var okCount, conflictCount atomic.Int32
		start := make(chan struct{})
		for idx, q := range []*cv1.ShopPurchasePreview{q1, q2} {
			i := idx
			quote := q
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				_, rErr := s.Redeem(buyer, &cv1.RedeemRequest{
					SkuId:            proSKU,
					Quantity:         1,
					SaleRevision:     quote.GetSaleRevision(),
					SettlementMethod: "POINTS",
					RequestId:        fmt.Sprintf("pg_s3b_up_conc_%d", i),
					Confirmation:     quote.GetConfirmation(),
				})
				if rErr == nil {
					okCount.Add(1)
					return
				}
				code, _, parsed := xerr.ParseGrpcBizError(status.Convert(rErr).Message())
				if parsed && code == xerr.CommerceVPNPlanConflict {
					conflictCount.Add(1)
					return
				}
				t.Errorf("并发双升档出现非预期错误: %v", rErr)
			}()
		}
		close(start)
		wg.Wait()
		require.EqualValues(t, 1, okCount.Load())
		require.EqualValues(t, 1, conflictCount.Load())

		// 3. 原单 upgrade_credit_locked=true，CancelMyVPNOrder 与 ApplyMyRefund 均被 48240 拦截。
		var locked bool
		require.NoError(t, shopDB.Table("blade_commerce_order").Select("upgrade_credit_locked").Where("id = ?", basicOrderID).Take(&locked).Error)
		require.True(t, locked)

		_, err = s.CancelMyVPNOrder(buyer, &cv1.CancelMyVPNOrderRequest{OrderId: basicOrderID, RequestId: "pg_s3b_cancel_src"})
		wantCode(t, err, xerr.CommerceUpgradeCreditRefundBlocked)

		_, err = paymentSvc.ApplyMyRefund(buyer, &cv1.ApplyMyRefundRequest{
			RechargeId: basicRechargeID,
			RequestId:  "pg_s3b_apply_refund",
			Reason:     "已折抵升档原单尝试退款",
		})
		wantCode(t, err, xerr.CommerceUpgradeCreditRefundBlocked)

		assertReconciledClean(t, base, startTime)
	})

	t.Run("场景4_管理员强删VPN账户后CancelMyVPNOrder返回48247且不退积分", func(t *testing.T) {
		startTime := domain.Now().UTC()
		base, s, _, _, state, providers, _, basicSKU, _ := setupPGCommerceVPNLifecycle(t)
		buyer := actor(883)
		fund(t, s, 883, "500", "pg_s4_fund_00001")

		// 1. 先完成首单基础版交付，再购买一笔续期单并交付（后续被强删终止）。
		basicRedeem, err := s.Redeem(buyer, redeemRequest(t, s, basicSKU, "pg_s4_redeem_basic"))
		require.NoError(t, err)
		basicOrderID := basicRedeem.GetOrder().GetId()
		worker := servicefulfillment.Worker{DB: base.db, Tenant: "shop", Providers: providers}
		require.NoError(t, base.db.Exec("UPDATE blade_commerce_fulfillment_task SET next_attempt = ? WHERE tenant_id = ? AND id = ?",
			time.Now().UTC().Add(-time.Minute), "shop", basicRedeem.GetFulfillment().GetId()).Error)
		found, err := worker.DispatchOne(t.Context())
		require.NoError(t, err)
		require.True(t, found)

		renewRedeem, err := s.Redeem(buyer, redeemRequest(t, s, basicSKU, "pg_s4_redeem_renew"))
		require.NoError(t, err)
		renewOrderID := renewRedeem.GetOrder().GetId()
		require.NoError(t, base.db.Exec("UPDATE blade_commerce_fulfillment_task SET next_attempt = ? WHERE tenant_id = ? AND id = ?",
			time.Now().UTC().Add(-time.Minute), "shop", renewRedeem.GetFulfillment().GetId()).Error)
		found, err = worker.DispatchOne(t.Context())
		require.NoError(t, err)
		require.True(t, found)

		balBeforeCancel, err := s.GetMyAsset(buyer, &cv1.Empty{})
		require.NoError(t, err)
		require.Equal(t, "300", balBeforeCancel.GetAvailable())

		// 2. 模拟关联 VPN 账户已被管理员强删清退（CancelFulfillment 返回 Rejected + account_deleted）。
		state.mu.Lock()
		state.cancel = func(req *fv1.CancelFulfillmentRequest) (*fv1.CancelFulfillmentResult, error) {
			return &fv1.CancelFulfillmentResult{
				FulfillmentId: req.GetFulfillmentId(),
				Status:        fv1.CancelStatus_REJECTED,
				FailureCode:   "account_deleted",
				CancelAction:  "cancel_renewal",
			}, nil
		}
		state.mu.Unlock()

		_, err = s.CancelMyVPNOrder(buyer, &cv1.CancelMyVPNOrderRequest{
			OrderId:   renewOrderID,
			RequestId: "pg_s4_cancel_after_admin_delete",
		})
		wantCode(t, err, xerr.CommerceVPNAccountDeleted)

		// 校验余额与原订单履约状态均未被退款修改。
		balAfterCancel, err := s.GetMyAsset(buyer, &cv1.Empty{})
		require.NoError(t, err)
		require.Equal(t, "300", balAfterCancel.GetAvailable())

		bOrderNum, err := snowflake.ParseStrictID(basicOrderID)
		require.NoError(t, err)
		rOrderNum, err := snowflake.ParseStrictID(renewOrderID)
		require.NoError(t, err)
		shopDB := base.db.WithContext(tenant.WithTenant(t.Context(), "shop"))
		var taskState int32
		require.NoError(t, shopDB.Table("blade_commerce_fulfillment_task").
			Select("state").
			Where("tenant_id = 'shop' AND order_id IN (?, ?)", bOrderNum, rOrderNum).
			Order("order_id DESC").
			Limit(1).
			Scan(&taskState).Error)
		require.Equal(t, int32(fulfillment.Delivered), taskState)

		assertReconciledClean(t, base, startTime)
	})
}
