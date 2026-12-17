package server

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cv1 "github.com/go-blade/api/proto/commerce/v1"
	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/rpc/rpctest"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/config"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/reconciliation"
	"github.com/go-blade/services/commerce/internal/servicefulfillment"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

type vpnLifecycleState struct {
	mu          sync.Mutex
	preview     func(req *fv1.PreviewPurchaseRequest) (*fv1.PurchasePreview, error)
	submit      func(req *fv1.SubmitFulfillmentRequest) (*fv1.FulfillmentResult, error)
	get         func(req *fv1.GetFulfillmentRequest) (*fv1.FulfillmentResult, error)
	cancel      func(req *fv1.CancelFulfillmentRequest) (*fv1.CancelFulfillmentResult, error)
	actions     func(req *fv1.GetBuyerFulfillmentActionsRequest) (*fv1.GetBuyerFulfillmentActionsResponse, error)
	cancelCalls atomic.Int32
	records     map[string]*fv1.FulfillmentResult
}

type vpnLifecycleProvider struct {
	fv1.UnimplementedFulfillmentServiceServer
	state *vpnLifecycleState
}

func (p *vpnLifecycleProvider) GetEntitlementVersion(ctx context.Context, req *fv1.GetEntitlementVersionRequest) (*fv1.EntitlementVersion, error) {
	if _, err := membershipAuth(ctx); err != nil {
		return nil, err
	}
	return &fv1.EntitlementVersion{
		VersionId:   req.GetVersionId(),
		Title:       "VPN 会员 " + req.GetVersionId(),
		MaxQuantity: 1,
		DisplayItems: []*fv1.DisplayItem{
			{Label: "版本", Value: req.GetVersionId()},
		},
	}, nil
}

func (p *vpnLifecycleProvider) PreviewPurchase(ctx context.Context, req *fv1.PreviewPurchaseRequest) (*fv1.PurchasePreview, error) {
	if _, err := membershipAuth(ctx); err != nil {
		return nil, err
	}
	p.state.mu.Lock()
	fn := p.state.preview
	p.state.mu.Unlock()
	if fn != nil {
		return fn(req)
	}
	return &fv1.PurchasePreview{
		Terms:        &fv1.PurchaseTerms{Action: "activate"},
		Version:      memberVersion(req.GetVersionId()),
		DurationDays: 30,
	}, nil
}

// PreviewPurchaseBatch 批量转发模拟预检结果。
func (p *vpnLifecycleProvider) PreviewPurchaseBatch(ctx context.Context, req *fv1.PreviewPurchaseBatchRequest) (*fv1.PreviewPurchaseBatchResponse, error) {
	results := make([]*fv1.PreviewPurchaseBatchResult, 0, len(req.GetItems()))
	for _, item := range req.GetItems() {
		preview, err := p.PreviewPurchase(ctx, &fv1.PreviewPurchaseRequest{
			BuyerId:   req.GetBuyerId(),
			ProductId: item.GetProductId(),
			VersionId: item.GetVersionId(),
			Quantity:  item.GetQuantity(),
		})
		if err != nil {
			st, ok := status.FromError(err)
			if ok && (st.Code() == codes.Unauthenticated || st.Code() == codes.PermissionDenied) {
				return nil, err
			}
			reason := err.Error()
			if ok && st.Message() != "" {
				reason = st.Message()
			}
			results = append(results, &fv1.PreviewPurchaseBatchResult{
				ProductId: item.GetProductId(),
				VersionId: item.GetVersionId(),
				Eligible:  false,
				Reason:    reason,
			})
			continue
		}
		results = append(results, &fv1.PreviewPurchaseBatchResult{
			ProductId: item.GetProductId(),
			VersionId: item.GetVersionId(),
			Eligible:  preview.GetReason() == "",
			Reason:    preview.GetReason(),
			Preview:   preview,
		})
	}
	return &fv1.PreviewPurchaseBatchResponse{Results: results}, nil
}

func (p *vpnLifecycleProvider) SubmitFulfillment(ctx context.Context, req *fv1.SubmitFulfillmentRequest) (*fv1.FulfillmentResult, error) {
	if _, err := membershipAuth(ctx); err != nil {
		return nil, err
	}
	p.state.mu.Lock()
	fn := p.state.submit
	p.state.mu.Unlock()
	if fn != nil {
		res, err := fn(req)
		if err == nil && res != nil {
			p.state.mu.Lock()
			p.state.records[req.GetFulfillmentId()] = proto.Clone(res).(*fv1.FulfillmentResult)
			p.state.mu.Unlock()
		}
		return res, err
	}
	res := &fv1.FulfillmentResult{
		FulfillmentId: req.GetFulfillmentId(),
		Status:        fv1.FulfillmentStatus_FULFILLMENT_STATUS_DELIVERED,
		ResourceId:    "1001",
	}
	p.state.mu.Lock()
	p.state.records[req.GetFulfillmentId()] = proto.Clone(res).(*fv1.FulfillmentResult)
	p.state.mu.Unlock()
	return res, nil
}

func (p *vpnLifecycleProvider) GetFulfillment(ctx context.Context, req *fv1.GetFulfillmentRequest) (*fv1.FulfillmentResult, error) {
	if _, err := membershipAuth(ctx); err != nil {
		return nil, err
	}
	p.state.mu.Lock()
	fn := p.state.get
	rec := p.state.records[req.GetFulfillmentId()]
	p.state.mu.Unlock()
	if fn != nil {
		return fn(req)
	}
	if rec == nil {
		return nil, status.Error(codes.NotFound, "履约未找到")
	}
	return proto.Clone(rec).(*fv1.FulfillmentResult), nil
}

func (p *vpnLifecycleProvider) CancelFulfillment(ctx context.Context, req *fv1.CancelFulfillmentRequest) (*fv1.CancelFulfillmentResult, error) {
	if _, err := membershipAuth(ctx); err != nil {
		return nil, err
	}
	p.state.cancelCalls.Add(1)
	p.state.mu.Lock()
	fn := p.state.cancel
	p.state.mu.Unlock()
	if fn != nil {
		return fn(req)
	}
	return &fv1.CancelFulfillmentResult{
		FulfillmentId: req.GetFulfillmentId(),
		Status:        fv1.CancelStatus_CANCELLED,
		CancelAction:  "cancel_renewal",
	}, nil
}

func (p *vpnLifecycleProvider) GetBuyerFulfillmentActions(ctx context.Context, req *fv1.GetBuyerFulfillmentActionsRequest) (*fv1.GetBuyerFulfillmentActionsResponse, error) {
	if _, err := membershipAuth(ctx); err != nil {
		return nil, err
	}
	p.state.mu.Lock()
	fn := p.state.actions
	p.state.mu.Unlock()
	if fn != nil {
		return fn(req)
	}
	return &fv1.GetBuyerFulfillmentActionsResponse{}, nil
}

func vpnLifecycleRPC(t *testing.T) (*vpnLifecycleState, fv1.FulfillmentServiceClient) {
	t.Helper()
	issuer := rpctest.NewTestMachineIssuer(t, "commerce", "vpn")
	listener := bufconn.Listen(64 << 10)
	state := &vpnLifecycleState{records: make(map[string]*fv1.FulfillmentResult)}
	provider := &vpnLifecycleProvider{state: state}
	grpcSrv := rpc.NewServer(grpc.ChainUnaryInterceptor(issuer.ServerInterceptor(t, "vpn", membershipTestRules)))
	t.Cleanup(grpcSrv.Stop)
	fv1.RegisterFulfillmentServiceServer(grpcSrv, provider)
	go func() { _ = grpcSrv.Serve(listener) }()
	conn, err := rpc.DialWithConfig(rpc.ClientConfig{Target: "passthrough:///vpn-lifecycle"},
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
		grpc.WithChainUnaryInterceptor(issuer.ClientInterceptor(t, "commerce", "vpn", membershipTestRules)),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return state, fv1.NewFulfillmentServiceClient(conn)
}

func setupVPNUpgradeServer(t *testing.T) (base *Server, s *Server, state *vpnLifecycleState, providers servicefulfillment.Providers, basicSKU, proSKU, cheapSKU string) {
	t.Helper()
	base = service(t, sqliteDB(t))
	state, client := vpnLifecycleRPC(t)
	providers = servicefulfillment.Providers{
		config.VPNProviderCode: {
			Config:   config.FulfillmentProvider{Name: "VPN", TenantIDs: []string{"shop"}},
			Client:   fulfillment.NewClient(client, []string{"shop"}),
			Settings: salesSettingReader(func(context.Context, settings.ReadMode) (bool, error) { return true, nil }),
		},
	}
	s = NewWithProviders(base.db, "shop", base.inventory.Keys, nil, base.policy, providers)
	admin := actor(7)
	cat, err := s.SaveCategory(admin, &cv1.SaveCategoryRequest{Name: "VPN 套餐", Status: 1})
	require.NoError(t, err)
	prod, err := s.SaveProduct(admin, &cv1.SaveProductRequest{
		CategoryId: cat.GetId(), Code: "vpn-tier-prod", Name: "VPN 订阅", DeliveryType: "SERVICE",
	})
	require.NoError(t, err)

	b, err := s.SaveSKU(admin, &cv1.SaveSKURequest{
		ProductId: prod.GetId(), Code: "vpn-basic", Name: "基础版", PointsPrice: "100", Status: 1,
		ProviderCode: config.VPNProviderCode, EntitlementVersionId: "ver-basic",
	})
	require.NoError(t, err)
	p, err := s.SaveSKU(admin, &cv1.SaveSKURequest{
		ProductId: prod.GetId(), Code: "vpn-pro", Name: "专业版", PointsPrice: "300", Status: 1,
		ProviderCode: config.VPNProviderCode, EntitlementVersionId: "ver-pro",
	})
	require.NoError(t, err)
	c, err := s.SaveSKU(admin, &cv1.SaveSKURequest{
		ProductId: prod.GetId(), Code: "vpn-cheap", Name: "超值升档版", PointsPrice: "50", Status: 1,
		ProviderCode: config.VPNProviderCode, EntitlementVersionId: "ver-cheap",
	})
	require.NoError(t, err)

	_, err = s.SetProductStatus(admin, &cv1.SetProductStatusRequest{Id: prod.GetId(), LockVersion: prod.GetLockVersion(), Status: 2})
	require.NoError(t, err)
	return base, s, state, providers, b.GetId(), p.GetId(), c.GetId()
}

func assertReconciledClean(t *testing.T, base *Server, from time.Time) {
	t.Helper()
	admin := database.WithDataScope(actor(7), database.DataScope{Type: database.DataScopeAll})
	res, err := reconciliation.Service{DB: base.db, Tenant: "shop"}.Check(admin, &cv1.ReconcileRequest{
		FromTime: from.UTC().Add(-time.Minute).Format(time.RFC3339Nano),
		ToTime:   domain.Now().UTC().Format(time.RFC3339Nano),
	}, false)
	require.NoError(t, err)
	require.Empty(t, res.GetRecords(), "对账预期无差异，实际=%v", res.GetRecords())
}

// TestVPNUpgradeFlowAndRefundBlocking 覆盖：
// - 升档报价锁（5分钟）、免费发放为0、降级/待取消阻断预览与确认拦截
// - 升档兑换锁定原单 + OrderItem 保留原价 + 对账一致
// - 0实付全额折抵升档（零余额、不生成0变动流水）+ 履约失败解锁原单
// - 原单 upgrade_credit_locked=true 在 CancelMyVPNOrder 与直付退款接口均被 48240 拦截
func TestVPNUpgradeFlowAndRefundBlocking(t *testing.T) {
	startTime := domain.Now().UTC()
	base, s, state, providers, basicSKU, proSKU, cheapSKU := setupVPNUpgradeServer(t)
	buyer := actor(8)
	fund(t, s, 8, "500", "fund_upgrade_flow_01")

	// 1. 购买基础版 100 积分并完成履约。
	basicRedeem, err := s.Redeem(buyer, redeemRequest(t, s, basicSKU, "redeem_basic_flow_01"))
	require.NoError(t, err)
	basicOrderID := basicRedeem.GetOrder().GetId()
	basicTaskID := basicRedeem.GetFulfillment().GetId()
	worker := servicefulfillment.Worker{DB: base.db, Tenant: "shop", Providers: providers}
	require.NoError(t, base.db.Exec("UPDATE blade_commerce_fulfillment_task SET next_attempt = ? WHERE tenant_id = ? AND id = ?",
		time.Now().UTC().Add(-time.Minute), "shop", basicTaskID).Error)
	found, err := worker.DispatchOne(t.Context())
	require.NoError(t, err)
	require.True(t, found)

	// 2. 校验 downgrade 与 blocked previews (pending_renewals_must_refund / downgrade_pending) 及确认错误码。
	state.mu.Lock()
	state.preview = func(req *fv1.PreviewPurchaseRequest) (*fv1.PurchasePreview, error) {
		if req.GetBuyerId() == "39" {
			return &fv1.PurchasePreview{
				Terms:        &fv1.PurchaseTerms{Action: "activate"},
				Version:      memberVersion(req.GetVersionId()),
				DurationDays: 30,
			}, nil
		}
		return &fv1.PurchasePreview{
			Terms: &fv1.PurchaseTerms{
				Action: "downgrade",
				Downgrade: &fv1.DowngradeTerms{
					SourceSubscriptionId: "1001",
					SourceTier:           2,
					TargetTier:           1,
					StartsAt:             1900000000,
					ExpiresAt:            1900000000 + 30*86400,
				},
			},
			CommittedUntil: 1900000000,
			CurrentTier:    2,
			TargetTier:     1,
			Version:        memberVersion(req.GetVersionId()),
			DurationDays:   30,
		}, nil
	}
	state.mu.Unlock()
	downPreview, err := s.PreviewShopPurchase(buyer, &cv1.ShopPurchasePreviewRequest{SkuId: proSKU})
	require.NoError(t, err)
	require.Equal(t, "downgrade", downPreview.GetAction())
	require.Equal(t, int64(1900000000), downPreview.GetDowngradeEffectiveAt())

	state.mu.Lock()
	state.preview = func(req *fv1.PreviewPurchaseRequest) (*fv1.PurchasePreview, error) {
		if req.GetBuyerId() == "39" {
			return &fv1.PurchasePreview{
				Terms:        &fv1.PurchaseTerms{Action: "activate"},
				Version:      memberVersion(req.GetVersionId()),
				DurationDays: 30,
			}, nil
		}
		return &fv1.PurchasePreview{
			Reason:                 "pending_renewals_must_refund",
			PendingRenewalOrderIds: []string{"9001", "9002"},
		}, nil
	}
	state.mu.Unlock()
	pendPreview, err := s.PreviewShopPurchase(buyer, &cv1.ShopPurchasePreviewRequest{SkuId: proSKU})
	require.NoError(t, err)
	require.Equal(t, []string{"9001", "9002"}, pendPreview.GetPendingRenewalOrderIds())
	_, err = s.Redeem(buyer, &cv1.RedeemRequest{
		SkuId: proSKU, Quantity: 1, SaleRevision: pendPreview.GetSaleRevision(), SettlementMethod: "POINTS", RequestId: "redeem_blocked_renew_01",
	})
	wantCode(t, err, xerr.CommerceVPNPendingRenewalsRequired)

	state.mu.Lock()
	state.preview = func(req *fv1.PreviewPurchaseRequest) (*fv1.PurchasePreview, error) {
		if req.GetBuyerId() == "39" {
			return &fv1.PurchasePreview{
				Terms:        &fv1.PurchaseTerms{Action: "activate"},
				Version:      memberVersion(req.GetVersionId()),
				DurationDays: 30,
			}, nil
		}
		return &fv1.PurchasePreview{
			Reason:                   "downgrade_pending",
			PendingDowngradeOrderId:  "9003",
			PendingDowngradeStartsAt: 1900000100,
		}, nil
	}
	state.mu.Unlock()
	downPendPreview, err := s.PreviewShopPurchase(buyer, &cv1.ShopPurchasePreviewRequest{SkuId: proSKU})
	require.NoError(t, err)
	require.Equal(t, "9003", downPendPreview.GetPendingDowngradeOrderId())
	require.Equal(t, int64(1900000100), downPendPreview.GetPendingDowngradeStartsAt())
	_, err = s.Redeem(buyer, &cv1.RedeemRequest{
		SkuId: proSKU, Quantity: 1, SaleRevision: downPendPreview.GetSaleRevision(), SettlementMethod: "POINTS", RequestId: "redeem_blocked_down_01",
	})
	wantCode(t, err, xerr.CommerceVPNDowngradePending)

	// 3. 免费发放源单（source_order_id = "0"）预览折抵应为 0 且 LimitingFactor = FREE_GRANT。
	state.mu.Lock()
	state.preview = func(req *fv1.PreviewPurchaseRequest) (*fv1.PurchasePreview, error) {
		if req.GetBuyerId() == "39" {
			return &fv1.PurchasePreview{
				Terms:        &fv1.PurchaseTerms{Action: "activate"},
				Version:      memberVersion(req.GetVersionId()),
				DurationDays: 30,
			}, nil
		}
		return &fv1.PurchasePreview{
			Terms: &fv1.PurchaseTerms{
				Action: "upgrade",
				Upgrade: &fv1.UpgradeTerms{
					SourceSubscriptionId: "1001",
					SourceOrderId:        "0",
					SourceTier:           1,
					TargetTier:           2,
					SourceStartsAt:       1000,
					SourceExpiresAt:      3500,
					PreviewedAt:          2000,
				},
			},
			CurrentTier:     1,
			TargetTier:      2,
			CurrentPlanName: "体验套餐",
			Version:         memberVersion(req.GetVersionId()),
			DurationDays:    30,
		}, nil
	}
	state.mu.Unlock()
	freePreview, err := s.PreviewShopPurchase(buyer, &cv1.ShopPurchasePreviewRequest{SkuId: proSKU})
	require.NoError(t, err)
	require.Equal(t, "0", freePreview.GetUpgradeCredit().GetCreditPoints())
	require.Equal(t, "300", freePreview.GetPayablePoints())
	require.Equal(t, "FREE_GRANT", freePreview.GetUpgradeCredit().GetLimitingFactor())

	// 4. 真实基础单升档预览（60% 残值 => 折抵 60，实付 240），过期报价单被拦截 48239。
	state.mu.Lock()
	state.preview = func(req *fv1.PreviewPurchaseRequest) (*fv1.PurchasePreview, error) {
		if req.GetBuyerId() == "39" {
			return &fv1.PurchasePreview{
				Terms:        &fv1.PurchaseTerms{Action: "activate"},
				Version:      memberVersion(req.GetVersionId()),
				DurationDays: 30,
			}, nil
		}
		return &fv1.PurchasePreview{
			Terms: &fv1.PurchaseTerms{
				Action: "upgrade",
				Upgrade: &fv1.UpgradeTerms{
					SourceSubscriptionId: "1001",
					SourceOrderId:        basicOrderID,
					SourceTier:           1,
					TargetTier:           2,
					SourceStartsAt:       1000,
					SourceExpiresAt:      3500, // total=2500, rem=1500
					PreviewedAt:          2000,
					SourceQuotaBytes:     10000,
					SourceUsedBytes:      4000, // rem=6000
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

	upPreview, err := s.PreviewShopPurchase(buyer, &cv1.ShopPurchasePreviewRequest{SkuId: proSKU})
	require.NoError(t, err)
	require.Equal(t, "upgrade", upPreview.GetAction())
	require.Equal(t, "60", upPreview.GetUpgradeCredit().GetCreditPoints())
	require.Equal(t, "240", upPreview.GetPayablePoints())
	require.Equal(t, int32(6000), upPreview.GetUpgradeCredit().GetTimeRatioBps())
	require.Equal(t, int32(6000), upPreview.GetUpgradeCredit().GetTrafficRatioBps())
	require.Equal(t, int32(1), upPreview.GetCurrentTier())
	require.Equal(t, int32(2), upPreview.GetTargetTier())
	require.Equal(t, "基础版", upPreview.GetCurrentPlanName())
	require.Len(t, upPreview.GetConfirmation(), 64)
	require.Greater(t, upPreview.GetQuoteExpiresAt(), int64(0))

	// 无效 quote_token -> 48206
	_, err = s.Redeem(buyer, &cv1.RedeemRequest{
		SkuId: proSKU, Quantity: 1, SaleRevision: upPreview.GetSaleRevision(),
		SettlementMethod: "POINTS", RequestId: "redeem_invalid_quote_01", Confirmation: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
	})
	wantCode(t, err, xerr.CommerceSaleChanged)

	// 真实报价单过期 -> 48239，再重新预览获取新报价
	require.NoError(t, base.db.Exec("UPDATE blade_commerce_upgrade_quote SET expires_at = ? WHERE quote_token = ?",
		time.Now().UTC().Add(-time.Minute), upPreview.GetConfirmation()).Error)
	_, err = s.Redeem(buyer, &cv1.RedeemRequest{
		SkuId: proSKU, Quantity: 1, SaleRevision: upPreview.GetSaleRevision(),
		SettlementMethod: "POINTS", RequestId: "redeem_expired_quote_01", Confirmation: upPreview.GetConfirmation(),
	})
	wantCode(t, err, xerr.CommerceUpgradeQuoteExpired)

	upPreview, err = s.PreviewShopPurchase(buyer, &cv1.ShopPurchasePreviewRequest{SkuId: proSKU})
	require.NoError(t, err)

	// 5. 正常升档兑换：扣 240（剩 160），锁定原单，OrderItem 保留原价 300，对账无差异。
	upRedeem, err := s.Redeem(buyer, &cv1.RedeemRequest{
		SkuId: proSKU, Quantity: 1, SaleRevision: upPreview.GetSaleRevision(),
		SettlementMethod: "POINTS", RequestId: "redeem_pro_upgrade_01", Confirmation: upPreview.GetConfirmation(),
	})
	require.NoError(t, err)
	upOrder := upRedeem.GetOrder()
	require.Equal(t, "300", upOrder.GetOriginalPoints())
	require.Equal(t, "60", upOrder.GetCreditPoints())
	require.Equal(t, "240", upOrder.GetTotalPoints())
	require.Equal(t, basicOrderID, upOrder.GetCreditSourceOrderId())
	require.Equal(t, "upgrade", upOrder.GetVpnChangeAction())
	require.NotNil(t, upOrder.GetUpgradeCredit())
	require.Equal(t, "60", upOrder.GetUpgradeCredit().GetCreditPoints())
	require.Equal(t, "300", upRedeem.GetItem().GetPointsPrice())
	var itemTotalPoints int64
	require.NoError(t, base.db.Table("blade_commerce_order_item").Select("total_points").Where("order_id = ?", upOrder.GetId()).Take(&itemTotalPoints).Error)
	require.Equal(t, int64(300), itemTotalPoints)

	bal, err := s.GetMyAsset(buyer, &cv1.Empty{})
	require.NoError(t, err)
	require.Equal(t, "160", bal.GetAvailable())

	// 校验原单已锁定且不可再通过 CancelMyVPNOrder / 充值退款入口退单 (48240)。
	var lockedFlag bool
	require.NoError(t, base.db.Table("blade_commerce_order").Select("upgrade_credit_locked").Where("id = ?", basicOrderID).Take(&lockedFlag).Error)
	require.True(t, lockedFlag)

	_, err = s.CancelMyVPNOrder(buyer, &cv1.CancelMyVPNOrderRequest{OrderId: basicOrderID})
	wantCode(t, err, xerr.CommerceUpgradeCreditRefundBlocked)

	basicView, err := s.GetMyOrder(buyer, &cv1.IDRequest{Id: basicOrderID})
	require.NoError(t, err)
	require.False(t, basicView.GetOrder().GetCancelable())
	require.Equal(t, "UPGRADE_CREDIT_LOCKED", basicView.GetOrder().GetCancelBlockedReason())
	require.True(t, basicView.GetOrder().GetUpgradeCreditLocked())

	assertReconciledClean(t, base, startTime)

	// 6. 模拟升档单履约永久失败 (NotDelivered) -> 自动解锁原单并退还 240 积分。
	state.mu.Lock()
	state.submit = func(req *fv1.SubmitFulfillmentRequest) (*fv1.FulfillmentResult, error) {
		return &fv1.FulfillmentResult{
			FulfillmentId: req.GetFulfillmentId(),
			Status:        fv1.FulfillmentStatus_FULFILLMENT_STATUS_NOT_DELIVERED,
			FailureCode:   "upgrade_failed",
		}, nil
	}
	state.mu.Unlock()
	require.NoError(t, base.db.Exec("UPDATE blade_commerce_fulfillment_task SET next_attempt = ? WHERE tenant_id = ? AND id = ?",
		time.Now().UTC().Add(-time.Minute), "shop", upRedeem.GetFulfillment().GetId()).Error)
	found, err = worker.DispatchOne(t.Context())
	require.NoError(t, err)
	require.True(t, found)

	require.NoError(t, base.db.Table("blade_commerce_order").Select("upgrade_credit_locked").Where("id = ?", basicOrderID).Take(&lockedFlag).Error)
	require.False(t, lockedFlag, "升档单永久失败后必须解锁原单")
	bal, err = s.GetMyAsset(buyer, &cv1.Empty{})
	require.NoError(t, err)
	require.Equal(t, "400", bal.GetAvailable())
	assertReconciledClean(t, base, startTime)

	// 7. 测试 0 实付全额折抵升档（残值 80 >= 目标价 50 => credit=50, payable=0）：零余额可下单、无 REDEMPTION 流水、对账通过、失败后同样解锁原单。
	state.mu.Lock()
	state.preview = nil
	state.submit = nil
	state.mu.Unlock()
	zeroBuyer := actor(19)
	fund(t, s, 19, "100", "fund_zero_buyer_01")
	zBasic, err := s.Redeem(zeroBuyer, redeemRequest(t, s, basicSKU, "redeem_zbasic_01"))
	require.NoError(t, err)
	zBasicOrderID := zBasic.GetOrder().GetId()
	require.NoError(t, base.db.Exec("UPDATE blade_commerce_fulfillment_task SET next_attempt = ? WHERE tenant_id = ? AND id = ?",
		time.Now().UTC().Add(-time.Minute), "shop", zBasic.GetFulfillment().GetId()).Error)
	_, err = worker.DispatchOne(t.Context())
	require.NoError(t, err)
	zBal, err := s.GetMyAsset(zeroBuyer, &cv1.Empty{})
	require.NoError(t, err)
	require.Equal(t, "0", zBal.GetAvailable())

	state.mu.Lock()
	state.preview = func(req *fv1.PreviewPurchaseRequest) (*fv1.PurchasePreview, error) {
		if req.GetBuyerId() == "39" {
			return &fv1.PurchasePreview{
				Terms:        &fv1.PurchaseTerms{Action: "activate"},
				Version:      memberVersion(req.GetVersionId()),
				DurationDays: 30,
			}, nil
		}
		return &fv1.PurchasePreview{
			Terms: &fv1.PurchaseTerms{
				Action: "upgrade",
				Upgrade: &fv1.UpgradeTerms{
					SourceSubscriptionId: "1002",
					SourceOrderId:        zBasicOrderID,
					SourceTier:           1,
					TargetTier:           2,
					SourceStartsAt:       1000,
					SourceExpiresAt:      3500, // total=2500, rem=2000 => raw=80 >= 50
					PreviewedAt:          1500,
				},
			},
			CurrentTier:     1,
			TargetTier:      2,
			CurrentPlanName: "基础版",
			Version:         memberVersion(req.GetVersionId()),
			DurationDays:    30,
		}, nil
	}
	state.submit = nil
	state.mu.Unlock()

	zPreview, err := s.PreviewShopPurchase(zeroBuyer, &cv1.ShopPurchasePreviewRequest{SkuId: cheapSKU})
	require.NoError(t, err)
	require.Equal(t, "50", zPreview.GetUpgradeCredit().GetCreditPoints())
	require.Equal(t, "0", zPreview.GetPayablePoints())

	var beforeEntries int64
	require.NoError(t, base.db.Table("blade_commerce_asset_entry").Where("tenant_id = ?", "shop").Count(&beforeEntries).Error)

	zUpgrade, err := s.Redeem(zeroBuyer, &cv1.RedeemRequest{
		SkuId: cheapSKU, Quantity: 1, SaleRevision: zPreview.GetSaleRevision(),
		SettlementMethod: "POINTS", RequestId: "redeem_zero_upgrade_01", Confirmation: zPreview.GetConfirmation(),
	})
	require.NoError(t, err)
	require.Equal(t, "0", zUpgrade.GetOrder().GetTotalPoints())
	require.Equal(t, "50", zUpgrade.GetOrder().GetCreditPoints())
	require.Equal(t, "50", zUpgrade.GetOrder().GetOriginalPoints())

	var afterEntries int64
	require.NoError(t, base.db.Table("blade_commerce_asset_entry").Where("tenant_id = ?", "shop").Count(&afterEntries).Error)
	require.Equal(t, beforeEntries, afterEntries, "0实付升档不得创建0变动账本流水")

	var sRow struct {
		AssetEntryID *int64
	}
	require.NoError(t, base.db.Table("blade_commerce_settlement").Select("asset_entry_id").Where("order_id = ?", zUpgrade.GetOrder().GetId()).Take(&sRow).Error)
	require.Nil(t, sRow.AssetEntryID)
	assertReconciledClean(t, base, startTime)

	// 让 0 实付升档单也经历一次履约失败 -> 兼容无流水退款 + 原单解锁
	state.mu.Lock()
	state.submit = func(req *fv1.SubmitFulfillmentRequest) (*fv1.FulfillmentResult, error) {
		return &fv1.FulfillmentResult{
			FulfillmentId: req.GetFulfillmentId(),
			Status:        fv1.FulfillmentStatus_FULFILLMENT_STATUS_NOT_DELIVERED,
			FailureCode:   "zero_upgrade_failed",
		}, nil
	}
	state.mu.Unlock()
	require.NoError(t, base.db.Exec("UPDATE blade_commerce_fulfillment_task SET next_attempt = ? WHERE tenant_id = ? AND id = ?",
		time.Now().UTC().Add(-time.Minute), "shop", zUpgrade.GetFulfillment().GetId()).Error)
	_, err = worker.DispatchOne(t.Context())
	require.NoError(t, err)

	require.NoError(t, base.db.Table("blade_commerce_order").Select("upgrade_credit_locked").Where("id = ?", zBasicOrderID).Take(&lockedFlag).Error)
	require.False(t, lockedFlag)
	assertReconciledClean(t, base, startTime)
}

// TestConcurrentDoubleUpgradeOnlyOneSucceeds 验证并发双升档同一订阅时仅 1 笔成功，另 1 笔被安全阻断。
func TestConcurrentDoubleUpgradeOnlyOneSucceeds(t *testing.T) {
	startTime := domain.Now().UTC()
	base, s, state, providers, basicSKU, proSKU, _ := setupVPNUpgradeServer(t)
	buyer := actor(18)
	fund(t, s, 18, "1000", "fund_concurrent_upgrade_01")

	basicRedeem, err := s.Redeem(buyer, redeemRequest(t, s, basicSKU, "redeem_conc_basic_01"))
	require.NoError(t, err)
	basicOrderID := basicRedeem.GetOrder().GetId()
	worker := servicefulfillment.Worker{DB: base.db, Tenant: "shop", Providers: providers}
	require.NoError(t, base.db.Exec("UPDATE blade_commerce_fulfillment_task SET next_attempt = ? WHERE tenant_id = ? AND id = ?",
		time.Now().UTC().Add(-time.Minute), "shop", basicRedeem.GetFulfillment().GetId()).Error)
	_, err = worker.DispatchOne(t.Context())
	require.NoError(t, err)

	state.mu.Lock()
	state.preview = func(req *fv1.PreviewPurchaseRequest) (*fv1.PurchasePreview, error) {
		if req.GetBuyerId() == "39" {
			return &fv1.PurchasePreview{
				Terms:        &fv1.PurchaseTerms{Action: "activate"},
				Version:      memberVersion(req.GetVersionId()),
				DurationDays: 30,
			}, nil
		}
		return &fv1.PurchasePreview{
			Terms: &fv1.PurchaseTerms{
				Action: "upgrade",
				Upgrade: &fv1.UpgradeTerms{
					SourceSubscriptionId: "2001",
					SourceOrderId:        basicOrderID,
					SourceTier:           1,
					TargetTier:           2,
					SourceStartsAt:       1000,
					SourceExpiresAt:      3500,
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
	require.NotEqual(t, q1.GetConfirmation(), q2.GetConfirmation())

	var wg sync.WaitGroup
	var succeeded, conflicts atomic.Int32
	start := make(chan struct{})
	runOne := func(reqID string, q *cv1.ShopPurchasePreview) {
		defer wg.Done()
		<-start
		_, rErr := s.Redeem(buyer, &cv1.RedeemRequest{
			SkuId: proSKU, Quantity: 1, SaleRevision: q.GetSaleRevision(),
			SettlementMethod: "POINTS", RequestId: reqID, Confirmation: q.GetConfirmation(),
		})
		if rErr == nil {
			succeeded.Add(1)
			return
		}
		if code, _, ok := xerr.ParseGrpcBizError(status.Convert(rErr).Message()); ok && code == xerr.CommerceVPNPlanConflict {
			conflicts.Add(1)
			return
		}
		t.Errorf("并发升档收到意外错误: %v", rErr)
	}
	wg.Add(2)
	go runOne("conc_upgrade_req_1", q1)
	go runOne("conc_upgrade_req_2", q2)
	close(start)
	wg.Wait()

	require.Equal(t, int32(1), succeeded.Load(), "并发双升档只能有 1 笔成功")
	require.Equal(t, int32(1), conflicts.Load(), "另 1 笔升档必须返回 48219 冲突")

	bal, err := s.GetMyAsset(buyer, &cv1.Empty{})
	require.NoError(t, err)
	require.Equal(t, "660", bal.GetAvailable()) // 1000 - 100 - 240 = 660
	assertReconciledClean(t, base, startTime)
}

// TestCancelMyVPNOrderLIFOAndAsyncAndIdempotency 验证工单 #5：
// - ListMyOrders/GetMyOrder 批量回填 Cancelable/CancelAction 与 VPN 降级容错
// - LIFO / CANCEL_DOWNGRADE_FIRST / CANCEL_TOO_LATE 拒绝错误码映射
// - CANCELLED 同步单事务置 NotDelivered + 退回积分 + 并发/重复调用防二次退款
// - CANCELLING 返回 REFUND_PENDING（不提前退款）并在 Worker 轮询到 NotDelivered 后收口退款
func TestCancelMyVPNOrderLIFOAndAsyncAndIdempotency(t *testing.T) {
	startTime := domain.Now().UTC()
	base, s, state, providers, basicSKU, _, _ := setupVPNUpgradeServer(t)
	buyer := actor(28)
	fund(t, s, 28, "500", "fund_cancel_vpn_01")

	orderResp, err := s.Redeem(buyer, redeemRequest(t, s, basicSKU, "redeem_cancel_01"))
	require.NoError(t, err)
	orderID := orderResp.GetOrder().GetId()
	taskID := orderResp.GetFulfillment().GetId()

	worker := servicefulfillment.Worker{DB: base.db, Tenant: "shop", Providers: providers}
	require.NoError(t, base.db.Exec("UPDATE blade_commerce_fulfillment_task SET next_attempt = ? WHERE tenant_id = ? AND id = ?",
		time.Now().UTC().Add(-time.Minute), "shop", taskID).Error)
	_, err = worker.DispatchOne(t.Context())
	require.NoError(t, err)

	// 1. GetBuyerFulfillmentActions 回填与降级容错
	state.mu.Lock()
	state.actions = func(req *fv1.GetBuyerFulfillmentActionsRequest) (*fv1.GetBuyerFulfillmentActionsResponse, error) {
		return &fv1.GetBuyerFulfillmentActionsResponse{
			Actions: []*fv1.BuyerFulfillmentAction{{
				FulfillmentId: taskID,
				Cancelable:    true,
				CancelAction:  "cancel_renewal",
			}},
		}, nil
	}
	state.mu.Unlock()

	listRes, err := s.ListMyOrders(buyer, &cv1.OrderListRequest{})
	require.NoError(t, err)
	require.Len(t, listRes.GetRecords(), 1)
	require.True(t, listRes.GetRecords()[0].GetCancelable())
	require.Equal(t, "cancel_renewal", listRes.GetRecords()[0].GetCancelAction())

	// VPN 异常时优雅降级不阻断订单列表
	state.mu.Lock()
	state.actions = func(*fv1.GetBuyerFulfillmentActionsRequest) (*fv1.GetBuyerFulfillmentActionsResponse, error) {
		return nil, status.Error(codes.Unavailable, "vpn unavailable")
	}
	state.mu.Unlock()
	degraded, err := s.GetMyOrder(buyer, &cv1.IDRequest{Id: orderID})
	require.NoError(t, err)
	require.Equal(t, orderID, degraded.GetOrder().GetId())

	// 2. REJECTED 各类错误码映射（含 VPN 实际返回的全量 FailureCode）
	for _, tc := range []struct {
		reason string
		code   int
	}{
		{"LIFO_REQUIRED", xerr.CommerceVPNLIFORequired},
		{"must_cancel_latest_renewal_first", xerr.CommerceVPNLIFORequired},
		{"must_cancel_latest_first", xerr.CommerceVPNLIFORequired},
		{"cancel_downgrade_first", xerr.CommerceVPNCancelDowngradeFirst},
		{"pending_renewals_must_refund", xerr.CommerceVPNPendingRenewalsRequired},
		{"upgrade_credit_locked", xerr.CommerceUpgradeCreditRefundBlocked},
		{"account_pending", xerr.CommerceConflict},
		{"account_deleted", xerr.CommerceVPNAccountDeleted},
		{"admin_account_deleted", xerr.CommerceVPNAccountDeleted},
		{"cancel_too_late", xerr.CommerceVPNCancelTooLate},
	} {
		reason := tc.reason
		state.mu.Lock()
		state.cancel = func(req *fv1.CancelFulfillmentRequest) (*fv1.CancelFulfillmentResult, error) {
			return &fv1.CancelFulfillmentResult{
				FulfillmentId: req.GetFulfillmentId(),
				Status:        fv1.CancelStatus_REJECTED,
				FailureCode:   reason,
			}, nil
		}
		state.mu.Unlock()
		_, cErr := s.CancelMyVPNOrder(buyer, &cv1.CancelMyVPNOrderRequest{OrderId: orderID})
		wantCode(t, cErr, tc.code)
	}

	// 3. CANCELLED 同步单事务退款 + 并发/重复幂等防二次退款
	state.mu.Lock()
	state.cancel = func(req *fv1.CancelFulfillmentRequest) (*fv1.CancelFulfillmentResult, error) {
		return &fv1.CancelFulfillmentResult{
			FulfillmentId: req.GetFulfillmentId(),
			Status:        fv1.CancelStatus_CANCELLED,
			CancelAction:  "cancel_renewal",
		}, nil
	}
	state.mu.Unlock()

	cancelRes, err := s.CancelMyVPNOrder(buyer, &cv1.CancelMyVPNOrderRequest{OrderId: orderID})
	require.NoError(t, err)
	require.Equal(t, "CANCELLED", cancelRes.GetCancelStatus())
	require.Equal(t, "REFUNDED", cancelRes.GetSettlementStatus())
	require.Equal(t, "100", cancelRes.GetRefundPoints())

	// 重复调用不得二次退款也不必再次请求 VPN CancelFulfillment
	beforeCalls := state.cancelCalls.Load()
	idempRes, err := s.CancelMyVPNOrder(buyer, &cv1.CancelMyVPNOrderRequest{OrderId: orderID})
	require.NoError(t, err)
	require.Equal(t, "CANCELLED", idempRes.GetCancelStatus())
	require.Equal(t, "REFUNDED", idempRes.GetSettlementStatus())
	require.Equal(t, beforeCalls, state.cancelCalls.Load())

	bal, err := s.GetMyAsset(buyer, &cv1.Empty{})
	require.NoError(t, err)
	require.Equal(t, "500", bal.GetAvailable())
	var refundCount int64
	require.NoError(t, base.db.Table("blade_commerce_asset_entry").Where("tenant_id = ? AND source_type = ? AND source_id = ?", "shop", "REVERSAL", taskID).Count(&refundCount).Error)
	require.Equal(t, int64(1), refundCount)

	// 4. CANCELLING 异步取消流：先返回 REFUND_PENDING（不提前退款），Worker 轮询到 NotDelivered 后完成退款
	order2Resp, err := s.Redeem(buyer, redeemRequest(t, s, basicSKU, "redeem_cancel_async_02"))
	require.NoError(t, err)
	order2ID := order2Resp.GetOrder().GetId()
	task2ID := order2Resp.GetFulfillment().GetId()
	require.NoError(t, base.db.Exec("UPDATE blade_commerce_fulfillment_task SET next_attempt = ? WHERE tenant_id = ? AND id = ?",
		time.Now().UTC().Add(-time.Minute), "shop", task2ID).Error)
	_, err = worker.DispatchOne(t.Context())
	require.NoError(t, err)

	state.mu.Lock()
	state.cancel = func(req *fv1.CancelFulfillmentRequest) (*fv1.CancelFulfillmentResult, error) {
		return &fv1.CancelFulfillmentResult{
			FulfillmentId: req.GetFulfillmentId(),
			Status:        fv1.CancelStatus_CANCELLING,
			CancelAction:  "cancel_renewal",
		}, nil
	}
	state.get = func(req *fv1.GetFulfillmentRequest) (*fv1.FulfillmentResult, error) {
		return &fv1.FulfillmentResult{
			FulfillmentId: req.GetFulfillmentId(),
			Status:        fv1.FulfillmentStatus_FULFILLMENT_STATUS_NOT_DELIVERED,
			FailureCode:   "buyer_cancelled",
		}, nil
	}
	state.mu.Unlock()

	asyncRes, err := s.CancelMyVPNOrder(buyer, &cv1.CancelMyVPNOrderRequest{OrderId: order2ID})
	require.NoError(t, err)
	require.Equal(t, "CANCELLING", asyncRes.GetCancelStatus())
	require.Equal(t, "REFUND_PENDING", asyncRes.GetSettlementStatus())

	bal, err = s.GetMyAsset(buyer, &cv1.Empty{})
	require.NoError(t, err)
	require.Equal(t, "400", bal.GetAvailable(), "CANCELLING 状态绝对不得提前退款")

	// Worker 轮询到 VPN 已确认取消 NotDelivered -> 清除 resource_id 并执行退款
	require.NoError(t, base.db.Exec("UPDATE blade_commerce_fulfillment_task SET next_attempt = ? WHERE tenant_id = ? AND id = ?",
		time.Now().UTC().Add(-time.Minute), "shop", task2ID).Error)
	found, err := worker.DispatchOne(t.Context())
	require.NoError(t, err)
	require.True(t, found)

	bal, err = s.GetMyAsset(buyer, &cv1.Empty{})
	require.NoError(t, err)
	require.Equal(t, "500", bal.GetAvailable())

	// 再次调用 CancelMyVPNOrder 对已退款单幂等返回 CANCELLED / REFUNDED
	finalRes, err := s.CancelMyVPNOrder(buyer, &cv1.CancelMyVPNOrderRequest{OrderId: order2ID})
	require.NoError(t, err)
	require.Equal(t, "CANCELLED", finalRes.GetCancelStatus())
	require.Equal(t, "REFUNDED", finalRes.GetSettlementStatus())

	// 5. 纵深防御：即使旧版 VPN 在 GetFulfillment 返回 Delivered + CancelState="cancelled"，Worker 仍必须立即转为 NotDelivered 并退款
	order3Resp, err := s.Redeem(buyer, redeemRequest(t, s, basicSKU, "redeem_cancel_async_03"))
	require.NoError(t, err)
	order3ID := order3Resp.GetOrder().GetId()
	task3ID := order3Resp.GetFulfillment().GetId()
	require.NoError(t, base.db.Exec("UPDATE blade_commerce_fulfillment_task SET next_attempt = ? WHERE tenant_id = ? AND id = ?",
		time.Now().UTC().Add(-time.Minute), "shop", task3ID).Error)
	_, err = worker.DispatchOne(t.Context())
	require.NoError(t, err)

	state.mu.Lock()
	state.cancel = func(req *fv1.CancelFulfillmentRequest) (*fv1.CancelFulfillmentResult, error) {
		return &fv1.CancelFulfillmentResult{
			FulfillmentId: req.GetFulfillmentId(),
			Status:        fv1.CancelStatus_CANCELLING,
			CancelAction:  "cancel_renewal",
		}, nil
	}
	state.get = func(req *fv1.GetFulfillmentRequest) (*fv1.FulfillmentResult, error) {
		return &fv1.FulfillmentResult{
			FulfillmentId: req.GetFulfillmentId(),
			Status:        fv1.FulfillmentStatus_FULFILLMENT_STATUS_DELIVERED,
			ResourceId:    "1001",
			CancelState:   "cancelled",
		}, nil
	}
	state.mu.Unlock()

	async3Res, err := s.CancelMyVPNOrder(buyer, &cv1.CancelMyVPNOrderRequest{OrderId: order3ID})
	require.NoError(t, err)
	require.Equal(t, "CANCELLING", async3Res.GetCancelStatus())

	require.NoError(t, base.db.Exec("UPDATE blade_commerce_fulfillment_task SET next_attempt = ? WHERE tenant_id = ? AND id = ?",
		time.Now().UTC().Add(-time.Minute), "shop", task3ID).Error)
	found, err = worker.DispatchOne(t.Context())
	require.NoError(t, err)
	require.True(t, found)

	bal, err = s.GetMyAsset(buyer, &cv1.Empty{})
	require.NoError(t, err)
	require.Equal(t, "500", bal.GetAvailable())

	assertReconciledClean(t, base, startTime)
}

// TestVPNUpgradePreviewOnly_ZeroPayableWhenBalanceDisabled_AndChainedCredit 验证：
// 1. PreviewOnly=true 不落库报价单且不返回确认串；
// 2. balance_pay_enabled=false 时 0 元全额折抵升级仍可通过，实付>0 升级与普通商品仍返回 48237；
// 3. A -> B（部分折抵及 0 元折抵）-> C 链式升级使用 OriginalPoints 作为折抵基数。
func TestVPNUpgradePreviewOnly_ZeroPayableWhenBalanceDisabled_AndChainedCredit(t *testing.T) {
	startTime := domain.Now().UTC()
	base, s, state, providers, basicSKU, proSKU, cheapSKU := setupVPNUpgradeServer(t)
	worker := servicefulfillment.Worker{DB: base.db, Tenant: "shop", Providers: providers}
	buyer := actor(38)
	fund(t, s, 38, "1000", "fund_chain_upgrade_01")

	basicResp, err := s.Redeem(buyer, redeemRequest(t, s, basicSKU, "redeem_chain_basic_01"))
	require.NoError(t, err)
	basicOrderID := basicResp.GetOrder().GetId()
	require.NoError(t, base.db.Exec("UPDATE blade_commerce_fulfillment_task SET next_attempt = ? WHERE tenant_id = ? AND id = ?",
		time.Now().UTC().Add(-time.Minute), "shop", basicResp.GetFulfillment().GetId()).Error)
	_, err = worker.DispatchOne(t.Context())
	require.NoError(t, err)

	// 1. preview_only=true 不插入 blade_commerce_upgrade_quote，Confirmation 为空且 QuoteExpiresAt=0
	state.mu.Lock()
	state.preview = func(req *fv1.PreviewPurchaseRequest) (*fv1.PurchasePreview, error) {
		if req.GetBuyerId() == "39" {
			return &fv1.PurchasePreview{
				Terms:        &fv1.PurchaseTerms{Action: "activate"},
				Version:      memberVersion(req.GetVersionId()),
				DurationDays: 30,
			}, nil
		}
		return &fv1.PurchasePreview{
			Terms: &fv1.PurchaseTerms{
				Action: "upgrade",
				Upgrade: &fv1.UpgradeTerms{
					SourceSubscriptionId: "3001",
					SourceOrderId:        basicOrderID,
					SourceTier:           1,
					TargetTier:           2,
					SourceStartsAt:       1000,
					SourceExpiresAt:      3500, // 60% 残值 = 60
					PreviewedAt:          2000,
					SourceQuotaBytes:     10000,
					SourceUsedBytes:      4000,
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

	var beforeQuotes int64
	require.NoError(t, base.db.Table("blade_commerce_upgrade_quote").Count(&beforeQuotes).Error)
	roPreview, err := s.PreviewShopPurchase(buyer, &cv1.ShopPurchasePreviewRequest{SkuId: proSKU, PreviewOnly: true})
	require.NoError(t, err)
	require.Equal(t, "60", roPreview.GetUpgradeCredit().GetCreditPoints())
	require.Equal(t, "240", roPreview.GetPayablePoints())
	require.Empty(t, roPreview.GetConfirmation())
	require.Zero(t, roPreview.GetQuoteExpiresAt())
	var afterROQuotes int64
	require.NoError(t, base.db.Table("blade_commerce_upgrade_quote").Count(&afterROQuotes).Error)
	require.Equal(t, beforeQuotes, afterROQuotes)

	// 正常预览写入报价单
	bPreview, err := s.PreviewShopPurchase(buyer, &cv1.ShopPurchasePreviewRequest{SkuId: proSKU})
	require.NoError(t, err)
	require.Len(t, bPreview.GetConfirmation(), 64)
	require.Greater(t, bPreview.GetQuoteExpiresAt(), int64(0))
	var afterWriteQuotes int64
	require.NoError(t, base.db.Table("blade_commerce_upgrade_quote").Count(&afterWriteQuotes).Error)
	require.Equal(t, beforeQuotes+1, afterWriteQuotes)

	// A -> B（原价 300，折抵 60，实付 240）
	bRedeem, err := s.Redeem(buyer, &cv1.RedeemRequest{
		SkuId: proSKU, Quantity: 1, SaleRevision: bPreview.GetSaleRevision(),
		SettlementMethod: "POINTS", RequestId: "redeem_chain_b_01", Confirmation: bPreview.GetConfirmation(),
	})
	require.NoError(t, err)
	bOrderID := bRedeem.GetOrder().GetId()
	require.NoError(t, base.db.Exec("UPDATE blade_commerce_fulfillment_task SET next_attempt = ? WHERE tenant_id = ? AND id = ?",
		time.Now().UTC().Add(-time.Minute), "shop", bRedeem.GetFulfillment().GetId()).Error)
	_, err = worker.DispatchOne(t.Context())
	require.NoError(t, err)

	// 2. B -> C 链式升级：按 B 的 OriginalPoints(300) 计算 50% 残值应得 150，而非按实付 240 得 120
	state.mu.Lock()
	state.preview = func(req *fv1.PreviewPurchaseRequest) (*fv1.PurchasePreview, error) {
		if req.GetBuyerId() == "39" {
			return &fv1.PurchasePreview{
				Terms:        &fv1.PurchaseTerms{Action: "activate"},
				Version:      memberVersion(req.GetVersionId()),
				DurationDays: 30,
			}, nil
		}
		return &fv1.PurchasePreview{
			Terms: &fv1.PurchaseTerms{
				Action: "upgrade",
				Upgrade: &fv1.UpgradeTerms{
					SourceSubscriptionId: "3002",
					SourceOrderId:        bOrderID,
					SourceTier:           2,
					TargetTier:           3,
					SourceStartsAt:       1000,
					SourceExpiresAt:      3000, // 50% 残值
					PreviewedAt:          2000,
					SourceQuotaBytes:     10000,
					SourceUsedBytes:      5000,
				},
			},
			CurrentTier:     2,
			TargetTier:      3,
			CurrentPlanName: "专业版",
			Version:         memberVersion(req.GetVersionId()),
			DurationDays:    30,
		}, nil
	}
	state.mu.Unlock()

	cPreview, err := s.PreviewShopPurchase(buyer, &cv1.ShopPurchasePreviewRequest{SkuId: proSKU, PreviewOnly: true})
	require.NoError(t, err)
	require.Equal(t, "300", cPreview.GetUpgradeCredit().GetSourcePaidPoints())
	require.Equal(t, "150", cPreview.GetUpgradeCredit().GetCreditPoints())

	// 3. 关闭余额支付策略（balance_pay_enabled = 0）后：
	// - 实付 > 0 的升级与普通新购必须被 48237 拦截；
	// - 0 实付全额折抵升级仍允许完成，且链式继续升级时同样按 OriginalPoints(50) 计算。
	require.NoError(t, base.db.Exec(`CREATE TABLE IF NOT EXISTS blade_commerce_payment_policy (
		id INTEGER PRIMARY KEY,
		balance_pay_enabled INTEGER NOT NULL DEFAULT 1,
		balance_pay_sort INTEGER NOT NULL DEFAULT 0,
		combo_pay_enabled INTEGER NOT NULL DEFAULT 1,
		default_method TEXT NOT NULL DEFAULT 'AUTO',
		revision INTEGER NOT NULL DEFAULT 1,
		tenant_id TEXT NOT NULL,
		create_user INTEGER NOT NULL DEFAULT 0,
		create_dept INTEGER NOT NULL DEFAULT 0,
		create_time DATETIME NOT NULL,
		update_user INTEGER NOT NULL DEFAULT 0,
		update_time DATETIME NOT NULL,
		status INTEGER NOT NULL DEFAULT 1,
		is_deleted INTEGER NOT NULL DEFAULT 0
	)`).Error)
	now := domain.Now()
	require.NoError(t, base.db.Exec(`INSERT INTO blade_commerce_payment_policy
		(id, balance_pay_enabled, balance_pay_sort, combo_pay_enabled, default_method, revision, tenant_id, create_time, update_time, status, is_deleted)
		VALUES (9801, 0, 0, 0, 'AUTO', 1, 'shop', ?, ?, 1, 0)`, now, now).Error)

	// 普通商品新购被 48237 拦截
	_, err = s.Redeem(actor(39), redeemRequest(t, s, basicSKU, "redeem_disabled_normal_01"))
	wantCode(t, err, xerr.CommerceBalancePayDisabled)

	// 实付 > 0 的升级被 48237 拦截
	cPayableQuote, err := s.PreviewShopPurchase(buyer, &cv1.ShopPurchasePreviewRequest{SkuId: proSKU})
	require.NoError(t, err)
	_, err = s.Redeem(buyer, &cv1.RedeemRequest{
		SkuId: proSKU, Quantity: 1, SaleRevision: cPayableQuote.GetSaleRevision(),
		SettlementMethod: "POINTS", RequestId: "redeem_disabled_payable_up_01", Confirmation: cPayableQuote.GetConfirmation(),
	})
	wantCode(t, err, xerr.CommerceBalancePayDisabled)

	// 0 实付全额折抵升级成功（原价 50，折抵 50，实付 0）
	zeroQuote, err := s.PreviewShopPurchase(buyer, &cv1.ShopPurchasePreviewRequest{SkuId: cheapSKU})
	require.NoError(t, err)
	require.Equal(t, "0", zeroQuote.GetPayablePoints())
	require.Equal(t, "50", zeroQuote.GetUpgradeCredit().GetCreditPoints())

	zeroRedeem, err := s.Redeem(buyer, &cv1.RedeemRequest{
		SkuId: cheapSKU, Quantity: 1, SaleRevision: zeroQuote.GetSaleRevision(),
		SettlementMethod: "POINTS", RequestId: "redeem_disabled_zero_up_01", Confirmation: zeroQuote.GetConfirmation(),
	})
	require.NoError(t, err)
	require.Equal(t, "0", zeroRedeem.GetOrder().GetTotalPoints())
	require.Equal(t, "50", zeroRedeem.GetOrder().GetOriginalPoints())
	require.Equal(t, "50", zeroRedeem.GetOrder().GetCreditPoints())
	require.NoError(t, base.db.Exec("UPDATE blade_commerce_fulfillment_task SET next_attempt = ? WHERE tenant_id = ? AND id = ?",
		time.Now().UTC().Add(-time.Minute), "shop", zeroRedeem.GetFulfillment().GetId()).Error)
	_, err = worker.DispatchOne(t.Context())
	require.NoError(t, err)

	// 基于 0 元升档订单继续升档，应按 OriginalPoints=50 计算残值（50% = 25）
	state.mu.Lock()
	state.preview = func(req *fv1.PreviewPurchaseRequest) (*fv1.PurchasePreview, error) {
		if req.GetBuyerId() == "39" {
			return &fv1.PurchasePreview{
				Terms:        &fv1.PurchaseTerms{Action: "activate"},
				Version:      memberVersion(req.GetVersionId()),
				DurationDays: 30,
			}, nil
		}
		return &fv1.PurchasePreview{
			Terms: &fv1.PurchaseTerms{
				Action: "upgrade",
				Upgrade: &fv1.UpgradeTerms{
					SourceSubscriptionId: "3003",
					SourceOrderId:        zeroRedeem.GetOrder().GetId(),
					SourceTier:           2,
					TargetTier:           3,
					SourceStartsAt:       1000,
					SourceExpiresAt:      3000,
					PreviewedAt:          2000,
					SourceQuotaBytes:     10000,
					SourceUsedBytes:      5000,
				},
			},
			CurrentTier:     2,
			TargetTier:      3,
			CurrentPlanName: "超值升档版",
			Version:         memberVersion(req.GetVersionId()),
			DurationDays:    30,
		}, nil
	}
	state.mu.Unlock()
	afterZeroPreview, err := s.PreviewShopPurchase(buyer, &cv1.ShopPurchasePreviewRequest{SkuId: proSKU, PreviewOnly: true})
	require.NoError(t, err)
	require.Equal(t, "50", afterZeroPreview.GetUpgradeCredit().GetSourcePaidPoints())
	require.Equal(t, "25", afterZeroPreview.GetUpgradeCredit().GetCreditPoints())

	assertReconciledClean(t, base, startTime)
}
