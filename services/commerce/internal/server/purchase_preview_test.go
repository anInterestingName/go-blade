// Package server 验证 VPN 购买预览与积分结算的真实业务入口。
package server

import (
	"context"
	"strings"
	"testing"
	"time"

	cv1 "github.com/go-blade/api/proto/commerce/v1"
	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/config"
	"github.com/go-blade/services/commerce/internal/servicefulfillment"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// TestVPNPurchasePreview 验证新旧客户端的成交确认和延迟核实退款。
func TestVPNPurchasePreview(t *testing.T) {
	exerciseVPNPurchasePreview(t, service(t, sqliteDB(t)))
}

func exerciseVPNPurchasePreview(t *testing.T, base *Server) {
	t.Helper()
	provider, client := membershipRPC(t)
	providers := servicefulfillment.Providers{
		config.VPNProviderCode: {
			Config: config.FulfillmentProvider{TenantIDs: []string{"shop"}},
			Client: fulfillment.NewClient(client, []string{"shop"}),
			Settings: salesSettingReader(func(context.Context, settings.ReadMode) (bool, error) {
				return true, nil
			}),
		},
	}
	s := NewWithProviders(base.db, "shop", base.inventory.Keys, nil, base.policy, providers)
	admin, buyer := actor(7), actor(8)
	cat, err := s.SaveCategory(admin, &cv1.SaveCategoryRequest{Name: "VPN", Status: 1})
	require.NoError(t, err)
	product, err := s.SaveProduct(admin, &cv1.SaveProductRequest{CategoryId: cat.Id, Code: "vpn-product", Name: "VPN", DeliveryType: "SERVICE"})
	require.NoError(t, err)
	sku, err := s.SaveSKU(admin, &cv1.SaveSKURequest{
		ProductId: product.Id, Code: "vpn-sku", Name: "VPN", PointsPrice: "10", Status: 1,
		ProviderCode: config.VPNProviderCode, EntitlementVersionId: "member-v1",
	})
	require.NoError(t, err)
	_, err = s.SetProductStatus(admin, &cv1.SetProductStatusRequest{Id: product.Id, LockVersion: product.LockVersion, Status: 2})
	require.NoError(t, err)
	fund(t, s, 8, "30", "fund_vpn_quote_0001")
	detail, err := s.GetShopProduct(buyer, &cv1.IDRequest{Id: product.Id})
	require.NoError(t, err)
	require.True(t, detail.GetSkus()[0].GetVpnPurchasePreview())
	require.Empty(t, detail.GetSkus()[0].GetProviderCode())
	list, err := s.ListShopProducts(buyer, &cv1.ProductListRequest{})
	require.NoError(t, err)
	require.True(t, list.GetRecords()[0].GetServiceSkus()[0].GetVpnPurchasePreview())
	quoteRequest := &cv1.ShopPurchasePreviewRequest{SkuId: sku.Id}
	_, err = s.PreviewShopPurchase(tenant.WithTenant(buyer, "other"), quoteRequest)
	wantCode(t, err, xerr.Unauthorized)
	forbidden := NewWithProviders(base.db, "shop", base.inventory.Keys, nil, testPolicy{deny: true}, providers)
	_, err = forbidden.PreviewShopPurchase(buyer, quoteRequest)
	wantCode(t, err, xerr.Forbidden)

	checkFunds := func(expected string, orderCount int64) {
		t.Helper()
		balance, err := s.GetMyAsset(buyer, &cv1.Empty{})
		require.NoError(t, err)
		require.Equal(t, expected, balance.GetAvailable())
		orders, err := s.ListMyOrders(buyer, &cv1.OrderListRequest{})
		require.NoError(t, err)
		require.Equal(t, orderCount, orders.GetTotal())
		entries, err := s.ListMyEntries(buyer, &cv1.EntryListRequest{SourceType: "REDEMPTION"})
		require.NoError(t, err)
		require.Equal(t, orderCount, entries.GetTotal())
		for _, table := range []string{"blade_commerce_order", "blade_commerce_fulfillment_task"} {
			var count int64
			require.NoError(t, base.db.Table(table).Where("tenant_id = ?", "shop").Count(&count).Error)
			require.Equal(t, orderCount, count)
		}
	}
	activated, err := s.PreviewShopPurchase(buyer, quoteRequest)
	require.NoError(t, err)
	require.Equal(t, "activate", activated.GetAction())
	require.Equal(t, "10", activated.GetPointsPrice())
	require.Equal(t, detail.GetSkus()[0].GetSaleRevision(), activated.GetSaleRevision())
	require.Equal(t, "member-v1", activated.GetVersionId())
	require.Equal(t, int32(30), activated.GetDurationDays())
	require.Equal(t, "0", activated.GetQuotaBytes())
	require.Len(t, activated.GetConfirmation(), 64)
	provider.store.mu.Lock()
	previewedBuyer := provider.store.lastPreview.GetBuyerId()
	provider.store.mu.Unlock()
	require.Equal(t, "8", previewedBuyer)
	checkFunds("30", 0)
	rd := &cv1.RedeemRequest{
		SkuId: sku.Id, Quantity: 1, SaleRevision: activated.GetSaleRevision(),
		SettlementMethod: "POINTS", RequestId: "redeem_vpn_quote_01",
	}
	staleRevision := cloneRedeem(rd)
	staleRevision.SaleRevision = "999"
	_, err = s.Redeem(buyer, staleRevision)
	wantCode(t, err, xerr.CommerceSaleChanged)
	extraQuantity := cloneRedeem(rd)
	extraQuantity.Quantity = 2
	_, err = s.Redeem(buyer, extraQuantity)
	wantCode(t, err, xerr.RequestParamError)
	period := &fv1.Reservation{StartsAt: 1800000000, ExpiresAt: 1802592000}
	terms := &fv1.PurchaseTerms{Action: "renew", Period: period}
	setPreview := func(preview *fv1.PurchasePreview, err error) {
		provider.store.mu.Lock()
		defer provider.store.mu.Unlock()
		provider.store.preview, provider.store.previewErr = preview, err
	}
	setPreview(&fv1.PurchasePreview{Reason: "plan_conflict", CommittedUntil: period.GetStartsAt()}, nil)
	blocked, err := s.PreviewShopPurchase(buyer, quoteRequest)
	require.NoError(t, err)
	require.Equal(t, "plan_conflict", blocked.GetReason())
	require.Equal(t, period.GetStartsAt(), blocked.GetCommittedUntil())
	require.Empty(t, blocked.GetConfirmation())
	_, err = s.Redeem(buyer, rd) // 旧客户端跳过预览也必须拦截。
	wantCode(t, err, xerr.CommerceVPNPlanConflict)
	setPreview(&fv1.PurchasePreview{Reason: "account_frozen"}, nil)
	frozenPreview, err := s.PreviewShopPurchase(buyer, quoteRequest)
	require.NoError(t, err)
	require.Equal(t, "account_frozen", frozenPreview.GetReason())
	require.Empty(t, frozenPreview.GetConfirmation())
	_, err = s.Redeem(buyer, rd)
	wantCode(t, err, xerr.CommerceVPNAccountFrozen)
	setPreview(&fv1.PurchasePreview{Reason: "subscription_pending"}, nil)
	_, err = s.Redeem(buyer, rd)
	wantCode(t, err, xerr.CommerceUnavailable)
	setPreview(nil, status.Error(codes.Unavailable, "模拟面板暂不可确认"))
	_, err = s.Redeem(buyer, rd)
	wantCode(t, err, xerr.CommerceUnavailable)

	setPreview(&fv1.PurchasePreview{Terms: terms, CommittedUntil: period.GetStartsAt(), DurationDays: 30, QuotaBytes: 500}, nil)
	rd.Confirmation = activated.GetConfirmation()
	_, err = s.Redeem(buyer, rd)
	wantCode(t, err, xerr.CommerceSaleChanged)
	renewal, err := s.PreviewShopPurchase(buyer, quoteRequest)
	require.NoError(t, err)
	require.Equal(t, "renew", renewal.GetAction())
	require.Equal(t, period.GetExpiresAt(), renewal.GetExpiresAt())
	require.Equal(t, "500", renewal.GetQuotaBytes())
	require.NotEqual(t, activated.GetConfirmation(), renewal.GetConfirmation())
	checkFunds("30", 0)
	rd.Confirmation = renewal.GetConfirmation()
	order, err := s.Redeem(buyer, rd)
	require.NoError(t, err)
	checkFunds("20", 1)
	setPreview(nil, status.Error(codes.Unavailable, "同号回放优先于当前服务资格"))
	replayed, err := s.Redeem(buyer, rd)
	require.NoError(t, err)
	require.Equal(t, order.GetOrder().GetId(), replayed.GetOrder().GetId())
	changed := cloneRedeem(rd)
	changed.Confirmation = strings.Repeat("f", 64)
	_, err = s.Redeem(buyer, changed)
	wantCode(t, err, xerr.CommerceRequestConflict)

	provider.store.mu.Lock()
	provider.store.submitReason = "purchase_terms_changed"
	provider.store.mu.Unlock()
	worker := servicefulfillment.Worker{DB: base.db, Tenant: "shop", Providers: providers}
	dispatch := func() {
		t.Helper()
		worked, err := worker.DispatchOne(t.Context())
		require.NoError(t, err)
		require.True(t, worked)
	}
	dispatch() // VPN 已明确失败，但传输超时，必须按原履约 ID 回查后才能退款。
	checkFunds("20", 1)
	provider.store.mu.Lock()
	persisted := provider.store.records["shop:"+order.GetFulfillment().GetId()].request
	provider.store.mu.Unlock()
	require.True(t, proto.Equal(terms, persisted.GetPurchaseTerms()))
	require.Equal(t, order.GetOrder().GetId(), persisted.GetOrderId())
	require.NoError(t, base.db.Exec("UPDATE blade_commerce_fulfillment_task SET next_attempt = ? WHERE tenant_id = ? AND id = ?",
		time.Now().UTC().Add(-time.Minute), "shop", order.GetFulfillment().GetId()).Error)
	dispatch()
	checkFunds("30", 1)
	replayed, err = s.Redeem(buyer, rd)
	require.NoError(t, err)
	require.Equal(t, "REFUNDED", replayed.GetOrder().GetSettlementStatus())
	entries, err := s.ListMyEntries(buyer, &cv1.EntryListRequest{SourceType: "REVERSAL"})
	require.NoError(t, err)
	require.Len(t, entries.GetRecords(), 1)
	worked, err := worker.DispatchOne(t.Context())
	require.NoError(t, err)
	require.False(t, worked)
}
