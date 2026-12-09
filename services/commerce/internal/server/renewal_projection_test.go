// Package server 验证 VPN 预约在本人订单以及持久履约任务中的真实数据路径。
package server

import (
	"context"
	"testing"
	"time"

	cv1 "github.com/go-blade/api/proto/commerce/v1"
	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/config"
	"github.com/go-blade/services/commerce/internal/servicefulfillment"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type reservedVPNClient struct {
	fv1.FulfillmentServiceClient
	period  *fv1.Reservation
	result  *fv1.FulfillmentResult
	submit  *fv1.SubmitFulfillmentRequest
	pollErr error
}

// GetEntitlementVersion 返回成交快照使用的已发布权益版本。
func (c *reservedVPNClient) GetEntitlementVersion(_ context.Context, in *fv1.GetEntitlementVersionRequest, _ ...grpc.CallOption) (*fv1.EntitlementVersion, error) {
	return memberVersion(in.GetVersionId()), nil
}

// PreviewPurchase 返回已确认的同套餐接续时间与版本。
func (c *reservedVPNClient) PreviewPurchase(_ context.Context, in *fv1.PreviewPurchaseRequest, _ ...grpc.CallOption) (*fv1.PurchasePreview, error) {
	return &fv1.PurchasePreview{
		Terms:          &fv1.PurchaseTerms{Action: "renew", Period: c.period},
		CommittedUntil: c.period.GetStartsAt(), Version: memberVersion(in.GetVersionId()), DurationDays: 30,
	}, nil
}

// SubmitFulfillment 受理并返回预约数据，使用与预约开始时间不同的回查时间。
func (c *reservedVPNClient) SubmitFulfillment(_ context.Context, in *fv1.SubmitFulfillmentRequest, _ ...grpc.CallOption) (*fv1.FulfillmentResult, error) {
	c.submit = proto.Clone(in).(*fv1.SubmitFulfillmentRequest)
	c.result = &fv1.FulfillmentResult{FulfillmentId: in.GetFulfillmentId(), Status: fulfillment.Processing,
		Reservation: c.period, NextCheckAt: c.period.GetStartsAt() + 7}
	return c.result, nil
}

// GetFulfillment 返回当前持久预约及结论。
func (c *reservedVPNClient) GetFulfillment(_ context.Context, _ *fv1.GetFulfillmentRequest, _ ...grpc.CallOption) (*fv1.FulfillmentResult, error) {
	return c.result, c.pollErr
}

// GetBuyerFulfillmentActions 返回空的买家履约可操作状态。
func (c *reservedVPNClient) GetBuyerFulfillmentActions(_ context.Context, _ *fv1.GetBuyerFulfillmentActionsRequest, _ ...grpc.CallOption) (*fv1.GetBuyerFulfillmentActionsResponse, error) {
	return &fv1.GetBuyerFulfillmentActionsResponse{}, nil
}

// TestVPNOrderRenewalProjection 验证从成交约定到预约回查、生效及失去联系时的订单进度。
func TestVPNOrderRenewalProjection(t *testing.T) {
	exerciseVPNOrderRenewalProjection(t, service(t, sqliteDB(t)))
}

func exerciseVPNOrderRenewalProjection(t *testing.T, base *Server) {
	t.Helper()
	now := time.Now().UTC()
	client := &reservedVPNClient{period: &fv1.Reservation{StartsAt: now.Add(time.Hour).Unix(), ExpiresAt: now.Add(time.Hour).Unix() + 30*86400}}
	providers := servicefulfillment.Providers{config.VPNProviderCode: {
		Config:   config.FulfillmentProvider{Name: "VPN", TenantIDs: []string{"shop"}},
		Client:   fulfillment.NewClient(client, []string{"shop"}),
		Settings: salesSettingReader(func(context.Context, settings.ReadMode) (bool, error) { return true, nil }),
	}}
	s := NewWithProviders(base.db, "shop", base.inventory.Keys, nil, base.policy, providers)
	admin, buyer := actor(7), actor(8)
	category, err := s.SaveCategory(admin, &cv1.SaveCategoryRequest{Name: "Renewal projection", Status: 1})
	require.NoError(t, err)
	product, err := s.SaveProduct(admin, &cv1.SaveProductRequest{
		CategoryId: category.GetId(), Code: "renewal-projection", Name: "VPN", DeliveryType: "SERVICE",
	})
	require.NoError(t, err)
	sku, err := s.SaveSKU(admin, &cv1.SaveSKURequest{
		ProductId: product.GetId(), Code: "renew-projection", Name: "30 天", PointsPrice: "10",
		Status: 1, ProviderCode: config.VPNProviderCode, EntitlementVersionId: "member-v1",
	})
	require.NoError(t, err)
	_, err = s.SetProductStatus(admin, &cv1.SetProductStatusRequest{Id: product.GetId(), LockVersion: product.GetLockVersion(), Status: 2})
	require.NoError(t, err)
	fund(t, s, 8, "30", "renewal_projection_fund")
	req := redeemRequest(t, s, sku.GetId(), "renewal_projection_order")
	order, err := s.Redeem(buyer, req)
	require.NoError(t, err)
	require.Equal(t, "DISPATCH_PENDING", order.GetOrder().GetFulfillmentStatus())
	require.Equal(t, "PENDING_CONFIRMATION", order.GetOrder().GetRenewalStatus())
	require.Nil(t, order.GetOrder().GetReservation())
	orderID, taskID := order.GetOrder().GetId(), order.GetFulfillment().GetId()

	getOrder := func(fulfillmentStatus, renewalStatus string, reserved bool) {
		t.Helper()
		detail, err := s.GetMyOrder(buyer, &cv1.IDRequest{Id: orderID})
		require.NoError(t, err)
		list, err := s.ListMyOrders(buyer, &cv1.OrderListRequest{FulfillmentStatus: fulfillmentStatus})
		require.NoError(t, err)
		require.Len(t, list.GetRecords(), 1)
		for _, view := range []*cv1.Order{detail.GetOrder(), list.GetRecords()[0]} {
			require.Equal(t, fulfillmentStatus, view.GetFulfillmentStatus())
			require.Equal(t, renewalStatus, view.GetRenewalStatus())
			if reserved {
				require.True(t, proto.Equal(client.period, view.GetReservation()))
			} else {
				require.Nil(t, view.GetReservation())
			}
		}
	}
	dispatch := func() {
		t.Helper()
		require.NoError(t, base.db.Exec("UPDATE blade_commerce_fulfillment_task SET next_attempt = ? WHERE tenant_id = ? AND id = ?", now.Add(-time.Minute), "shop", taskID).Error)
		worker := servicefulfillment.Worker{DB: base.db, Tenant: "shop", Providers: providers}
		found, err := worker.DispatchOne(t.Context())
		require.NoError(t, err)
		require.True(t, found)
	}

	getOrder("DISPATCH_PENDING", "PENDING_CONFIRMATION", false)
	dispatch()
	require.True(t, proto.Equal(client.period, client.submit.GetPurchaseTerms().GetPeriod()))
	getOrder("PROCESSING", "RESERVED", true)
	_, err = s.GetMyOrder(actor(9), &cv1.IDRequest{Id: orderID})
	wantCode(t, err, xerr.CommerceNotFound)

	client.pollErr = status.Error(codes.DeadlineExceeded, "test timeout")
	dispatch()
	getOrder("UNCERTAIN", "", true)
	client.pollErr = nil
	client.result = &fv1.FulfillmentResult{FulfillmentId: taskID, Status: fulfillment.Uncertain}
	dispatch()
	getOrder("UNCERTAIN", "", true)
	client.result = &fv1.FulfillmentResult{FulfillmentId: taskID, Status: fulfillment.Delivered, ResourceId: "42"}
	dispatch()
	getOrder("DELIVERED", "", true)

	legacy, err := s.Redeem(buyer, redeemRequest(t, s, sku.GetId(), "renewal_projection_legacy_order"))
	require.NoError(t, err)
	orderID, taskID = legacy.GetOrder().GetId(), legacy.GetFulfillment().GetId()
	require.NoError(t, base.db.Exec("UPDATE blade_commerce_fulfillment_task SET state = ?, display_json = ? WHERE tenant_id = ? AND id = ?",
		int32(fulfillment.Processing), `{"version_id":"member-v1","title":"历史成交权益","max_quantity":1}`, "shop", taskID).Error)
	getOrder("PROCESSING", "", false)
	lastSubmit := client.submit
	client.result = &fv1.FulfillmentResult{FulfillmentId: taskID, Status: fulfillment.Processing, Reservation: client.period}
	dispatch()
	require.Same(t, lastSubmit, client.submit, "原任务应按原履约 ID 回查，不能重新提交")
	getOrder("PROCESSING", "RESERVED", true)

	client.result = &fv1.FulfillmentResult{FulfillmentId: taskID, Status: fulfillment.NotDelivered, FailureCode: "cycle_elapsed"}
	dispatch()
	getOrder("NOT_DELIVERED", "", true)
	detail, err := s.GetMyOrder(buyer, &cv1.IDRequest{Id: orderID})
	require.NoError(t, err)
	require.Equal(t, "REFUNDED", detail.GetOrder().GetSettlementStatus())
	balance, err := s.GetMyAsset(buyer, &cv1.Empty{})
	require.NoError(t, err)
	require.Equal(t, "20", balance.GetAvailable())
}
