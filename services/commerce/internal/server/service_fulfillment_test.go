// Package server 验证会员交付方可以通过通用商城事务和内网 RPC 接入。
package server

import (
	"context"
	"errors"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/fulfillment/contracttest"
	"github.com/go-blade/pkg/tenant"
	"google.golang.org/protobuf/proto"
	"net"
	"sync"
	"testing"
	"time"

	cv1 "github.com/go-blade/api/proto/commerce/v1"
	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/rpc/rpctest"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/config"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/servicefulfillment"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"gorm.io/gorm"
)

type membershipProvider struct {
	fv1.UnimplementedFulfillmentServiceServer
	store *membershipStore
}

type membershipStore struct {
	mu           sync.Mutex
	records      map[string]membershipRecord
	salesStopped bool
	autoDeliver  bool
	effects      int
	lastPreview  *fv1.PreviewPurchaseRequest
	preview      *fv1.PurchasePreview
	previewErr   error
	submitReason string
}

type membershipRecord struct {
	request *fv1.SubmitFulfillmentRequest
	result  *fv1.FulfillmentResult
}

var membershipTestRules = []rpctest.TestMachineRule{{
	Target:   "vpn",
	Methods:  []string{"/fulfillment.v1.FulfillmentService/*"},
	Scope:    "blade.rpc.vpn.fulfillment",
	Callers:  []string{"commerce"},
	Identity: "machine",
}}

func membershipAuth(ctx context.Context) (string, error) {
	if rpc.MachineCaller(ctx) == "" {
		return "", status.Error(codes.Unauthenticated, "缺少已授权的机器身份")
	}
	tid := tenant.FromTenant(ctx)
	if tid != "shop" && tid != "other" {
		return "", status.Error(codes.PermissionDenied, "租户无履约授权")
	}
	return tid, nil
}

func memberVersion(id string) *fv1.EntitlementVersion {
	return &fv1.EntitlementVersion{VersionId: id, Title: "黄金会员", MaxQuantity: 1,
		DisplayItems: []*fv1.DisplayItem{{Label: "会员等级", Value: "黄金"}}}
}

// PreviewPurchase 返回 VPN 专用预检的模拟资格，记录服务传入的实际买家。
func (p *membershipProvider) PreviewPurchase(ctx context.Context, req *fv1.PreviewPurchaseRequest) (*fv1.PurchasePreview, error) {
	tid, err := membershipAuth(ctx)
	if err != nil {
		return nil, err
	}
	if tid != "shop" || req.GetBuyerId() == "" || req.GetQuantity() != 1 {
		return nil, status.Error(codes.PermissionDenied, "买家或购买数量无效")
	}
	p.store.mu.Lock()
	defer p.store.mu.Unlock()
	p.store.lastPreview = proto.Clone(req).(*fv1.PreviewPurchaseRequest)
	if p.store.previewErr != nil {
		return nil, p.store.previewErr
	}
	reply := &fv1.PurchasePreview{Terms: &fv1.PurchaseTerms{Action: "activate"}, DurationDays: 30}
	if p.store.preview != nil {
		reply = proto.Clone(p.store.preview).(*fv1.PurchasePreview)
	}
	if reply.GetDurationDays() > 0 {
		reply.Version = memberVersion(req.GetVersionId())
	}
	return reply, nil
}

// PreviewPurchaseBatch 批量执行 VPN 预检并返回每项的资格结果。
func (p *membershipProvider) PreviewPurchaseBatch(ctx context.Context, req *fv1.PreviewPurchaseBatchRequest) (*fv1.PreviewPurchaseBatchResponse, error) {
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
		eligible := preview.GetReason() == ""
		results = append(results, &fv1.PreviewPurchaseBatchResult{
			ProductId: item.GetProductId(),
			VersionId: item.GetVersionId(),
			Eligible:  eligible,
			Reason:    preview.GetReason(),
			Preview:   preview,
		})
	}
	return &fv1.PreviewPurchaseBatchResponse{Results: results}, nil
}

// GetEntitlementVersion 返回模拟会员权益版本。
func (p *membershipProvider) GetEntitlementVersion(ctx context.Context, req *fv1.GetEntitlementVersionRequest) (*fv1.EntitlementVersion, error) {
	tid, err := membershipAuth(ctx)
	if err != nil {
		return nil, err
	}
	if tid != "shop" || (req.GetVersionId() != "member-v1" && req.GetVersionId() != "member-v2") {
		return nil, status.Error(codes.NotFound, "版本不存在")
	}
	p.store.mu.Lock()
	defer p.store.mu.Unlock()
	if p.store.salesStopped && req.GetPurpose() != fv1.EntitlementVersionPurpose_ENTITLEMENT_VERSION_PURPOSE_DRAFT_BINDING {
		return nil, status.Error(codes.FailedPrecondition, "版本暂停开通")
	}
	return memberVersion(req.GetVersionId()), nil
}

// ListEntitlementVersions 返回当前租户已发布的会员权益分页。
func (p *membershipProvider) ListEntitlementVersions(ctx context.Context, r *fv1.ListEntitlementVersionsRequest) (*fv1.ListEntitlementVersionsResponse, error) {
	tid, err := membershipAuth(ctx)
	if err != nil {
		return nil, err
	}
	current, size := r.GetCurrent(), r.GetSize()
	if current == 0 {
		current = 1
	}
	if size == 0 {
		size = 20
	}
	out := &fv1.ListEntitlementVersionsResponse{Current: current, Size: size}
	p.store.mu.Lock()
	defer p.store.mu.Unlock()
	if tid == "shop" && !p.store.salesStopped {
		rows := []*fv1.EntitlementVersion{memberVersion("member-v1"), memberVersion("member-v2")}
		out.Total = int64(len(rows))
		start := int64(current-1) * int64(size)
		if start < out.Total {
			out.Records = rows[start:min(start+int64(size), out.Total)]
		}
	}
	return out, nil
}

// SubmitFulfillment 回放原记录或受理一次会员权益。
func (p *membershipProvider) SubmitFulfillment(ctx context.Context, r *fv1.SubmitFulfillmentRequest) (*fv1.FulfillmentResult, error) {
	tid, err := membershipAuth(ctx)
	if err != nil {
		return nil, err
	}
	p.store.mu.Lock()
	defer p.store.mu.Unlock()
	key := tid + ":" + r.GetFulfillmentId()
	if row, ok := p.store.records[key]; ok {
		if !proto.Equal(row.request, r) {
			return nil, status.Error(codes.AlreadyExists, "履约参数冲突")
		}
		return proto.Clone(row.result).(*fv1.FulfillmentResult), nil
	}
	out := &fv1.FulfillmentResult{FulfillmentId: r.GetFulfillmentId(), Status: fv1.FulfillmentStatus_FULFILLMENT_STATUS_PROCESSING}
	if r.GetBuyerId() == "99" || tid != "shop" || p.store.salesStopped {
		out.Status, out.FailureCode = fv1.FulfillmentStatus_FULFILLMENT_STATUS_NOT_DELIVERED, "buyer_unavailable"
	} else if p.store.submitReason != "" {
		out.Status, out.FailureCode = fv1.FulfillmentStatus_FULFILLMENT_STATUS_NOT_DELIVERED, p.store.submitReason
	} else if p.store.autoDeliver {
		out.Status, out.ResourceId = fv1.FulfillmentStatus_FULFILLMENT_STATUS_DELIVERED, "member-123"
		p.store.effects++
	}
	p.store.records[key] = membershipRecord{request: proto.Clone(r).(*fv1.SubmitFulfillmentRequest), result: proto.Clone(out).(*fv1.FulfillmentResult)}
	return out, nil
}

// GetFulfillment 按租户及买家回查原会员权益。
func (p *membershipProvider) GetFulfillment(ctx context.Context, r *fv1.GetFulfillmentRequest) (*fv1.FulfillmentResult, error) {
	if _, err := membershipAuth(ctx); err != nil {
		return nil, err
	}
	p.store.mu.Lock()
	defer p.store.mu.Unlock()
	row, exists := p.store.records[tenant.FromTenant(ctx)+":"+r.GetFulfillmentId()]
	if !exists || row.request.GetBuyerId() != r.GetBuyerId() {
		return nil, status.Error(codes.NotFound, "履约未找到")
	}
	return proto.Clone(row.result).(*fv1.FulfillmentResult), nil
}

// TestMembershipFulfillmentContract 对模拟会员运行通用交付方验收。
func TestMembershipFulfillmentContract(t *testing.T) {
	store := &membershipStore{records: make(map[string]membershipRecord)}
	purchase := &fv1.SubmitFulfillmentRequest{FulfillmentId: "41", OrderId: "42", BuyerId: "8", VersionId: "member-v1", Quantity: 1}
	rejected := &fv1.SubmitFulfillmentRequest{FulfillmentId: "51", OrderId: "52", BuyerId: "99", VersionId: "member-v1", Quantity: 1}
	contracttest.Run(t, contracttest.Fixture{
		Start:  func(*testing.T) fv1.FulfillmentServiceServer { return &membershipProvider{store: store} },
		Tenant: "shop", OtherTenant: "other", OtherBuyer: "9",
		Purchase: purchase, Rejected: rejected,
		MakeUncertain: func(*testing.T) {
			store.mu.Lock()
			defer store.mu.Unlock()
			store.effects++
			store.records["shop:41"].result.Status = fv1.FulfillmentStatus_FULFILLMENT_STATUS_UNCERTAIN
		},
		ConfirmDelivery: func(*testing.T) {
			store.mu.Lock()
			defer store.mu.Unlock()
			row := store.records["shop:41"]
			row.result.Status, row.result.ResourceId = fv1.FulfillmentStatus_FULFILLMENT_STATUS_DELIVERED, "member-123"
		},
		StopNewEntitlements: func(*testing.T) {
			store.mu.Lock()
			defer store.mu.Unlock()
			store.salesStopped = true
		},
		Effects: func() int {
			store.mu.Lock()
			defer store.mu.Unlock()
			return store.effects
		},
	})
}

func membershipRPC(t *testing.T) (*membershipProvider, fv1.FulfillmentServiceClient) {
	t.Helper()
	issuer := rpctest.NewTestMachineIssuer(t, "commerce", "vpn")
	listener := bufconn.Listen(64 << 10)
	provider := &membershipProvider{store: &membershipStore{records: make(map[string]membershipRecord), autoDeliver: true}}
	server := rpc.NewServer(grpc.ChainUnaryInterceptor(
		issuer.ServerInterceptor(t, "vpn", membershipTestRules),
		func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			out, err := handler(ctx, req)
			if info.FullMethod == fv1.FulfillmentService_SubmitFulfillment_FullMethodName && err == nil {
				return nil, status.Error(codes.DeadlineExceeded, "模拟响应超时")
			}
			return out, err
		},
	))
	t.Cleanup(server.Stop)
	fv1.RegisterFulfillmentServiceServer(server, provider)
	go func() { _ = server.Serve(listener) }()
	conn, err := rpc.DialWithConfig(rpc.ClientConfig{Target: "passthrough:///membership"},
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
		grpc.WithChainUnaryInterceptor(issuer.ClientInterceptor(t, "commerce", "vpn", membershipTestRules)),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return provider, fv1.NewFulfillmentServiceClient(conn)
}

// TestServiceFulfillment 用模拟交付方检查结算、失败整笔回滚和超时回读。
func TestServiceFulfillment(t *testing.T) {
	exerciseServiceFulfillment(t, service(t, sqliteDB(t)), 1)
}

func exerciseServiceFulfillment(t *testing.T, base *Server, concurrent int) {
	t.Helper()
	provider, client := membershipRPC(t)
	_, err := client.GetEntitlementVersion(actor(7), &fv1.GetEntitlementVersionRequest{VersionId: "member-v1"})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	providers := servicefulfillment.Providers{
		"membership": {
			Config: config.FulfillmentProvider{Name: "会员", TenantIDs: []string{"shop"}, SalesEnabled: true},
			Client: fulfillment.NewClient(client, []string{"shop"}),
		},
		"other": {
			Config: config.FulfillmentProvider{Name: "其他租户", TenantIDs: []string{"other"}, SalesEnabled: true},
			Client: fulfillment.NewClient(client, []string{"shop"}),
		},
	}
	s := NewWithProviders(base.db, "shop", base.inventory.Keys, nil, base.policy, providers)
	admin, buyer := actor(7), actor(8)
	list, err := s.ListFulfillmentProviders(admin, &cv1.Empty{})
	require.NoError(t, err)
	require.Len(t, list.Records, 1)
	versions, err := s.ListFulfillmentVersions(admin, &cv1.FulfillmentVersionsRequest{ProviderCode: "membership"})
	require.NoError(t, err)
	require.Equal(t, "黄金会员", versions.Records[0].Title)
	_, err = s.ListFulfillmentVersions(admin, &cv1.FulfillmentVersionsRequest{ProviderCode: "other"})
	wantCode(t, err, xerr.CommerceNotFound)

	cat, err := s.SaveCategory(admin, &cv1.SaveCategoryRequest{Name: "Membership", Status: 1})
	require.NoError(t, err)
	product, err := s.SaveProduct(admin, &cv1.SaveProductRequest{CategoryId: cat.Id, Code: "membership", Name: "会员", DeliveryType: "SERVICE"})
	require.NoError(t, err)
	input := &cv1.SaveSKURequest{ProductId: product.Id, Code: "member", Name: "黄金会员", PointsPrice: "10", Status: 1, ProviderCode: "other", EntitlementVersionId: "member-v1"}
	_, err = s.SaveSKU(admin, input)
	wantCode(t, err, xerr.CommerceNotFound)
	input.ProviderCode = "membership"
	sku, err := s.SaveSKU(admin, input)
	require.NoError(t, err)
	product, err = s.SetProductStatus(admin, &cv1.SetProductStatusRequest{Id: product.Id, LockVersion: product.LockVersion, Status: 2})
	require.NoError(t, err)
	shop, err := s.ListShopProducts(buyer, &cv1.ProductListRequest{})
	require.NoError(t, err)
	require.Len(t, shop.Records, 1)
	require.Len(t, shop.Records[0].ServiceSkus, 1)
	offer := shop.Records[0].ServiceSkus[0]
	require.Empty(t, offer.ProviderCode)
	require.True(t, offer.Redeemable)
	req := &cv1.RedeemRequest{SkuId: sku.Id, Quantity: 1, SaleRevision: offer.SaleRevision, SettlementMethod: "POINTS", RequestId: "membership_order_01"}
	_, err = s.Redeem(buyer, req)
	wantCode(t, err, xerr.CommercePointsInsufficient)
	fund(t, s, 8, "30", "membership_fund_01")

	require.NoError(t, base.db.Callback().Create().Before("gorm:create").Register("test:deny_fulfillment_task", func(tx *gorm.DB) {
		if tx.Statement.Table == (model.FulfillmentTask{}).TableName() {
			_ = tx.AddError(errors.New("synthetic task failure"))
		}
	}))
	_, err = s.Redeem(buyer, req)
	require.Error(t, err)
	require.NoError(t, base.db.Callback().Create().Remove("test:deny_fulfillment_task"))
	balance, err := s.GetMyAsset(buyer, &cv1.Empty{})
	require.NoError(t, err)
	require.Equal(t, "30", balance.Available)
	input.Id, input.LockVersion, input.PointsPrice = offer.Id, offer.LockVersion, "15"
	updated, err := s.SaveSKU(admin, input)
	require.NoError(t, err)
	_, err = s.Redeem(buyer, req)
	wantCode(t, err, xerr.CommerceSaleChanged)
	req.SaleRevision = updated.SaleRevision

	type redemption struct {
		detail *cv1.OrderDetail
		err    error
	}
	results := make(chan redemption, concurrent)
	for range concurrent {
		go func() {
			detail, err := s.Redeem(buyer, cloneRedeem(req))
			results <- redemption{detail, err}
		}()
	}
	var orderID, taskID string
	for range concurrent {
		result := <-results
		require.NoError(t, result.err)
		if orderID == "" {
			orderID, taskID = result.detail.Order.Id, result.detail.Fulfillment.GetId()
		}
		require.Equal(t, orderID, result.detail.Order.Id)
		require.Equal(t, taskID, result.detail.Fulfillment.GetId())
		require.Equal(t, "DISPATCH_PENDING", result.detail.Order.FulfillmentStatus)
		require.Equal(t, "SETTLED", result.detail.Order.SettlementStatus)
	}
	balance, err = s.GetMyAsset(buyer, &cv1.Empty{})
	require.NoError(t, err)
	require.Equal(t, "15", balance.Available)
	_, err = s.GetMyOrder(actor(9), &cv1.IDRequest{Id: orderID})
	wantCode(t, err, xerr.CommerceNotFound)

	entry := providers["membership"]
	entry.Config.SalesEnabled = false
	providers["membership"] = entry
	list, err = s.ListFulfillmentProviders(admin, &cv1.Empty{})
	require.NoError(t, err)
	require.Len(t, list.GetRecords(), 1)
	require.False(t, list.GetRecords()[0].GetSalesEnabled())
	versions, err = s.ListFulfillmentVersions(admin, &cv1.FulfillmentVersionsRequest{ProviderCode: "membership"})
	require.NoError(t, err)
	require.Len(t, versions.GetRecords(), 2)
	_, err = s.GetShopProduct(buyer, &cv1.IDRequest{Id: product.Id})
	wantCode(t, err, xerr.CommerceNotFound)
	replay, err := s.Redeem(buyer, req)
	require.NoError(t, err)
	require.Equal(t, orderID, replay.Order.Id)
	worker := servicefulfillment.Worker{DB: base.db, Tenant: "shop", Providers: providers}
	ok, err := worker.DispatchOne(t.Context())
	require.NoError(t, err)
	require.True(t, ok)
	pending, err := s.GetMyOrder(buyer, &cv1.IDRequest{Id: orderID})
	require.NoError(t, err)
	require.Equal(t, "UNCERTAIN", pending.Order.FulfillmentStatus)
	balance, err = s.GetMyAsset(buyer, &cv1.Empty{})
	require.NoError(t, err)
	require.Equal(t, "15", balance.Available)

	// 预约周期继续对外显示处理中，商城按交付方提供的计划时间回查。
	targetCheck := time.Now().UTC().Add(2 * time.Hour).Truncate(time.Second)
	provider.store.mu.Lock()
	providerKey := "shop:" + taskID
	record := provider.store.records[providerKey]
	finalResult := record.result
	record.result = &fv1.FulfillmentResult{FulfillmentId: taskID,
		Status: fv1.FulfillmentStatus_FULFILLMENT_STATUS_PROCESSING, NextCheckAt: targetCheck.Unix()}
	provider.store.records[providerKey] = record
	provider.store.mu.Unlock()
	require.NoError(t, base.db.Exec("UPDATE blade_commerce_fulfillment_task SET next_attempt = ? WHERE tenant_id = ? AND id = ?",
		time.Now().UTC().Add(-time.Minute), "shop", taskID).Error)
	ok, err = worker.DispatchOne(t.Context())
	require.NoError(t, err)
	require.True(t, ok)
	pending, err = s.GetMyOrder(buyer, &cv1.IDRequest{Id: orderID})
	require.NoError(t, err)
	require.Equal(t, "PROCESSING", pending.Order.FulfillmentStatus)
	var nextCheck time.Time
	require.NoError(t, base.db.Raw("SELECT next_attempt FROM blade_commerce_fulfillment_task WHERE tenant_id = ? AND id = ?",
		"shop", taskID).Row().Scan(&nextCheck))
	require.Equal(t, targetCheck.Unix(), nextCheck.Unix())
	provider.store.mu.Lock()
	record.result = finalResult
	provider.store.records[providerKey] = record
	provider.store.mu.Unlock()

	// 模拟重启后达到下次重试时间，由多个相互独立的 Worker 争抢领取。
	require.NoError(t, base.db.Exec("UPDATE blade_commerce_fulfillment_task SET next_attempt = ? WHERE tenant_id = ? AND id = ?", time.Now().UTC().Add(-time.Minute), "shop", taskID).Error)
	workerErrors := make(chan error, concurrent)
	for range concurrent {
		go func() {
			restarted := servicefulfillment.Worker{DB: base.db, Tenant: "shop", Providers: providers}
			_, err := restarted.DispatchOne(t.Context())
			workerErrors <- err
		}()
	}
	for range concurrent {
		require.NoError(t, <-workerErrors)
	}
	done, err := s.GetMyOrder(buyer, &cv1.IDRequest{Id: orderID})
	require.NoError(t, err)
	require.Equal(t, "DELIVERED", done.Order.FulfillmentStatus)
	require.Equal(t, taskID, done.Fulfillment.Id)
	provider.store.mu.Lock()
	effects, original := provider.store.effects, provider.store.records["shop:"+taskID].request
	provider.store.mu.Unlock()
	require.Equal(t, 1, effects)
	require.Equal(t, taskID, original.GetFulfillmentId())

	entry.Config.SalesEnabled = true
	providers["membership"] = entry
	fund(t, s, 99, "30", "membership_fund_99")
	rejectedBuyer := actor(99)
	rejectedRequest := redeemRequest(t, s, sku.Id, "membership_order_99")
	rejectedOrder, err := s.Redeem(rejectedBuyer, rejectedRequest)
	require.NoError(t, err)
	ok, err = worker.DispatchOne(t.Context())
	require.NoError(t, err)
	require.True(t, ok)
	rejectedID := &cv1.IDRequest{Id: rejectedOrder.Order.GetId()}
	rejected, err := s.GetMyOrder(rejectedBuyer, rejectedID)
	require.NoError(t, err)
	require.Equal(t, "UNCERTAIN", rejected.Order.GetFulfillmentStatus())
	require.Equal(t, "SETTLED", rejected.Order.GetSettlementStatus())
	balance, err = s.GetMyAsset(rejectedBuyer, &cv1.Empty{})
	require.NoError(t, err)
	require.Equal(t, "15", balance.Available)

	forceDue := func() {
		t.Helper()
		require.NoError(t, base.db.Exec("UPDATE blade_commerce_fulfillment_task SET next_attempt = ? WHERE tenant_id = ? AND id = ?",
			time.Now().UTC().Add(-time.Minute), "shop", rejectedOrder.Fulfillment.GetId()).Error)
	}
	forceDue()
	require.NoError(t, base.db.Callback().Create().Before("gorm:create").Register("test:deny_refund_entry", func(tx *gorm.DB) {
		if entry, ok := tx.Statement.Dest.(*model.AssetEntry); ok && entry.SourceType == "REVERSAL" {
			_ = tx.AddError(errors.New("synthetic refund write failure"))
		}
	}))
	ok, err = worker.DispatchOne(t.Context())
	require.ErrorContains(t, err, "synthetic refund write failure")
	require.True(t, ok)
	require.NoError(t, base.db.Callback().Create().Remove("test:deny_refund_entry"))
	rejected, err = s.GetMyOrder(rejectedBuyer, rejectedID)
	require.NoError(t, err)
	require.Equal(t, "NOT_DELIVERED", rejected.Order.GetFulfillmentStatus())
	require.Equal(t, "buyer_unavailable", rejected.Fulfillment.GetFailureCode())
	require.Equal(t, "REFUND_PENDING", rejected.Order.GetSettlementStatus())
	balance, err = s.GetMyAsset(rejectedBuyer, &cv1.Empty{})
	require.NoError(t, err)
	require.Equal(t, "15", balance.Available, "冲正流水写入失败时余额事务回滚")

	account, err := s.SetAccountStatus(admin, &cv1.SetAccountStatusRequest{Id: balance.Id, StateRevision: balance.StateRevision, Status: 2})
	require.NoError(t, err)
	forceDue()
	refundWorker := servicefulfillment.Worker{DB: base.db, Tenant: "shop"}
	ok, err = refundWorker.DispatchOne(t.Context())
	require.True(t, ok)
	require.Error(t, err)
	stillPending, err := s.GetMyOrder(rejectedBuyer, rejectedID)
	require.NoError(t, err)
	require.Equal(t, "REFUND_PENDING", stillPending.Order.GetSettlementStatus())
	_, err = s.SetAccountStatus(admin, &cv1.SetAccountStatusRequest{Id: balance.Id, StateRevision: account.StateRevision, Status: 1})
	require.NoError(t, err)

	// 已持久确认的任务可在交付方离线或移除后重试，多个进程领取也只退一次。
	forceDue()
	for range concurrent {
		go func() {
			_, err := (servicefulfillment.Worker{DB: base.db, Tenant: "shop"}).DispatchOne(t.Context())
			workerErrors <- err
		}()
	}
	for range concurrent {
		require.NoError(t, <-workerErrors)
	}
	forceDue() // 模拟同一任务被重复排队。
	ok, err = worker.DispatchOne(t.Context())
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = worker.DispatchOne(t.Context())
	require.NoError(t, err)
	require.False(t, ok)

	balance, err = s.GetMyAsset(rejectedBuyer, &cv1.Empty{})
	require.NoError(t, err)
	require.Equal(t, "30", balance.Available, "履约方确认未交付后应退还扣除的积分")
	entries, err := s.ListMyEntries(rejectedBuyer, &cv1.EntryListRequest{SourceType: "REVERSAL"})
	require.NoError(t, err)
	require.Len(t, entries.Records, 1)
	refund := entries.Records[0]
	require.Equal(t, "15", refund.GetDelta())
	require.Equal(t, "0", refund.GetCreateUser())
	require.Equal(t, rejectedOrder.GetAssetEntryId(), refund.GetReversalOfId())
	require.Equal(t, rejectedOrder.GetFulfillment().GetId(), refund.GetSourceId())
	rejected, err = s.Redeem(rejectedBuyer, rejectedRequest)
	require.NoError(t, err)
	require.Equal(t, rejectedID.GetId(), rejected.Order.GetId())
	require.Equal(t, "REFUNDED", rejected.Order.GetSettlementStatus())
	for _, listOrder := range []func(context.Context, *cv1.OrderListRequest) (*cv1.OrderList, error){s.ListMyOrders, s.ListOrders} {
		orders, err := listOrder(rejectedBuyer, &cv1.OrderListRequest{FulfillmentStatus: "NOT_DELIVERED"})
		require.NoError(t, err)
		require.Len(t, orders.Records, 1)
		require.Equal(t, "REFUNDED", orders.Records[0].GetSettlementStatus())
	}
}

type salesSettingReader func(context.Context, settings.ReadMode) (bool, error)

// GetBool 模拟销售开关，并允许在兑换预检结束后注入故障。
func (f salesSettingReader) GetBool(ctx context.Context, def settings.Definition, mode settings.ReadMode) (settings.BoolResult, error) {
	if def.Key != cv1.FulfillmentVPNSalesEnabled.Key {
		return settings.BoolResult{}, settings.ErrInvalidDefinition
	}
	val, err := f(ctx, mode)
	return settings.BoolResult{Key: def.Key, Value: val}, err
}

func exerciseVPNSalesSettings(t *testing.T, base *Server) {
	t.Helper()
	provider, client := membershipRPC(t)
	enabled, cached := false, false
	authoritativeReads := 0
	var finalRead func(context.Context) (bool, error)
	reader := salesSettingReader(func(ctx context.Context, mode settings.ReadMode) (bool, error) {
		if mode == settings.ReadCached {
			return cached, nil
		}
		require.Equal(t, settings.ReadAuthoritative, mode)
		authoritativeReads++
		if authoritativeReads == 2 && finalRead != nil {
			return finalRead(ctx)
		}
		return enabled, nil
	})
	providers := servicefulfillment.Providers{
		"vpn": {
			Config:   config.FulfillmentProvider{Name: "VPN", TenantIDs: []string{"shop"}, SalesEnabled: false},
			Client:   fulfillment.NewClient(client, []string{"shop"}),
			Settings: reader,
		},
	}
	s := NewWithProviders(base.db, "shop", base.inventory.Keys, nil, base.policy, providers)
	admin, buyer := actor(7), actor(8)
	cat, err := s.SaveCategory(admin, &cv1.SaveCategoryRequest{Name: "VPN", Status: 1})
	require.NoError(t, err)
	product, err := s.SaveProduct(admin, &cv1.SaveProductRequest{CategoryId: cat.Id, Code: "vpn", Name: "VPN", DeliveryType: "SERVICE"})
	require.NoError(t, err)
	input := &cv1.SaveSKURequest{ProductId: product.Id, Code: "vpn-sku", Name: "VPN", PointsPrice: "10", Status: 1, ProviderCode: "vpn", EntitlementVersionId: "member-v1"}
	provider.store.salesStopped = true
	sku, err := s.SaveSKU(admin, input)
	require.NoError(t, err, "两道开关关闭时草稿仍可绑定")
	publish := &cv1.SetProductStatusRequest{Id: product.Id, LockVersion: product.LockVersion, Status: 2}
	_, err = s.SetProductStatus(admin, publish)
	wantCode(t, err, xerr.CommerceNotSaleable)
	enabled = true
	_, err = s.SetProductStatus(admin, publish)
	wantCode(t, err, xerr.CommerceNotSaleable)
	provider.store.salesStopped = false
	_, err = s.SetProductStatus(admin, publish)
	require.NoError(t, err)
	cached = true
	list, err := s.ListShopProducts(buyer, &cv1.ProductListRequest{})
	require.NoError(t, err)
	require.Len(t, list.GetRecords(), 1)
	require.Len(t, list.GetRecords()[0].GetServiceSkus(), 1)
	offer := list.GetRecords()[0].GetServiceSkus()[0]
	input.Id, input.LockVersion = sku.Id, offer.LockVersion
	enabled = false
	_, err = s.SaveSKU(admin, input)
	wantCode(t, err, xerr.CommerceNotSaleable)
	redeem := &cv1.RedeemRequest{SkuId: sku.Id, Quantity: 1, SaleRevision: offer.SaleRevision, SettlementMethod: "POINTS", RequestId: "vpn_sales_redeem_01"}
	_, err = s.Redeem(buyer, redeem)
	wantCode(t, err, xerr.CommerceNotSaleable)
	fund(t, s, 8, "30", "vpn_sales_fund_01")
	enabled = true
	for _, test := range []struct {
		name string
		wait bool
		code int
	}{{"反转停售", false, xerr.CommerceNotSaleable}, {"预检超时", true, xerr.CommerceUnavailable}} {
		t.Run(test.name, func(t *testing.T) {
			authoritativeReads = 0
			finalRead = func(ctx context.Context) (bool, error) {
				deadline, ok := ctx.Deadline()
				require.True(t, ok)
				require.Positive(t, time.Until(deadline))
				require.LessOrEqual(t, time.Until(deadline), 500*time.Millisecond)
				if test.wait {
					<-ctx.Done()
				}
				return false, ctx.Err()
			}
			_, err := s.Redeem(buyer, redeem)
			wantCode(t, err, test.code)
			require.Equal(t, 2, authoritativeReads)
			balance, err := s.GetMyAsset(buyer, &cv1.Empty{})
			require.NoError(t, err)
			require.Equal(t, "30", balance.Available)
			for _, table := range []string{"blade_commerce_order", "blade_commerce_fulfillment_task"} {
				var count int64
				require.NoError(t, base.db.Table(table).Where("tenant_id = ?", "shop").Count(&count).Error)
				require.Zero(t, count)
			}
		})
	}
	finalRead = nil
	result, err := s.Redeem(buyer, redeem)
	require.NoError(t, err, "拒绝后应释放锁并允许原请求重试")
	enabled, cached = false, false
	replay, err := s.Redeem(buyer, redeem)
	require.NoError(t, err)
	require.Equal(t, result.GetOrder().GetId(), replay.GetOrder().GetId())
	worker := servicefulfillment.Worker{DB: base.db, Tenant: "shop", Providers: providers}
	worked, err := worker.DispatchOne(t.Context())
	require.NoError(t, err)
	require.True(t, worked)
	list, err = s.ListShopProducts(buyer, &cv1.ProductListRequest{})
	require.NoError(t, err)
	require.Empty(t, list.GetRecords())
}
