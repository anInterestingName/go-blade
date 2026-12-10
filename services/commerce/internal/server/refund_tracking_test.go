// Package server 验证商品可退快照、消费留痕原子采集及退款审核 RPC 授权边界。
package server

import (
	"context"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/contract"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/access"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/payment/configuration"
	"github.com/go-blade/services/commerce/internal/payment/recharge"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestProductRefundableSnapshotAndConsumptionTracking 验证商品 refundable 默认/编辑/下单不可变快照，以及卡密查看与资料下载原子留痕。
func TestProductRefundableSnapshotAndConsumptionTracking(t *testing.T) {
	db := sqliteDB(t)
	s := service(t, db)
	admin := actor(7)
	buyer := actor(8)

	cat, err := s.SaveCategory(admin, &v1.SaveCategoryRequest{Name: "虚拟商品", Status: 1})
	require.NoError(t, err)

	// 1. 新建普通卡密商品未传 refundable 默认 false；一站式新建资料商品显式传 refundable=true。
	cardProd, err := s.SaveProduct(admin, &v1.SaveProductRequest{
		CategoryId: cat.Id, Code: "card_no_refund", Name: "不可退卡密", DeliveryType: model.DeliveryCard,
	})
	require.NoError(t, err)
	cardDetail, err := s.GetProduct(admin, &v1.IDRequest{Id: cardProd.Id})
	require.NoError(t, err)
	require.False(t, cardDetail.Product.Refundable)

	cardSKU, err := s.SaveSKU(admin, &v1.SaveSKURequest{
		ProductId: cardProd.Id, Code: "card_sku_1", Name: "标准卡", PointsPrice: "10", Status: 1,
	})
	require.NoError(t, err)
	preview, err := s.PreviewCards(admin, &v1.PreviewCardsRequest{
		SkuId: cardSKU.Id, Contents: []string{"SECRET-CARD-001", "SECRET-CARD-002"}, SourceName: "batch-1",
	})
	require.NoError(t, err)
	_, err = s.ImportCards(admin, &v1.ImportCardsRequest{
		SkuId: cardSKU.Id, Contents: []string{"SECRET-CARD-001", "SECRET-CARD-002"},
		SourceName: "batch-1", PreviewDigest: preview.PreviewDigest, RequestId: "import_cards_track_01",
	})
	require.NoError(t, err)
	_, err = s.SetProductStatus(admin, &v1.SetProductStatusRequest{
		Id: cardProd.Id, Status: 2, LockVersion: cardDetail.Product.LockVersion,
	})
	require.NoError(t, err)
	cardDetail, err = s.GetProduct(admin, &v1.IDRequest{Id: cardProd.Id})
	require.NoError(t, err)

	fileProd, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId:   cat.Id,
		Code:         "file_refundable",
		Name:         "可退资料",
		DeliveryType: model.DeliveryFile,
		PointsPrice:  "20",
		AttachId:     "9001",
		Publish:      true,
		Refundable:   true,
	})
	require.NoError(t, err)
	fileDetail, err := s.GetProduct(admin, &v1.IDRequest{Id: fileProd.Id})
	require.NoError(t, err)
	require.True(t, fileDetail.Product.Refundable)

	// 验证 ListShopProducts 与 GetShopProduct 返回 refundable。
	shopList, err := s.ListShopProducts(buyer, &v1.ProductListRequest{Current: 1, Size: 20})
	require.NoError(t, err)
	refundMap := make(map[string]bool, len(shopList.Records))
	for _, rec := range shopList.Records {
		refundMap[rec.Id] = rec.Refundable
	}
	require.False(t, refundMap[cardProd.Id])
	require.True(t, refundMap[fileProd.Id])

	shopFile, err := s.GetShopProduct(buyer, &v1.IDRequest{Id: fileProd.Id})
	require.NoError(t, err)
	require.True(t, shopFile.Product.Refundable)

	// 2. 买家兑换，验证 order_item.refundable 写入当前商品快照，且后续修改商品不改变历史订单项。
	fund(t, s, 8, "100", "track_fund_00001")
	cardOrder, err := s.Redeem(buyer, &v1.RedeemRequest{
		SkuId: cardDetail.Skus[0].Id, Quantity: 1, SaleRevision: cardDetail.Skus[0].SaleRevision,
		SettlementMethod: model.AssetPoints, RequestId: "redeem_card_track01",
	})
	require.NoError(t, err)
	require.False(t, cardOrder.Order.Refundable)
	require.False(t, cardOrder.Item.Refundable)
	require.Empty(t, cardOrder.FirstViewedAt)

	fileOrder, err := s.Redeem(buyer, &v1.RedeemRequest{
		SkuId: fileDetail.Skus[0].Id, Quantity: 1, SaleRevision: fileDetail.Skus[0].SaleRevision,
		SettlementMethod: model.AssetPoints, RequestId: "redeem_file_track01",
	})
	require.NoError(t, err)
	require.True(t, fileOrder.Order.Refundable)
	require.True(t, fileOrder.Item.Refundable)
	require.Empty(t, fileOrder.FirstDownloadedAt)
	require.EqualValues(t, 0, fileOrder.DownloadCount)

	// 事后将 cardProd 改为 refundable=true，fileProd 改为 refundable=false，历史订单快照必须不变。
	_, err = s.SaveProduct(admin, &v1.SaveProductRequest{
		Id: cardProd.Id, CategoryId: cat.Id, Code: "card_no_refund", Name: "不可退卡密",
		DeliveryType: model.DeliveryCard, LockVersion: cardDetail.Product.LockVersion, Refundable: true,
	})
	require.NoError(t, err)
	_, err = s.SaveProduct(admin, &v1.SaveProductRequest{
		Id: fileProd.Id, CategoryId: cat.Id, Code: "file_refundable", Name: "可退资料",
		DeliveryType: model.DeliveryFile, LockVersion: fileDetail.Product.LockVersion, Refundable: false,
	})
	require.NoError(t, err)

	cardOrderAfterEdit, err := s.GetOrder(admin, &v1.IDRequest{Id: cardOrder.Order.Id})
	require.NoError(t, err)
	require.False(t, cardOrderAfterEdit.Order.Refundable)
	require.False(t, cardOrderAfterEdit.Item.Refundable)

	fileOrderAfterEdit, err := s.GetOrder(admin, &v1.IDRequest{Id: fileOrder.Order.Id})
	require.NoError(t, err)
	require.True(t, fileOrderAfterEdit.Order.Refundable)
	require.True(t, fileOrderAfterEdit.Item.Refundable)

	// 3. 验证卡密首次查看留痕：第一次解密后写入 first_viewed_at，重复查看不覆盖。
	delivery1, err := s.GetMyDelivery(buyer, &v1.IDRequest{Id: cardOrder.Order.Id})
	require.NoError(t, err)
	require.Len(t, delivery1.Records, 1)
	require.Equal(t, "SECRET-CARD-001", delivery1.Records[0].CardContent)
	require.NotEmpty(t, delivery1.Records[0].FirstViewedAt)

	time.Sleep(15 * time.Millisecond)
	delivery2, err := s.GetMyDelivery(buyer, &v1.IDRequest{Id: cardOrder.Order.Id})
	require.NoError(t, err)
	require.Equal(t, delivery1.Records[0].FirstViewedAt, delivery2.Records[0].FirstViewedAt, "重复查看不得覆盖首次查看时间")

	cardDetailWithView, err := s.GetMyOrder(buyer, &v1.IDRequest{Id: cardOrder.Order.Id})
	require.NoError(t, err)
	require.Equal(t, delivery1.Records[0].FirstViewedAt, cardDetailWithView.FirstViewedAt)

	// 4. 验证资料下载原子留痕：签名失败不计数，成功后首次写 first_downloaded_at 且每次递增 download_count。
	fileDeliv, err := s.GetMyDelivery(buyer, &v1.IDRequest{Id: fileOrder.Order.Id})
	require.NoError(t, err)
	entID := fileDeliv.Records[0].EntitlementId
	require.NotEmpty(t, entID)

	resStub := &testResource{fail: true, version: "resource-v1"}
	sFail := New(db, "shop", s.inventory.Keys, resStub, testPolicy{scope: database.DataScope{Type: database.DataScopeAll}})
	_, err = sFail.GetMyDownload(buyer, &v1.IDRequest{Id: entID})
	wantCode(t, err, xerr.CommerceFileUnavailable)

	afterFailedSign, err := s.GetOrder(admin, &v1.IDRequest{Id: fileOrder.Order.Id})
	require.NoError(t, err)
	require.Empty(t, afterFailedSign.FirstDownloadedAt)
	require.EqualValues(t, 0, afterFailedSign.DownloadCount)

	_, err = s.GetMyDownload(buyer, &v1.IDRequest{Id: entID})
	require.NoError(t, err)
	afterFirstDL, err := s.GetOrder(admin, &v1.IDRequest{Id: fileOrder.Order.Id})
	require.NoError(t, err)
	require.NotEmpty(t, afterFirstDL.FirstDownloadedAt)
	require.EqualValues(t, 1, afterFirstDL.DownloadCount)

	time.Sleep(15 * time.Millisecond)
	_, err = s.GetMyDownload(buyer, &v1.IDRequest{Id: entID})
	require.NoError(t, err)
	afterSecondDL, err := s.GetOrder(admin, &v1.IDRequest{Id: fileOrder.Order.Id})
	require.NoError(t, err)
	require.Equal(t, afterFirstDL.FirstDownloadedAt, afterSecondDL.FirstDownloadedAt, "重复下载不得覆盖首次下载时间")
	require.EqualValues(t, 2, afterSecondDL.DownloadCount)
}

type stubSystemReviewAccessClient struct {
	allowAction string
	calls       []string
}

func (c *stubSystemReviewAccessClient) ResolveBusinessAccess(_ context.Context, req *systemv1.ResolveBusinessAccessRequest, _ ...grpc.CallOption) (*systemv1.ResolveBusinessAccessResponse, error) {
	c.calls = append(c.calls, req.GetPermission())
	if req.GetPermission() != c.allowAction {
		return nil, status.Error(codes.PermissionDenied, "无操作权限")
	}
	return &systemv1.ResolveBusinessAccessResponse{
		Allowed: true,
		UserId:  7,
		DeptId:  81,
		AllData: true,
	}, nil
}

// TestPaymentServerRefundReviewAuthorization 验证退款审核新增 6 个 RPC 的精确权限校验与 ANY 快路径。
func TestPaymentServerRefundReviewAuthorization(t *testing.T) {
	db := sqliteDB(t)
	ddls := []string{
		`CREATE TABLE blade_commerce_recharge_order (
			id INTEGER PRIMARY KEY,
			buyer_id INTEGER NOT NULL DEFAULT 0,
			buyer_dept_id INTEGER NOT NULL DEFAULT 0,
			account_id INTEGER NOT NULL DEFAULT 0,
			pricing_mode TEXT NOT NULL DEFAULT 'PACKAGE',
			package_name TEXT NOT NULL DEFAULT '',
			amount_fen INTEGER NOT NULL DEFAULT 0,
			original_amount_fen INTEGER NOT NULL DEFAULT 0,
			discount_amount_fen INTEGER NOT NULL DEFAULT 0,
			currency TEXT NOT NULL DEFAULT 'CNY',
			points INTEGER NOT NULL DEFAULT 0,
			bonus_points INTEGER NOT NULL DEFAULT 0,
			promo_bonus_points INTEGER NOT NULL DEFAULT 0,
			promo_code_snapshot TEXT NOT NULL DEFAULT '',
			order_scene TEXT NOT NULL DEFAULT 'RECHARGE',
			credit_state TEXT NOT NULL DEFAULT 'UNPAID',
			credit_failure_code TEXT NOT NULL DEFAULT '',
			credit_entry_id INTEGER,
			tenant_id TEXT NOT NULL,
			create_time DATETIME NOT NULL,
			is_deleted INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE blade_commerce_payment_order (
			id INTEGER PRIMARY KEY,
			recharge_id INTEGER NOT NULL,
			merchant_id INTEGER NOT NULL,
			channel TEXT NOT NULL DEFAULT '',
			credential_version INTEGER NOT NULL DEFAULT 1,
			method TEXT NOT NULL DEFAULT '',
			terminal TEXT NOT NULL DEFAULT '',
			merchant_order_no TEXT NOT NULL DEFAULT '',
			channel_trade_no TEXT NOT NULL DEFAULT '',
			state TEXT NOT NULL DEFAULT 'PENDING',
			expires_at DATETIME NOT NULL,
			paid_at DATETIME,
			reconciled_at DATETIME,
			checkout_kind TEXT NOT NULL DEFAULT '',
			checkout_value TEXT NOT NULL DEFAULT '',
			tenant_id TEXT NOT NULL
		)`,
		`CREATE TABLE blade_commerce_payment_merchant (
			id INTEGER PRIMARY KEY,
			allow_refund BOOLEAN NOT NULL DEFAULT 0,
			allow_user_refund BOOLEAN NOT NULL DEFAULT 0,
			tenant_id TEXT NOT NULL,
			is_deleted INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE blade_commerce_payment_refund (
			id INTEGER PRIMARY KEY,
			payment_id INTEGER NOT NULL,
			merchant_id INTEGER NOT NULL,
			hold_entry_id INTEGER,
			release_entry_id INTEGER,
			request_id TEXT NOT NULL DEFAULT '',
			reason TEXT NOT NULL DEFAULT '',
			state TEXT NOT NULL DEFAULT 'PENDING_REVIEW',
			failure_code TEXT NOT NULL DEFAULT '',
			merchant_refund_no TEXT NOT NULL DEFAULT '',
			channel_refund_no TEXT NOT NULL DEFAULT '',
			initiator_type TEXT NOT NULL DEFAULT 'USER',
			hold_mode TEXT NOT NULL DEFAULT 'NONE',
			revision INTEGER NOT NULL DEFAULT 1,
			reviewed_by INTEGER,
			reviewed_at DATETIME,
			review_note TEXT NOT NULL DEFAULT '',
			manual_resolved_by INTEGER,
			manual_resolved_at DATETIME,
			manual_resolution_note TEXT NOT NULL DEFAULT '',
			cancelled_at DATETIME,
			refunded_at DATETIME,
			reconciled_at DATETIME,
			next_check_at DATETIME,
			tenant_id TEXT NOT NULL,
			create_time DATETIME NOT NULL,
			update_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
		)`,
	}
	for _, ddl := range ddls {
		require.NoError(t, db.Exec(ddl).Error)
	}

	denyAll := &recordingPaymentPolicy{allowAction: v1.PermissionCatalogView}
	commerceSvc := New(db, "shop", nil, &testResource{version: "v1"}, denyAll)
	paymentSvc := NewPaymentServer(commerceSvc, recharge.Service{
		Configuration: configuration.Service{DB: db, Tenant: "shop"},
	})

	_, err := paymentSvc.ApplyMyRefund(actor(8), &v1.ApplyMyRefundRequest{RechargeId: "1", RequestId: "req_auth_check_01", Reason: "test"})
	require.Equal(t, v1.PermissionShopRedeem, denyAll.seenAction)
	wantCode(t, err, xerr.Forbidden)

	_, err = paymentSvc.CancelMyRefund(actor(8), &v1.CancelMyRefundRequest{Id: "1", Revision: "1"})
	require.Equal(t, v1.PermissionShopRedeem, denyAll.seenAction)
	wantCode(t, err, xerr.Forbidden)

	denyAll.seenActions = nil
	_, err = paymentSvc.ListRefundReviews(actor(7), &v1.RefundReviewListRequest{})
	require.Equal(t, []string{v1.PermissionRechargeView, v1.PermissionRechargeRefund}, denyAll.seenActions)
	wantCode(t, err, xerr.Forbidden)

	denyAll.seenActions = nil
	_, err = paymentSvc.GetRefundReviewContext(actor(7), &v1.IDRequest{Id: "1"})
	require.Equal(t, []string{v1.PermissionRechargeView, v1.PermissionRechargeRefund}, denyAll.seenActions)
	wantCode(t, err, xerr.Forbidden)

	_, err = paymentSvc.ApproveRefundReview(actor(7), &v1.ApproveRefundReviewRequest{Id: "1", Revision: "1"})
	require.Equal(t, v1.PermissionRechargeRefund, denyAll.seenAction)
	wantCode(t, err, xerr.Forbidden)

	_, err = paymentSvc.RejectRefundReview(actor(7), &v1.RejectRefundReviewRequest{Id: "1", Revision: "1", Reason: "no"})
	require.Equal(t, v1.PermissionRechargeRefund, denyAll.seenAction)
	wantCode(t, err, xerr.Forbidden)

	// 1. 仅持 commerce:payment:refund 时可查询退款审核队列与详情（回退授权路径）。
	refundOnly := &recordingPaymentPolicy{allowAction: v1.PermissionRechargeRefund}
	paymentRefundOnly := NewPaymentServer(New(db, "shop", nil, &testResource{version: "v1"}, refundOnly), recharge.Service{
		Configuration: configuration.Service{DB: db, Tenant: "shop"},
	})
	listRes, err := paymentRefundOnly.ListRefundReviews(actor(7), &v1.RefundReviewListRequest{Current: 1, Size: 20})
	require.NoError(t, err)
	require.Equal(t, "0", listRes.Total)
	require.Equal(t, []string{v1.PermissionRechargeView, v1.PermissionRechargeRefund}, refundOnly.seenActions)

	refundOnly.seenActions = nil
	_, err = paymentRefundOnly.GetRefundReviewContext(actor(7), &v1.IDRequest{Id: "1001"})
	wantCode(t, err, xerr.CommerceNotFound)
	require.Equal(t, []string{v1.PermissionRechargeView, v1.PermissionRechargeRefund}, refundOnly.seenActions)

	// 2. 仅持 commerce:payment:recharge:view 时也可查询审核队列与详情，但审批/驳回仍拒绝。
	viewOnly := &recordingPaymentPolicy{allowAction: v1.PermissionRechargeView}
	paymentViewOnly := NewPaymentServer(New(db, "shop", nil, &testResource{version: "v1"}, viewOnly), recharge.Service{
		Configuration: configuration.Service{DB: db, Tenant: "shop"},
	})
	listRes, err = paymentViewOnly.ListRefundReviews(actor(7), &v1.RefundReviewListRequest{Current: 1, Size: 20})
	require.NoError(t, err)
	require.Equal(t, "0", listRes.Total)
	require.Equal(t, []string{v1.PermissionRechargeView}, viewOnly.seenActions)

	_, err = paymentViewOnly.ApproveRefundReview(actor(7), &v1.ApproveRefundReviewRequest{Id: "1", Revision: "1"})
	wantCode(t, err, xerr.Forbidden)
	_, err = paymentViewOnly.RejectRefundReview(actor(7), &v1.RejectRefundReviewRequest{Id: "1", Revision: "1", Reason: "no"})
	wantCode(t, err, xerr.Forbidden)

	// 3. 契约拦截器已通过 PermissionModeAny 缓存第二个权限时，authorizeAny 优先遍历全部缓存快路径，零回退 RPC。
	sysClient := &stubSystemReviewAccessClient{allowAction: v1.PermissionRechargeRefund}
	authzCtx, _, err := access.BusinessPolicy{System: sysClient}.ContractAuthorizer().Authorize(
		actor(7),
		[]string{v1.PermissionRechargeView, v1.PermissionRechargeRefund},
		contract.PermissionModeAny,
		0,
	)
	require.NoError(t, err)
	require.Equal(t, []string{v1.PermissionRechargeView, v1.PermissionRechargeRefund}, sysClient.calls)

	noFallback := &recordingPaymentPolicy{allowAction: "never-called"}
	paymentFast := NewPaymentServer(New(db, "shop", nil, &testResource{version: "v1"}, noFallback), recharge.Service{
		Configuration: configuration.Service{DB: db, Tenant: "shop"},
	})
	listRes, err = paymentFast.ListRefundReviews(authzCtx, &v1.RefundReviewListRequest{Current: 1, Size: 20})
	require.NoError(t, err)
	require.Equal(t, "0", listRes.Total)
	_, err = paymentFast.GetRefundReviewContext(authzCtx, &v1.IDRequest{Id: "1001"})
	wantCode(t, err, xerr.CommerceNotFound)
	require.Empty(t, noFallback.seenActions, "命中 HasContractPermission 缓存快路径后不得额外触发 policy.Authorize")
}
