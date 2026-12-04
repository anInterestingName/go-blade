// Package server 验证商品可退快照、消费留痕原子采集及退款审核 RPC 授权边界。
package server

import (
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/payment/configuration"
	"github.com/go-blade/services/commerce/internal/payment/recharge"
	"github.com/stretchr/testify/require"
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

// TestPaymentServerRefundReviewAuthorization 验证退款审核新增 6 个 RPC 的精确权限校验。
func TestPaymentServerRefundReviewAuthorization(t *testing.T) {
	db := sqliteDB(t)
	denyAll := &recordingPaymentPolicy{allowAction: v1.PermissionCatalogView}
	commerceSvc := New(db, "shop", nil, &testResource{version: "v1"}, denyAll)
	paymentSvc := NewPaymentServer(commerceSvc, recharge.Service{
		Configuration: configuration.Service{DB: db, Tenant: "shop"},
	})

	_, err := paymentSvc.ApplyMyRefund(actor(8), &v1.ApplyMyRefundRequest{RechargeId: "1", RequestId: "req_auth_check_01", Reason: "test"})
	require.Equal(t, v1.PermissionMyRecharge, denyAll.seenAction)
	wantCode(t, err, xerr.Forbidden)

	_, err = paymentSvc.CancelMyRefund(actor(8), &v1.CancelMyRefundRequest{Id: "1", Revision: "1"})
	require.Equal(t, v1.PermissionMyRecharge, denyAll.seenAction)
	wantCode(t, err, xerr.Forbidden)

	_, err = paymentSvc.ListRefundReviews(actor(7), &v1.RefundReviewListRequest{})
	require.Equal(t, v1.PermissionRechargeView, denyAll.seenAction)
	wantCode(t, err, xerr.Forbidden)

	_, err = paymentSvc.GetRefundReviewContext(actor(7), &v1.IDRequest{Id: "1"})
	require.Equal(t, v1.PermissionRechargeView, denyAll.seenAction)
	wantCode(t, err, xerr.Forbidden)

	_, err = paymentSvc.ApproveRefundReview(actor(7), &v1.ApproveRefundReviewRequest{Id: "1", Revision: "1"})
	require.Equal(t, v1.PermissionRechargeRefund, denyAll.seenAction)
	wantCode(t, err, xerr.Forbidden)

	_, err = paymentSvc.RejectRefundReview(actor(7), &v1.RejectRefundReviewRequest{Id: "1", Revision: "1", Reason: "no"})
	require.Equal(t, v1.PermissionRechargeRefund, denyAll.seenAction)
	wantCode(t, err, xerr.Forbidden)
}
