package server

import (
	"fmt"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func importCardsForTest(t *testing.T, s *Server, skuID, sourceName, reqID string, contents ...string) *v1.BatchSummary {
	t.Helper()
	ctx := actor(7)
	pre, err := s.PreviewCards(ctx, &v1.PreviewCardsRequest{
		SkuId:      skuID,
		SourceName: sourceName,
		Contents:   contents,
	})
	require.NoError(t, err)
	require.True(t, pre.Valid)
	batch, err := s.ImportCards(ctx, &v1.ImportCardsRequest{
		SkuId:         skuID,
		SourceName:    sourceName,
		Contents:      contents,
		PreviewDigest: pre.PreviewDigest,
		RequestId:     reqID,
	})
	require.NoError(t, err)
	return batch
}

func TestInventoryV2ReadsLookupBatchOpsAndCrossSKUTransfer(t *testing.T) {
	s := service(t, sqliteDB(t))
	admin := actor(7)
	otherAdmin := actor(9)
	buyer := actor(8)

	fund(t, s, 8, "5000", "inv_v2_fund_buyer_01")

	cat, err := s.SaveCategory(admin, &v1.SaveCategoryRequest{Name: "卡密工作台类目", Status: 1})
	require.NoError(t, err)

	// 创建两个 CARD 商品（含多规格与自定义格式）以及一个 FILE 商品（应被 sku-options 排除）。
	pA, err := s.SaveProduct(admin, &v1.SaveProductRequest{
		CategoryId:      cat.Id,
		Code:            "inv_prod_a",
		Name:            "商品A",
		DeliveryType:    model.DeliveryCard,
		UsageButtonText: "去官网",
		RedeemUrl:       "https://a.example.com",
	})
	require.NoError(t, err)
	skuA1, err := s.SaveSKU(admin, &v1.SaveSKURequest{
		ProductId:       pA.Id,
		Code:            "sku_a1",
		Name:            "美区A1",
		PointsPrice:     "20",
		Status:          1,
		Sort:            1,
		UsageButtonText: "美区激活",
		RedeemUrl:       "https://us.example.com",
	})
	require.NoError(t, err)
	skuA2, err := s.SaveSKU(admin, &v1.SaveSKURequest{
		ProductId:   pA.Id,
		Code:        "sku_a2",
		Name:        "港区A2",
		PointsPrice: "30",
		Status:      1,
		Sort:        2,
	})
	require.NoError(t, err)

	pB, err := s.SaveProduct(admin, &v1.SaveProductRequest{
		CategoryId:   cat.Id,
		Code:         "inv_prod_b",
		Name:         "商品B",
		DeliveryType: model.DeliveryCard,
	})
	require.NoError(t, err)
	skuB1, err := s.SaveSKU(admin, &v1.SaveSKURequest{
		ProductId:      pB.Id,
		Code:           "sku_b1",
		Name:           "日区B1",
		PointsPrice:    "40",
		Status:         1,
		CardFormatMode: model.SKUCardFormatCustom,
		CardFormat: &v1.CardFormat{
			Mode:      model.CardFormatStructured,
			Delimiter: "----",
			Fields: []*v1.CardFormatField{
				{Label: "账号", Required: true, Sensitive: false},
				{Label: "密码", Required: true, Sensitive: true},
			},
		},
	})
	require.NoError(t, err)

	pFile, err := s.SaveProduct(admin, &v1.SaveProductRequest{
		CategoryId:   cat.Id,
		Code:         "inv_prod_file",
		Name:         "非卡密商品",
		DeliveryType: model.DeliveryFile,
	})
	require.NoError(t, err)
	_, err = s.SaveSKU(admin, &v1.SaveSKURequest{
		ProductId:   pFile.Id,
		Code:        "sku_file",
		Name:        "文件档",
		PointsPrice: "10",
		Status:      1,
	})
	require.NoError(t, err)

	// 导入库存并上架商品A与商品B。
	batchA1 := importCardsForTest(t, s, skuA1.Id, "供应商一号", "inv_v2_imp_a1_0001", "A1-CARD-001", "A1-CARD-002", "A1-CARD-003", "A1-CARD-004")
	batchA2 := importCardsForTest(t, s, skuA2.Id, "供应商二号", "inv_v2_imp_a2_0001", "A2-CARD-001", "A2-CARD-002")
	_, err = s.SetProductStatus(admin, &v1.SetProductStatusRequest{Id: pA.Id, Status: 2, LockVersion: pA.LockVersion})
	require.NoError(t, err)
	_, err = s.SetProductStatus(admin, &v1.SetProductStatusRequest{Id: pB.Id, Status: 2, LockVersion: pB.LockVersion})
	require.NoError(t, err)

	// 买家购买 skuA1 的 1 张卡密（产生 1 张已售卡密 + 关联订单号）。
	detailA, err := s.GetShopProduct(buyer, &v1.IDRequest{Id: pA.Id})
	require.NoError(t, err)
	ord, err := s.Redeem(buyer, &v1.RedeemRequest{
		SkuId:            skuA1.Id,
		Quantity:         1,
		SaleRevision:     detailA.Skus[0].SaleRevision,
		SettlementMethod: model.AssetPoints,
		RequestId:        "inv_v2_redeem_a1_01",
	})
	require.NoError(t, err)

	// 1. 验证 ListInventorySKUOptions 单次聚合与 KPI。
	skuOpts, err := s.ListInventorySKUOptions(admin, &v1.InventorySKUOptionsRequest{})
	require.NoError(t, err)
	require.Len(t, skuOpts.Records, 3)
	require.EqualValues(t, 3, skuOpts.TotalSkus)
	require.EqualValues(t, 5, skuOpts.TotalAvailable) // A1:3, A2:2, B1:0
	require.EqualValues(t, 1, skuOpts.TotalSold)
	require.EqualValues(t, 0, skuOpts.TotalDisabled)
	require.EqualValues(t, 1, skuOpts.ZeroStockSkus) // B1:0
	require.EqualValues(t, 2, skuOpts.LowStockSkus)  // A1:3, A2:2 (default threshold=5)
	require.EqualValues(t, 3, skuOpts.AlertSkuCount)
	require.Equal(t, "美区激活", skuOpts.Records[0].EffectiveUsageButtonText)
	require.Equal(t, "https://us.example.com", skuOpts.Records[0].EffectiveRedeemUrl)
	require.True(t, skuOpts.Records[0].HasCustomDelivery)
	require.False(t, skuOpts.Records[0].HasCustomFormat)
	require.Equal(t, "https://a.example.com", skuOpts.Records[1].EffectiveRedeemUrl)
	require.True(t, skuOpts.Records[2].HasCustomFormat)
	require.Equal(t, "structured", skuOpts.Records[2].EffectiveCardFormat.GetMode())

	// 2. 验证 ListCards 增强字段、status_counts、order_no 与时间窗筛选、零明文。
	allCards, err := s.ListCards(admin, &v1.InventoryListRequest{ProductId: pA.Id, Current: 1, Size: 20})
	require.NoError(t, err)
	require.EqualValues(t, 6, allCards.Total)
	require.NotNil(t, allCards.StatusCounts)
	require.EqualValues(t, 6, allCards.StatusCounts.All)
	require.EqualValues(t, 5, allCards.StatusCounts.Available)
	require.EqualValues(t, 1, allCards.StatusCounts.Sold)
	require.EqualValues(t, 0, allCards.StatusCounts.Disabled)
	for _, rec := range allCards.Records {
		require.Equal(t, "******", rec.MaskedContent)
		require.Equal(t, pA.Id, rec.ProductId)
		require.Equal(t, "商品A", rec.ProductName)
		require.NotEmpty(t, rec.CreateTime)
		require.NotEmpty(t, rec.BatchSourceName)
	}

	byOrderNo, err := s.ListCards(admin, &v1.InventoryListRequest{OrderNo: ord.Order.OrderNo, Current: 1, Size: 20})
	require.NoError(t, err)
	require.EqualValues(t, 1, byOrderNo.Total)
	require.Equal(t, ord.Order.Id, byOrderNo.Records[0].OrderId)
	require.Equal(t, ord.Order.OrderNo, byOrderNo.Records[0].OrderNo)
	require.NotEmpty(t, byOrderNo.Records[0].SoldTime)
	require.Equal(t, "******", byOrderNo.Records[0].MaskedContent)

	soldCardID := byOrderNo.Records[0].Id

	// 时间窗过滤与非法时间拒绝。
	now := time.Now().UTC()
	inWindow, err := s.ListCards(admin, &v1.InventoryListRequest{
		SkuId:    skuA1.Id,
		FromTime: now.Add(-time.Hour).Format(time.RFC3339Nano),
		ToTime:   now.Add(time.Hour).Format(time.RFC3339Nano),
	})
	require.NoError(t, err)
	require.EqualValues(t, 4, inWindow.Total)
	_, err = s.ListCards(admin, &v1.InventoryListRequest{FromTime: now.Format(time.RFC3339Nano), ToTime: now.Add(-time.Minute).Format(time.RFC3339Nano)})
	wantCode(t, err, xerr.RequestParamError)

	// 3. 验证 ListCardBatches 联动筛选与分布统计。
	batchesA, err := s.ListCardBatches(admin, &v1.InventoryListRequest{ProductId: pA.Id, Current: 1, Size: 20})
	require.NoError(t, err)
	require.EqualValues(t, 2, batchesA.Total)
	for _, b := range batchesA.Records {
		if b.Id == batchA1.Id {
			require.EqualValues(t, 3, b.AvailableCount)
			require.EqualValues(t, 1, b.SoldCount)
			require.EqualValues(t, 0, b.DisabledCount)
			require.Equal(t, "商品A", b.ProductName)
			require.Equal(t, "sku_a1", b.SkuCode)
		} else if b.Id == batchA2.Id {
			require.EqualValues(t, 2, b.AvailableCount)
		}
	}

	// 4. 验证 LookupCardByContent 命中已售卡并关联订单号，绝无明文。
	lookupSold, err := s.LookupCardByContent(admin, &v1.LookupCardByContentRequest{CardContent: "A1-CARD-001"})
	require.NoError(t, err)
	require.Len(t, lookupSold.Records, 1)
	require.Equal(t, soldCardID, lookupSold.Records[0].Id)
	require.Equal(t, ord.Order.OrderNo, lookupSold.Records[0].OrderNo)
	require.Equal(t, "******", lookupSold.Records[0].MaskedContent)

	// 5. 验证 BatchSetCardStatus：勾选批量停用（混入已售卡密时跳过已售并汇报原因），再批量启用。
	cardsA1, err := s.ListCards(admin, &v1.InventoryListRequest{SkuId: skuA1.Id, Current: 1, Size: 20})
	require.NoError(t, err)
	var unsoldA1IDs []string
	for _, rec := range cardsA1.Records {
		if rec.Status == 1 {
			unsoldA1IDs = append(unsoldA1IDs, rec.Id)
		}
	}
	require.Len(t, unsoldA1IDs, 3)

	disableRes, err := s.BatchSetCardStatus(admin, &v1.BatchSetCardStatusRequest{
		Ids:    []string{unsoldA1IDs[0], unsoldA1IDs[1], soldCardID},
		Status: 3,
	})
	require.NoError(t, err)
	require.EqualValues(t, 2, disableRes.SucceededCount)
	require.EqualValues(t, 1, disableRes.SkippedCount)
	require.EqualValues(t, 1, disableRes.SkippedSoldCount)
	require.Equal(t, []string{soldCardID}, disableRes.SkippedIds)
	require.Len(t, disableRes.Failures, 1)
	require.Equal(t, "SOLD_PROTECTED", disableRes.Failures[0].Code)

	// 6. 验证 BatchDeleteCards 硬性拦截已售卡密并整体回滚。
	_, err = s.BatchDeleteCards(admin, &v1.BatchDeleteCardsRequest{Ids: []string{unsoldA1IDs[2], soldCardID}})
	wantCode(t, err, xerr.CommerceDeleteForbidden)

	// 确认 unsoldA1IDs[2] 依然保持未删除状态。
	checkAlive, err := s.LookupCardByContent(admin, &v1.LookupCardByContentRequest{CardContent: "A1-CARD-002", SkuId: skuA1.Id})
	require.NoError(t, err)
	require.Len(t, checkAlive.Records, 1)

	// 7. 验证 TransferCards：跨商品转移（含 1 张已停用与 1 张可售卡密）到 skuB1，并验证买家购买 skuB1 后可正常解密。
	// 先把 skuB1 设为普通 plain 或保留 structured（TransferCards 不要求格式强校验，买家端会降级展示原文且可解密）。
	_, err = s.TransferCards(admin, &v1.TransferCardsRequest{
		Ids:         []string{unsoldA1IDs[0], soldCardID},
		TargetSkuId: skuB1.Id,
	})
	wantCode(t, err, xerr.CommerceDeleteForbidden)

	// 目标规格已存在相同卡密时防重拒绝（使用宽松模式导入非标卡密到 structured SKU）。
	strictFalse := false
	preB1Seed, err := s.PreviewCards(admin, &v1.PreviewCardsRequest{
		SkuId:        skuB1.Id,
		SourceName:   "目标预置",
		Contents:     []string{"A1-CARD-003"},
		StrictFormat: &strictFalse,
	})
	require.NoError(t, err)
	require.True(t, preB1Seed.Valid)
	require.EqualValues(t, 1, preB1Seed.RelaxedFallbackCount)
	batchB1Seed, err := s.ImportCards(admin, &v1.ImportCardsRequest{
		SkuId:         skuB1.Id,
		SourceName:    "目标预置",
		Contents:      []string{"A1-CARD-003"},
		PreviewDigest: preB1Seed.PreviewDigest,
		RequestId:     "inv_v2_imp_b1_seed",
		StrictFormat:  &strictFalse,
	})
	require.NoError(t, err)
	require.EqualValues(t, 1, batchB1Seed.CardCount)

	// 转移到自身 SKU 拒绝。
	_, err = s.TransferCards(admin, &v1.TransferCardsRequest{
		Ids:         []string{unsoldA1IDs[0]},
		TargetSkuId: skuA1.Id,
	})
	wantCode(t, err, xerr.RequestParamError)

	// 转移 A1-CARD-003（与 skuB1 冲突）应返回 CommerceConflict。
	lookupDup, err := s.LookupCardByContent(admin, &v1.LookupCardByContentRequest{CardContent: "A1-CARD-003", SkuId: skuA1.Id})
	require.NoError(t, err)
	require.Len(t, lookupDup.Records, 1)
	_, err = s.TransferCards(admin, &v1.TransferCardsRequest{
		Ids:         []string{lookupDup.Records[0].Id},
		TargetSkuId: skuB1.Id,
	})
	wantCode(t, err, xerr.CommerceConflict)

	// 正常跨商品转移 2 张卡密（1 张停用 A1-CARD-004，1 张可售 A1-CARD-002）到 skuB1。
	transferIDs := []string{unsoldA1IDs[0], unsoldA1IDs[2]}
	xferRes, err := s.TransferCards(admin, &v1.TransferCardsRequest{
		Ids:         transferIDs,
		TargetSkuId: skuB1.Id,
		SourceName:  "从A1跨商品调拨",
	})
	require.NoError(t, err)
	require.EqualValues(t, 2, xferRes.SucceededCount)
	require.NotEmpty(t, xferRes.TransferBatchId)
	require.Equal(t, skuB1.Id, xferRes.TargetSkuId)
	require.Equal(t, "从A1跨商品调拨", xferRes.SourceName)

	// 启用刚转移过去的停用卡并验证买家可成功购买 skuB1 并正常解密取货！
	enableXfer, err := s.BatchSetCardStatus(admin, &v1.BatchSetCardStatusRequest{Ids: transferIDs, Status: 1})
	require.NoError(t, err)
	require.EqualValues(t, 1, enableXfer.SucceededCount)
	require.EqualValues(t, 1, enableXfer.SkippedCount)

	detailB, err := s.GetShopProduct(buyer, &v1.IDRequest{Id: pB.Id})
	require.NoError(t, err)
	require.Equal(t, "3", detailB.Skus[0].AvailableStock) // 1 原有 + 2 转移

	ordB, err := s.Redeem(buyer, &v1.RedeemRequest{
		SkuId:            skuB1.Id,
		Quantity:         3,
		SaleRevision:     detailB.Skus[0].SaleRevision,
		SettlementMethod: model.AssetPoints,
		RequestId:        "inv_v2_redeem_b1_01",
	})
	require.NoError(t, err)
	deliveryB, err := s.GetMyDelivery(buyer, &v1.IDRequest{Id: ordB.Order.Id})
	require.NoError(t, err)
	require.Len(t, deliveryB.Records, 3)

	// 8. 验证 BatchOperateCardsByScope：按 batch_id 整批停用/启用/清理未售（自动跳过已售），以及按 sku_id 清理已停用。
	// batchA1 原有 4 张：1 张已售，2 张已转移到 skuB1，当前剩 1 张停用（unsoldA1IDs[1]）。
	enableScopeRes, err := s.BatchOperateCardsByScope(admin, &v1.BatchOperateCardsByScopeRequest{
		BatchId: batchA1.Id,
		Action:  "enable_disabled",
	})
	require.NoError(t, err)
	require.EqualValues(t, 1, enableScopeRes.SucceededCount)
	require.EqualValues(t, 1, enableScopeRes.SkippedSoldCount)
	require.Equal(t, []string{soldCardID}, enableScopeRes.SkippedIds)

	disableScopeRes, err := s.BatchOperateCardsByScope(admin, &v1.BatchOperateCardsByScopeRequest{
		BatchId: batchA1.Id,
		Action:  "disable_available",
	})
	require.NoError(t, err)
	require.EqualValues(t, 1, disableScopeRes.SucceededCount)
	require.EqualValues(t, 1, disableScopeRes.SkippedSoldCount)

	delDisabledSKU, err := s.BatchOperateCardsByScope(admin, &v1.BatchOperateCardsByScopeRequest{
		SkuId:  skuA1.Id,
		Action: "delete_disabled",
	})
	require.NoError(t, err)
	require.EqualValues(t, 1, delDisabledSKU.SucceededCount)
	require.EqualValues(t, 1, delDisabledSKU.SkippedSoldCount)

	// skuA2 整批清理未售（batchA2 2 张未售）。
	delUnsoldBatch, err := s.BatchOperateCardsByScope(admin, &v1.BatchOperateCardsByScopeRequest{
		BatchId: batchA2.Id,
		Action:  "delete_unsold",
	})
	require.NoError(t, err)
	require.EqualValues(t, 2, delUnsoldBatch.SucceededCount)
	require.EqualValues(t, 0, delUnsoldBatch.SkippedSoldCount)

	// 清空 skuA2 全部未售卡且无订单引用后，允许逻辑删除 skuA2！
	dA, err := s.GetProduct(admin, &v1.IDRequest{Id: pA.Id})
	require.NoError(t, err)
	_, err = s.DeleteSKU(admin, &v1.DeleteRequest{Id: skuA2.Id, LockVersion: dA.Skus[1].LockVersion})
	require.NoError(t, err)

	// 9. 验证 1~200 批量上限与参数护栏。
	over200 := make([]string, 201)
	for j := range over200 {
		over200[j] = fmt.Sprintf("%d", 900000000000000100+j)
	}
	_, err = s.BatchSetCardStatus(admin, &v1.BatchSetCardStatusRequest{Ids: over200, Status: 3})
	wantCode(t, err, xerr.RequestParamError)
	_, err = s.BatchDeleteCards(admin, &v1.BatchDeleteCardsRequest{Ids: over200})
	wantCode(t, err, xerr.RequestParamError)
	_, err = s.TransferCards(admin, &v1.TransferCardsRequest{Ids: over200, TargetSkuId: skuB1.Id})
	wantCode(t, err, xerr.RequestParamError)
	_, err = s.BatchOperateCardsByScope(admin, &v1.BatchOperateCardsByScopeRequest{BatchId: batchA1.Id, SkuId: skuA1.Id, Action: "delete_unsold"})
	wantCode(t, err, xerr.RequestParamError)
	_, err = s.BatchOperateCardsByScope(admin, &v1.BatchOperateCardsByScopeRequest{BatchId: batchA1.Id, Action: "invalid_action"})
	wantCode(t, err, xerr.RequestParamError)

	// 10. 验证 RBAC 与 DataScope 隔离。
	s.policy = testPolicy{scope: database.DataScope{Type: database.DataScopeSelf}}
	optsOther, err := s.ListInventorySKUOptions(otherAdmin, &v1.InventorySKUOptionsRequest{})
	require.NoError(t, err)
	require.Empty(t, optsOther.Records)

	lookupOther, err := s.LookupCardByContent(otherAdmin, &v1.LookupCardByContentRequest{CardContent: "A1-CARD-001"})
	require.NoError(t, err)
	require.Empty(t, lookupOther.Records)

	s.policy = testPolicy{deny: true}
	for _, err := range []error{
		func() error { _, e := s.ListInventorySKUOptions(admin, &v1.InventorySKUOptionsRequest{}); return e }(),
		func() error {
			_, e := s.LookupCardByContent(admin, &v1.LookupCardByContentRequest{CardContent: "A1-CARD-001"})
			return e
		}(),
		func() error {
			_, e := s.BatchSetCardStatus(admin, &v1.BatchSetCardStatusRequest{Ids: []string{soldCardID}, Status: 3})
			return e
		}(),
		func() error {
			_, e := s.BatchDeleteCards(admin, &v1.BatchDeleteCardsRequest{Ids: []string{soldCardID}})
			return e
		}(),
		func() error {
			_, e := s.BatchOperateCardsByScope(admin, &v1.BatchOperateCardsByScopeRequest{BatchId: batchA1.Id, Action: "delete_unsold"})
			return e
		}(),
		func() error {
			_, e := s.TransferCards(admin, &v1.TransferCardsRequest{Ids: []string{soldCardID}, TargetSkuId: skuB1.Id})
			return e
		}(),
	} {
		require.Equal(t, codes.PermissionDenied, status.Code(err))
		wantCode(t, err, xerr.Forbidden)
	}
}
