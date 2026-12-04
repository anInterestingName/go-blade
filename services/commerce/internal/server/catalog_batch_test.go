// Package server 验证商品批量上下架、批量迁移类目及批量逻辑删除接口的原子性、边界护栏、并发安全与RBAC授权。
package server

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

func assertSafeFailure(t *testing.T, f *v1.BatchProductFailure, wantID string, wantBizCode int) {
	t.Helper()
	require.NotNil(t, f)
	require.Equal(t, wantID, f.GetId())
	require.Equal(t, int32(wantBizCode), f.GetCode())
	msg := f.GetMessage()
	require.NotEmpty(t, msg)
	lower := strings.ToLower(msg)
	for _, forbidden := range []string{"blade_commerce_", "sql", "sqlite", "gorm", "constraint", "syntax", "secret_leak"} {
		require.NotContains(t, lower, forbidden)
	}
}

func failureMap(failures []*v1.BatchProductFailure) map[string]*v1.BatchProductFailure {
	out := make(map[string]*v1.BatchProductFailure, len(failures))
	for _, f := range failures {
		out[f.GetId()] = f
	}
	return out
}

// TestBatchSetProductStatusSuccess 验证三类交付商品批量上架与下架的全成功路径、CAS版本递增与SKU修订号推进。
func TestBatchSetProductStatusSuccess(t *testing.T) {
	s := shopUXServerWithProviders(t)
	ctx := actor(7)
	cat, err := s.SaveCategory(ctx, &v1.SaveCategoryRequest{Name: "批量类目", Status: 1})
	must(t, err)

	pCard, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: cat.Id, Code: "batch_card_1", Name: "卡密商品", DeliveryType: model.DeliveryCard})
	must(t, err)
	skuCard, err := s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: pCard.Id, Code: "batch_card_sku_1", Name: "卡密档", PointsPrice: "10", Status: 1})
	must(t, err)
	importTestCards(t, s, "batch", skuCard.Id, 1, "batch_pub")

	pFile, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: cat.Id, Code: "batch_file_1", Name: "文件商品", DeliveryType: model.DeliveryFile})
	must(t, err)
	skuFile, err := s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: pFile.Id, Code: "batch_file_sku_1", Name: "文件档", PointsPrice: "20", Status: 1})
	must(t, err)
	_, err = s.BindFile(ctx, &v1.BindFileRequest{SkuId: skuFile.Id, AttachId: "888", LockVersion: skuFile.LockVersion})
	must(t, err)

	pSvc, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: cat.Id, Code: "batch_svc_1", Name: "服务商品", DeliveryType: model.DeliveryService})
	must(t, err)
	_, err = s.SaveSKU(ctx, &v1.SaveSKURequest{
		ProductId:            pSvc.Id,
		Code:                 "batch_svc_sku_1",
		Name:                 "会员月卡",
		PointsPrice:          "30",
		Status:               1,
		ProviderCode:         "membership",
		EntitlementVersionId: "member-v1",
	})
	must(t, err)

	pubRes, err := s.BatchSetProductStatus(ctx, &v1.BatchSetProductStatusRequest{
		Status: int32(model.ProductPublished),
		Items: []*v1.BatchVersionedItem{
			{Id: pCard.Id, LockVersion: pCard.LockVersion},
			{Id: pFile.Id, LockVersion: pFile.LockVersion},
			{Id: pSvc.Id, LockVersion: pSvc.LockVersion},
		},
	})
	must(t, err)
	require.Equal(t, int32(3), pubRes.SucceededCount)
	require.Equal(t, int32(0), pubRes.FailedCount)
	require.Equal(t, []string{pCard.Id, pFile.Id, pSvc.Id}, pubRes.SucceededIds)
	require.Empty(t, pubRes.Failures)

	expectedAfterPub := map[string]string{
		pCard.Id: "2",
		pFile.Id: "3",
		pSvc.Id:  "2",
	}
	unpubItems := make([]*v1.BatchVersionedItem, 0, 3)
	for _, id := range []string{pCard.Id, pFile.Id, pSvc.Id} {
		d, err := s.GetProduct(ctx, &v1.IDRequest{Id: id})
		must(t, err)
		require.EqualValues(t, model.ProductPublished, d.Product.Status)
		require.Equal(t, "2", d.Product.LockVersion)
		require.Len(t, d.Skus, 1)
		require.Equal(t, expectedAfterPub[id], d.Skus[0].SaleRevision)
		unpubItems = append(unpubItems, &v1.BatchVersionedItem{Id: id, LockVersion: d.Product.LockVersion})
	}

	unpubRes, err := s.BatchSetProductStatus(ctx, &v1.BatchSetProductStatusRequest{
		Status: int32(model.ProductUnpublished),
		Items:  unpubItems,
	})
	must(t, err)
	require.Equal(t, int32(3), unpubRes.SucceededCount)
	require.Equal(t, int32(0), unpubRes.FailedCount)
	require.Equal(t, []string{pCard.Id, pFile.Id, pSvc.Id}, unpubRes.SucceededIds)
	require.Empty(t, unpubRes.Failures)

	expectedAfterUnpub := map[string]string{
		pCard.Id: "3",
		pFile.Id: "4",
		pSvc.Id:  "3",
	}
	for _, id := range []string{pCard.Id, pFile.Id, pSvc.Id} {
		d, err := s.GetProduct(ctx, &v1.IDRequest{Id: id})
		must(t, err)
		require.EqualValues(t, model.ProductUnpublished, d.Product.Status)
		require.Equal(t, "3", d.Product.LockVersion)
		require.Equal(t, expectedAfterUnpub[id], d.Skus[0].SaleRevision)
	}
}

// TestBatchMoveProductCategorySuccess 验证批量移动类目的全成功路径、版本递增及SKU成交修订号推进。
func TestBatchMoveProductCategorySuccess(t *testing.T) {
	s := service(t, sqliteDB(t))
	ctx := actor(7)
	catA, err := s.SaveCategory(ctx, &v1.SaveCategoryRequest{Name: "源类目", Status: 1})
	must(t, err)
	catB, err := s.SaveCategory(ctx, &v1.SaveCategoryRequest{Name: "目标类目", Status: 1})
	must(t, err)

	pDraft, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: catA.Id, Code: "move_draft", Name: "草稿品", DeliveryType: model.DeliveryCard})
	must(t, err)
	_, err = s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: pDraft.Id, Code: "move_draft_s1", Name: "档1", PointsPrice: "10", Status: 1})
	must(t, err)

	pPub, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: catA.Id, Code: "move_pub", Name: "上架品", DeliveryType: model.DeliveryCard})
	must(t, err)
	_, err = s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: pPub.Id, Code: "move_pub_s1", Name: "档1", PointsPrice: "10", Status: 1})
	must(t, err)
	_, err = s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: pPub.Id, Code: "move_pub_s2", Name: "档2", PointsPrice: "20", Status: 1})
	must(t, err)
	pPubSt, err := s.SetProductStatus(ctx, &v1.SetProductStatusRequest{Id: pPub.Id, Status: int32(model.ProductPublished), LockVersion: pPub.LockVersion})
	must(t, err)

	res, err := s.BatchMoveProductCategory(ctx, &v1.BatchMoveProductCategoryRequest{
		CategoryId: catB.Id,
		Items: []*v1.BatchVersionedItem{
			{Id: pDraft.Id, LockVersion: pDraft.LockVersion},
			{Id: pPub.Id, LockVersion: pPubSt.LockVersion},
		},
	})
	must(t, err)
	require.Equal(t, int32(2), res.SucceededCount)
	require.Equal(t, int32(0), res.FailedCount)
	require.Equal(t, []string{pDraft.Id, pPub.Id}, res.SucceededIds)
	require.Empty(t, res.Failures)

	d1, err := s.GetProduct(ctx, &v1.IDRequest{Id: pDraft.Id})
	must(t, err)
	require.Equal(t, catB.Id, d1.Product.CategoryId)
	require.Equal(t, "2", d1.Product.LockVersion)
	require.Equal(t, "2", d1.Skus[0].SaleRevision)

	d2, err := s.GetProduct(ctx, &v1.IDRequest{Id: pPub.Id})
	must(t, err)
	require.Equal(t, catB.Id, d2.Product.CategoryId)
	require.Equal(t, "3", d2.Product.LockVersion)
	require.Len(t, d2.Skus, 2)
	for _, sku := range d2.Skus {
		require.Equal(t, "3", sku.SaleRevision)
	}

	inA, err := s.ListProducts(ctx, &v1.ProductListRequest{CategoryId: catA.Id})
	must(t, err)
	require.Zero(t, inA.Total)

	inB, err := s.ListProducts(ctx, &v1.ProductListRequest{CategoryId: catB.Id})
	must(t, err)
	require.EqualValues(t, 2, inB.Total)
}

// TestBatchDeleteProductsSuccess 验证草稿与已下架且无引用商品的批量逻辑删除。
func TestBatchDeleteProductsSuccess(t *testing.T) {
	s := service(t, sqliteDB(t))
	ctx := actor(7)
	cat, err := s.SaveCategory(ctx, &v1.SaveCategoryRequest{Name: "删除类目", Status: 1})
	must(t, err)

	pDraft, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: cat.Id, Code: "del_draft", Name: "空草稿", DeliveryType: model.DeliveryCard})
	must(t, err)

	pSoftSKU, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: cat.Id, Code: "del_soft_sku", Name: "已删SKU草稿", DeliveryType: model.DeliveryCard})
	must(t, err)
	skuSoft, err := s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: pSoftSKU.Id, Code: "del_soft_sku_1", Name: "旧档", PointsPrice: "10", Status: 1})
	must(t, err)
	_, err = s.DeleteSKU(ctx, &v1.DeleteRequest{Id: skuSoft.Id, LockVersion: skuSoft.LockVersion})
	must(t, err)

	pUnpub, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: cat.Id, Code: "del_unpub", Name: "已下架无引用", DeliveryType: model.DeliveryCard})
	must(t, err)
	skuUnpub, err := s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: pUnpub.Id, Code: "del_unpub_1", Name: "下架前档", PointsPrice: "10", Status: 1})
	must(t, err)
	pUnpubPub, err := s.SetProductStatus(ctx, &v1.SetProductStatusRequest{Id: pUnpub.Id, Status: int32(model.ProductPublished), LockVersion: pUnpub.LockVersion})
	must(t, err)
	pUnpubOff, err := s.SetProductStatus(ctx, &v1.SetProductStatusRequest{Id: pUnpub.Id, Status: int32(model.ProductUnpublished), LockVersion: pUnpubPub.LockVersion})
	must(t, err)
	_, err = s.DeleteSKU(ctx, &v1.DeleteRequest{Id: skuUnpub.Id, LockVersion: skuUnpub.LockVersion})
	must(t, err)

	res, err := s.BatchDeleteProducts(ctx, &v1.BatchDeleteProductsRequest{
		Items: []*v1.BatchVersionedItem{
			{Id: pDraft.Id, LockVersion: pDraft.LockVersion},
			{Id: pSoftSKU.Id, LockVersion: pSoftSKU.LockVersion},
			{Id: pUnpub.Id, LockVersion: pUnpubOff.LockVersion},
		},
	})
	must(t, err)
	require.Equal(t, int32(3), res.SucceededCount)
	require.Equal(t, int32(0), res.FailedCount)
	require.Equal(t, []string{pDraft.Id, pSoftSKU.Id, pUnpub.Id}, res.SucceededIds)
	require.Empty(t, res.Failures)

	for _, tc := range []struct {
		id          string
		wantVersion int64
	}{
		{pDraft.Id, 2},
		{pSoftSKU.Id, 2},
		{pUnpub.Id, 4},
	} {
		var row model.Product
		must(t, s.db.WithContext(ctx).Table("blade_commerce_product").Where("tenant_id = ? AND id = ?", "shop", tc.id).Take(&row).Error)
		require.EqualValues(t, 1, row.IsDeleted)
		require.Equal(t, tc.wantVersion, row.LockVersion)

		_, err := s.GetProduct(ctx, &v1.IDRequest{Id: tc.id})
		wantCode(t, err, xerr.CommerceNotFound)
	}

	list, err := s.ListProducts(ctx, &v1.ProductListRequest{})
	must(t, err)
	require.Zero(t, list.Total)
}

// TestBatchSetProductStatusMixedPartialFailure 验证批量上架中正常项成功且各类异常项局部失败隔离。
func TestBatchSetProductStatusMixedPartialFailure(t *testing.T) {
	s := shopUXServerWithProviders(t)
	ctx7 := actor(7)
	ctx9 := actor(9)
	cat, err := s.SaveCategory(ctx7, &v1.SaveCategoryRequest{Name: "混合类目", Status: 1})
	must(t, err)

	okProd, err := s.SaveProduct(ctx7, &v1.SaveProductRequest{CategoryId: cat.Id, Code: "mix_ok", Name: "正常品", DeliveryType: model.DeliveryCard})
	must(t, err)
	_, err = s.SaveSKU(ctx7, &v1.SaveSKURequest{ProductId: okProd.Id, Code: "mix_ok_s1", Name: "档", PointsPrice: "10", Status: 1})
	must(t, err)

	unboundFile, err := s.SaveProduct(ctx7, &v1.SaveProductRequest{CategoryId: cat.Id, Code: "mix_file_unbound", Name: "未绑文件", DeliveryType: model.DeliveryFile})
	must(t, err)
	_, err = s.SaveSKU(ctx7, &v1.SaveSKURequest{ProductId: unboundFile.Id, Code: "mix_file_s1", Name: "档", PointsPrice: "10", Status: 1})
	must(t, err)

	staleProd, err := s.SaveProduct(ctx7, &v1.SaveProductRequest{CategoryId: cat.Id, Code: "mix_stale", Name: "冲突品", DeliveryType: model.DeliveryCard})
	must(t, err)
	_, err = s.SaveSKU(ctx7, &v1.SaveSKURequest{ProductId: staleProd.Id, Code: "mix_stale_s1", Name: "档", PointsPrice: "10", Status: 1})
	must(t, err)

	emptyProd, err := s.SaveProduct(ctx7, &v1.SaveProductRequest{CategoryId: cat.Id, Code: "mix_empty", Name: "无SKU品", DeliveryType: model.DeliveryCard})
	must(t, err)

	otherScopeProd, err := s.SaveProduct(ctx9, &v1.SaveProductRequest{CategoryId: cat.Id, Code: "mix_other", Name: "他人商品", DeliveryType: model.DeliveryCard})
	must(t, err)
	_, err = s.SaveSKU(ctx9, &v1.SaveSKURequest{ProductId: otherScopeProd.Id, Code: "mix_other_s1", Name: "档", PointsPrice: "10", Status: 1})
	must(t, err)

	s.policy = testPolicy{scope: database.DataScope{Type: database.DataScopeSelf}}
	res, err := s.BatchSetProductStatus(ctx7, &v1.BatchSetProductStatusRequest{
		Status: int32(model.ProductPublished),
		Items: []*v1.BatchVersionedItem{
			{Id: okProd.Id, LockVersion: okProd.LockVersion},
			{Id: unboundFile.Id, LockVersion: unboundFile.LockVersion},
			{Id: staleProd.Id, LockVersion: "99"},
			{Id: emptyProd.Id, LockVersion: emptyProd.LockVersion},
			{Id: otherScopeProd.Id, LockVersion: otherScopeProd.LockVersion},
		},
	})
	must(t, err)
	require.Equal(t, int32(1), res.SucceededCount)
	require.Equal(t, int32(4), res.FailedCount)
	require.Equal(t, []string{okProd.Id}, res.SucceededIds)
	require.Len(t, res.Failures, 4)

	fm := failureMap(res.Failures)
	assertSafeFailure(t, fm[unboundFile.Id], unboundFile.Id, xerr.CommerceFileUnavailable)
	assertSafeFailure(t, fm[staleProd.Id], staleProd.Id, xerr.CommerceConflict)
	assertSafeFailure(t, fm[emptyProd.Id], emptyProd.Id, xerr.CommerceNotSaleable)
	assertSafeFailure(t, fm[otherScopeProd.Id], otherScopeProd.Id, xerr.CommerceNotFound)

	dOK, err := s.GetProduct(ctx7, &v1.IDRequest{Id: okProd.Id})
	must(t, err)
	require.EqualValues(t, model.ProductPublished, dOK.Product.Status)
	require.Equal(t, "2", dOK.Product.LockVersion)

	for _, id := range []string{unboundFile.Id, staleProd.Id, emptyProd.Id} {
		d, err := s.GetProduct(ctx7, &v1.IDRequest{Id: id})
		must(t, err)
		require.EqualValues(t, model.ProductDraft, d.Product.Status)
	}
	s.policy = testPolicy{scope: database.DataScope{Type: database.DataScopeAll}}
	dOther, err := s.GetProduct(ctx9, &v1.IDRequest{Id: otherScopeProd.Id})
	must(t, err)
	require.EqualValues(t, model.ProductDraft, dOther.Product.Status)
}

// TestBatchMoveProductCategoryMixedAndPrecheckFailures 验证目标类目预检失败整批拦截以及合法目标下的逐条局部失败。
func TestBatchMoveProductCategoryMixedAndPrecheckFailures(t *testing.T) {
	s := service(t, sqliteDB(t))
	ctx7 := actor(7)
	ctx9 := actor(9)

	catSrc, err := s.SaveCategory(ctx7, &v1.SaveCategoryRequest{Name: "源类目", Status: 1})
	must(t, err)
	catDst, err := s.SaveCategory(ctx7, &v1.SaveCategoryRequest{Name: "目标类目", Status: 1})
	must(t, err)
	catDisabled, err := s.SaveCategory(ctx7, &v1.SaveCategoryRequest{Name: "停用类目", Status: 2})
	must(t, err)
	catOther, err := s.SaveCategory(ctx9, &v1.SaveCategoryRequest{Name: "他人类目", Status: 1})
	must(t, err)

	pOK, err := s.SaveProduct(ctx7, &v1.SaveProductRequest{CategoryId: catSrc.Id, Code: "mv_ok", Name: "正常迁移", DeliveryType: model.DeliveryCard})
	must(t, err)
	pStale, err := s.SaveProduct(ctx7, &v1.SaveProductRequest{CategoryId: catSrc.Id, Code: "mv_stale", Name: "版本冲突", DeliveryType: model.DeliveryCard})
	must(t, err)
	pOther, err := s.SaveProduct(ctx9, &v1.SaveProductRequest{CategoryId: catSrc.Id, Code: "mv_other", Name: "跨范围", DeliveryType: model.DeliveryCard})
	must(t, err)

	s.policy = testPolicy{scope: database.DataScope{Type: database.DataScopeSelf}}

	for _, badCatID := range []string{"", "0", "-1", "abc"} {
		_, err := s.BatchMoveProductCategory(ctx7, &v1.BatchMoveProductCategoryRequest{
			CategoryId: badCatID,
			Items:      []*v1.BatchVersionedItem{{Id: pOK.Id, LockVersion: pOK.LockVersion}},
		})
		require.Equal(t, codes.InvalidArgument, status.Code(err))
		wantCode(t, err, xerr.RequestParamError)
	}

	for _, missingOrForbiddenCat := range []string{"999999999999", catDisabled.Id, catOther.Id} {
		_, err := s.BatchMoveProductCategory(ctx7, &v1.BatchMoveProductCategoryRequest{
			CategoryId: missingOrForbiddenCat,
			Items:      []*v1.BatchVersionedItem{{Id: pOK.Id, LockVersion: pOK.LockVersion}},
		})
		require.Equal(t, codes.NotFound, status.Code(err))
		wantCode(t, err, xerr.CommerceNotFound)
	}

	dStillSrc, err := s.GetProduct(ctx7, &v1.IDRequest{Id: pOK.Id})
	must(t, err)
	require.Equal(t, catSrc.Id, dStillSrc.Product.CategoryId)
	require.Equal(t, pOK.LockVersion, dStillSrc.Product.LockVersion)

	res, err := s.BatchMoveProductCategory(ctx7, &v1.BatchMoveProductCategoryRequest{
		CategoryId: catDst.Id,
		Items: []*v1.BatchVersionedItem{
			{Id: pOK.Id, LockVersion: pOK.LockVersion},
			{Id: pStale.Id, LockVersion: "99"},
			{Id: pOther.Id, LockVersion: pOther.LockVersion},
		},
	})
	must(t, err)
	require.Equal(t, int32(1), res.SucceededCount)
	require.Equal(t, int32(2), res.FailedCount)
	require.Equal(t, []string{pOK.Id}, res.SucceededIds)

	fm := failureMap(res.Failures)
	assertSafeFailure(t, fm[pStale.Id], pStale.Id, xerr.CommerceConflict)
	assertSafeFailure(t, fm[pOther.Id], pOther.Id, xerr.CommerceNotFound)

	dMoved, err := s.GetProduct(ctx7, &v1.IDRequest{Id: pOK.Id})
	must(t, err)
	require.Equal(t, catDst.Id, dMoved.Product.CategoryId)
	require.Equal(t, "2", dMoved.Product.LockVersion)

	dStale, err := s.GetProduct(ctx7, &v1.IDRequest{Id: pStale.Id})
	must(t, err)
	require.Equal(t, catSrc.Id, dStale.Product.CategoryId)
}

// TestBatchDeleteProductsMixedPartialFailure 验证批量删除中已上架(含0SKU)、有有效SKU、CAS冲突与跨DataScope商品均被安全拒绝。
func TestBatchDeleteProductsMixedPartialFailure(t *testing.T) {
	s := service(t, sqliteDB(t))
	ctx7 := actor(7)
	ctx9 := actor(9)
	cat, err := s.SaveCategory(ctx7, &v1.SaveCategoryRequest{Name: "删混合类目", Status: 1})
	must(t, err)

	pDeletable, err := s.SaveProduct(ctx7, &v1.SaveProductRequest{CategoryId: cat.Id, Code: "del_mix_ok", Name: "可删除", DeliveryType: model.DeliveryCard})
	must(t, err)

	pPublished, err := s.SaveProduct(ctx7, &v1.SaveProductRequest{CategoryId: cat.Id, Code: "del_mix_pub", Name: "已上架含SKU", DeliveryType: model.DeliveryCard})
	must(t, err)
	_, err = s.SaveSKU(ctx7, &v1.SaveSKURequest{ProductId: pPublished.Id, Code: "del_mix_pub_s1", Name: "档", PointsPrice: "10", Status: 1})
	must(t, err)
	pPublishedSt, err := s.SetProductStatus(ctx7, &v1.SetProductStatusRequest{Id: pPublished.Id, Status: int32(model.ProductPublished), LockVersion: pPublished.LockVersion})
	must(t, err)

	// 构造无SKU但status=2的已上架记录，确保BatchDeleteProducts显式拦截status=2而非依赖SKU引用校验。
	pPubNoSKU, err := s.SaveProduct(ctx7, &v1.SaveProductRequest{CategoryId: cat.Id, Code: "del_mix_pub_nosku", Name: "已上架无SKU", DeliveryType: model.DeliveryCard})
	must(t, err)
	must(t, s.db.WithContext(ctx7).Table("blade_commerce_product").Where("tenant_id = ? AND id = ?", "shop", pPubNoSKU.Id).Update("status", model.ProductPublished).Error)

	pWithLiveSKU, err := s.SaveProduct(ctx7, &v1.SaveProductRequest{CategoryId: cat.Id, Code: "del_mix_livesku", Name: "含SKU草稿", DeliveryType: model.DeliveryCard})
	must(t, err)
	_, err = s.SaveSKU(ctx7, &v1.SaveSKURequest{ProductId: pWithLiveSKU.Id, Code: "del_mix_livesku_s1", Name: "档", PointsPrice: "10", Status: 1})
	must(t, err)

	pStale, err := s.SaveProduct(ctx7, &v1.SaveProductRequest{CategoryId: cat.Id, Code: "del_mix_stale", Name: "冲突草稿", DeliveryType: model.DeliveryCard})
	must(t, err)

	pOther, err := s.SaveProduct(ctx9, &v1.SaveProductRequest{CategoryId: cat.Id, Code: "del_mix_other", Name: "他人草稿", DeliveryType: model.DeliveryCard})
	must(t, err)

	s.policy = testPolicy{scope: database.DataScope{Type: database.DataScopeSelf}}
	res, err := s.BatchDeleteProducts(ctx7, &v1.BatchDeleteProductsRequest{
		Items: []*v1.BatchVersionedItem{
			{Id: pDeletable.Id, LockVersion: pDeletable.LockVersion},
			{Id: pPublished.Id, LockVersion: pPublishedSt.LockVersion},
			{Id: pPubNoSKU.Id, LockVersion: pPubNoSKU.LockVersion},
			{Id: pWithLiveSKU.Id, LockVersion: pWithLiveSKU.LockVersion},
			{Id: pStale.Id, LockVersion: "99"},
			{Id: pOther.Id, LockVersion: pOther.LockVersion},
		},
	})
	must(t, err)
	require.Equal(t, int32(1), res.SucceededCount)
	require.Equal(t, int32(5), res.FailedCount)
	require.Equal(t, []string{pDeletable.Id}, res.SucceededIds)
	require.Len(t, res.Failures, 5)

	fm := failureMap(res.Failures)
	assertSafeFailure(t, fm[pPublished.Id], pPublished.Id, xerr.CommerceDeleteForbidden)
	assertSafeFailure(t, fm[pPubNoSKU.Id], pPubNoSKU.Id, xerr.CommerceDeleteForbidden)
	assertSafeFailure(t, fm[pWithLiveSKU.Id], pWithLiveSKU.Id, xerr.CommerceDeleteForbidden)
	assertSafeFailure(t, fm[pStale.Id], pStale.Id, xerr.CommerceConflict)
	assertSafeFailure(t, fm[pOther.Id], pOther.Id, xerr.CommerceNotFound)

	var deletedCount int64
	must(t, s.db.WithContext(ctx7).Table("blade_commerce_product").Where("tenant_id = ? AND id = ? AND is_deleted = 1", "shop", pDeletable.Id).Count(&deletedCount).Error)
	require.EqualValues(t, 1, deletedCount)

	for _, aliveID := range []string{pPublished.Id, pPubNoSKU.Id, pWithLiveSKU.Id, pStale.Id, pOther.Id} {
		var row model.Product
		must(t, s.db.WithContext(ctx7).Table("blade_commerce_product").Where("tenant_id = ? AND id = ?", "shop", aliveID).Take(&row).Error)
		require.Zero(t, row.IsDeleted)
	}
}

// TestBatchProductInputGuardrails 验证空批、超50上限、50上限合法边界、重复ID、非法ID/版本号与非法状态护栏。
func TestBatchProductInputGuardrails(t *testing.T) {
	s := service(t, sqliteDB(t))
	ctx := actor(7)
	cat, err := s.SaveCategory(ctx, &v1.SaveCategoryRequest{Name: "护栏类目", Status: 1})
	must(t, err)

	items50 := make([]*v1.BatchVersionedItem, 0, 50)
	for i := 0; i < 50; i++ {
		p, err := s.SaveProduct(ctx, &v1.SaveProductRequest{
			CategoryId:   cat.Id,
			Code:         fmt.Sprintf("guard_p_%02d", i),
			Name:         fmt.Sprintf("护栏品%02d", i),
			DeliveryType: model.DeliveryCard,
		})
		must(t, err)
		items50 = append(items50, &v1.BatchVersionedItem{Id: p.Id, LockVersion: p.LockVersion})
	}

	// 验证刚好50条允许执行且0条失败，证明上限为闭区间 [1, 50]。
	catDst, err := s.SaveCategory(ctx, &v1.SaveCategoryRequest{Name: "护栏目标类目", Status: 1})
	must(t, err)
	res50, err := s.BatchMoveProductCategory(ctx, &v1.BatchMoveProductCategoryRequest{
		CategoryId: catDst.Id,
		Items:      items50,
	})
	must(t, err)
	require.Equal(t, int32(50), res50.SucceededCount)
	require.Equal(t, int32(0), res50.FailedCount)

	// 刷新版本号用于后续非法请求对比快照。
	refreshed50 := make([]*v1.BatchVersionedItem, 0, 50)
	for _, it := range items50 {
		refreshed50 = append(refreshed50, &v1.BatchVersionedItem{Id: it.Id, LockVersion: "2"})
	}
	items51 := append(append([]*v1.BatchVersionedItem(nil), refreshed50...), &v1.BatchVersionedItem{Id: "900000000000000001", LockVersion: "1"})

	assertInvalid := func(err error, wantBiz int) {
		t.Helper()
		require.Error(t, err)
		require.Equal(t, codes.InvalidArgument, status.Code(err))
		wantCode(t, err, wantBiz)
	}

	// nil 请求
	_, err = s.BatchSetProductStatus(ctx, nil)
	assertInvalid(err, xerr.RequestParamError)
	_, err = s.BatchMoveProductCategory(ctx, nil)
	assertInvalid(err, xerr.RequestParamError)
	_, err = s.BatchDeleteProducts(ctx, nil)
	assertInvalid(err, xerr.RequestParamError)

	// 0 条与 51 条
	for _, badItems := range [][]*v1.BatchVersionedItem{nil, {}, items51, {nil}} {
		_, err = s.BatchSetProductStatus(ctx, &v1.BatchSetProductStatusRequest{Status: int32(model.ProductPublished), Items: badItems})
		assertInvalid(err, xerr.RequestParamError)
		_, err = s.BatchMoveProductCategory(ctx, &v1.BatchMoveProductCategoryRequest{CategoryId: cat.Id, Items: badItems})
		assertInvalid(err, xerr.RequestParamError)
		_, err = s.BatchDeleteProducts(ctx, &v1.BatchDeleteProductsRequest{Items: badItems})
		assertInvalid(err, xerr.RequestParamError)
	}

	// 重复 ID
	dupItems := []*v1.BatchVersionedItem{refreshed50[0], refreshed50[0]}
	_, err = s.BatchSetProductStatus(ctx, &v1.BatchSetProductStatusRequest{Status: int32(model.ProductPublished), Items: dupItems})
	assertInvalid(err, xerr.RequestParamError)
	_, err = s.BatchMoveProductCategory(ctx, &v1.BatchMoveProductCategoryRequest{CategoryId: cat.Id, Items: dupItems})
	assertInvalid(err, xerr.RequestParamError)
	_, err = s.BatchDeleteProducts(ctx, &v1.BatchDeleteProductsRequest{Items: dupItems})
	assertInvalid(err, xerr.RequestParamError)

	// 非法 ID
	for _, badID := range []string{"", "0", "-1", "01", "abc"} {
		bad := []*v1.BatchVersionedItem{{Id: badID, LockVersion: "1"}}
		_, err = s.BatchSetProductStatus(ctx, &v1.BatchSetProductStatusRequest{Status: int32(model.ProductPublished), Items: bad})
		assertInvalid(err, xerr.RequestParamError)
		_, err = s.BatchMoveProductCategory(ctx, &v1.BatchMoveProductCategoryRequest{CategoryId: cat.Id, Items: bad})
		assertInvalid(err, xerr.RequestParamError)
		_, err = s.BatchDeleteProducts(ctx, &v1.BatchDeleteProductsRequest{Items: bad})
		assertInvalid(err, xerr.RequestParamError)
	}

	// 非法 lock_version
	for _, badVer := range []string{"", "0", "-1", "abc", "01", "9223372036854775808"} {
		bad := []*v1.BatchVersionedItem{{Id: refreshed50[0].Id, LockVersion: badVer}}
		_, err = s.BatchSetProductStatus(ctx, &v1.BatchSetProductStatusRequest{Status: int32(model.ProductPublished), Items: bad})
		assertInvalid(err, xerr.CommerceArithmeticInvalid)
		_, err = s.BatchMoveProductCategory(ctx, &v1.BatchMoveProductCategoryRequest{CategoryId: cat.Id, Items: bad})
		assertInvalid(err, xerr.CommerceArithmeticInvalid)
		_, err = s.BatchDeleteProducts(ctx, &v1.BatchDeleteProductsRequest{Items: bad})
		assertInvalid(err, xerr.CommerceArithmeticInvalid)
	}

	// 非法目标状态
	for _, badStatus := range []int32{0, int32(model.ProductDraft), 4, 99, -1} {
		_, err = s.BatchSetProductStatus(ctx, &v1.BatchSetProductStatusRequest{Status: badStatus, Items: refreshed50[:1]})
		assertInvalid(err, xerr.RequestParamError)
	}

	// 确认所有商品均未受上述被拒调用污染。
	var movedCount int64
	must(t, s.db.WithContext(ctx).Table("blade_commerce_product").Where("tenant_id = ? AND category_id = ? AND lock_version = 2 AND status = 1 AND is_deleted = 0", "shop", catDst.Id).Count(&movedCount).Error)
	require.EqualValues(t, 50, movedCount)
}

// TestBatchFailureSanitizationOnInternalError 验证单条遭遇未预期底层数据库错误时仅返回脱敏错误码与通用提示，绝不透出SQL细节。
func TestBatchFailureSanitizationOnInternalError(t *testing.T) {
	s := service(t, sqliteDB(t))
	ctx := actor(7)
	catSrc, err := s.SaveCategory(ctx, &v1.SaveCategoryRequest{Name: "故障源类目", Status: 1})
	must(t, err)
	catDst, err := s.SaveCategory(ctx, &v1.SaveCategoryRequest{Name: "故障目标类目", Status: 1})
	must(t, err)

	p1, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: catSrc.Id, Code: "san_p1", Name: "正常项", DeliveryType: model.DeliveryCard})
	must(t, err)
	p2, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: catSrc.Id, Code: "san_p2", Name: "故障项", DeliveryType: model.DeliveryCard})
	must(t, err)

	const cbName = "test_batch_internal_sql_leak"
	updateCalls := 0
	must(t, s.db.Callback().Update().After("gorm:update").Register(cbName, func(tx *gorm.DB) {
		if tx.Statement.Table == "blade_commerce_product" {
			updateCalls++
			if updateCalls == 2 {
				tx.AddError(errors.New("SELECT * FROM blade_commerce_product WHERE secret_leak = 1; sqlite syntax constraint"))
			}
		}
	}))
	t.Cleanup(func() { _ = s.db.Callback().Update().Remove(cbName) })

	res, err := s.BatchMoveProductCategory(ctx, &v1.BatchMoveProductCategoryRequest{
		CategoryId: catDst.Id,
		Items: []*v1.BatchVersionedItem{
			{Id: p1.Id, LockVersion: p1.LockVersion},
			{Id: p2.Id, LockVersion: p2.LockVersion},
		},
	})
	must(t, err)
	require.Equal(t, int32(1), res.SucceededCount)
	require.Equal(t, int32(1), res.FailedCount)
	require.Equal(t, []string{p1.Id}, res.SucceededIds)
	require.Len(t, res.Failures, 1)

	assertSafeFailure(t, res.Failures[0], p2.Id, xerr.ServerCommonError)
	require.Equal(t, "商城操作失败，请稍后重试", res.Failures[0].GetMessage())

	d1, err := s.GetProduct(ctx, &v1.IDRequest{Id: p1.Id})
	must(t, err)
	require.Equal(t, catDst.Id, d1.Product.CategoryId)

	d2, err := s.GetProduct(ctx, &v1.IDRequest{Id: p2.Id})
	must(t, err)
	require.Equal(t, catSrc.Id, d2.Product.CategoryId)
	require.Equal(t, p2.LockVersion, d2.Product.LockVersion)
}

// TestBatchProductRBACPermissions 验证3个批量RPC与既有权限码精确对齐，以及缺失策略或未认证请求被拦截。
func TestBatchProductRBACPermissions(t *testing.T) {
	s := service(t, sqliteDB(t))
	ctx := actor(7)
	cat, err := s.SaveCategory(ctx, &v1.SaveCategoryRequest{Name: "权限类目", Status: 1})
	must(t, err)
	catDst, err := s.SaveCategory(ctx, &v1.SaveCategoryRequest{Name: "权限目标类目", Status: 1})
	must(t, err)
	p, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: cat.Id, Code: "rbac_p", Name: "权限品", DeliveryType: model.DeliveryCard})
	must(t, err)
	item := []*v1.BatchVersionedItem{{Id: p.Id, LockVersion: p.LockVersion}}

	// 1. 仅拒绝 publish 权限：BatchSetProductStatus 被拒，其余两个仍可走通授权。
	s.policy = selectivePolicy{
		scope:  database.DataScope{Type: database.DataScopeAll},
		denied: map[string]bool{v1.PermissionCatalogPublish: true},
	}
	_, err = s.BatchSetProductStatus(ctx, &v1.BatchSetProductStatusRequest{Status: int32(model.ProductPublished), Items: item})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	wantCode(t, err, xerr.Forbidden)

	mvRes, err := s.BatchMoveProductCategory(ctx, &v1.BatchMoveProductCategoryRequest{CategoryId: catDst.Id, Items: item})
	must(t, err)
	require.Equal(t, int32(1), mvRes.SucceededCount)
	item[0].LockVersion = "2"

	// 2. 仅拒绝 edit 权限：BatchMoveProductCategory 被拒。
	s.policy = selectivePolicy{
		scope:  database.DataScope{Type: database.DataScopeAll},
		denied: map[string]bool{v1.PermissionCatalogEdit: true},
	}
	_, err = s.BatchMoveProductCategory(ctx, &v1.BatchMoveProductCategoryRequest{CategoryId: cat.Id, Items: item})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	wantCode(t, err, xerr.Forbidden)

	// 3. 仅拒绝 delete 权限：BatchDeleteProducts 被拒；授权后可删除。
	s.policy = selectivePolicy{
		scope:  database.DataScope{Type: database.DataScopeAll},
		denied: map[string]bool{v1.PermissionCatalogDelete: true},
	}
	_, err = s.BatchDeleteProducts(ctx, &v1.BatchDeleteProductsRequest{Items: item})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	wantCode(t, err, xerr.Forbidden)

	// 4. nil policy 拒绝。
	s.policy = nil
	_, err = s.BatchSetProductStatus(ctx, &v1.BatchSetProductStatusRequest{Status: int32(model.ProductPublished), Items: item})
	wantCode(t, err, xerr.CommerceScopeUnavailable)
	_, err = s.BatchMoveProductCategory(ctx, &v1.BatchMoveProductCategoryRequest{CategoryId: cat.Id, Items: item})
	wantCode(t, err, xerr.CommerceScopeUnavailable)
	_, err = s.BatchDeleteProducts(ctx, &v1.BatchDeleteProductsRequest{Items: item})
	wantCode(t, err, xerr.CommerceScopeUnavailable)

	// 5. 未认证上下文拒绝。
	s.policy = testPolicy{scope: database.DataScope{Type: database.DataScopeAll}}
	_, err = s.BatchSetProductStatus(context.Background(), &v1.BatchSetProductStatusRequest{Status: int32(model.ProductPublished), Items: item})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	_, err = s.BatchMoveProductCategory(context.Background(), &v1.BatchMoveProductCategoryRequest{CategoryId: cat.Id, Items: item})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	_, err = s.BatchDeleteProducts(context.Background(), &v1.BatchDeleteProductsRequest{Items: item})
	require.Equal(t, codes.Unauthenticated, status.Code(err))

	// 6. 恢复删除权限后验证最终删除成功。
	delRes, err := s.BatchDeleteProducts(ctx, &v1.BatchDeleteProductsRequest{Items: item})
	must(t, err)
	require.Equal(t, int32(1), delRes.SucceededCount)
}
