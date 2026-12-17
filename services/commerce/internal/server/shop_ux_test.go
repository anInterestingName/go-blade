// Package server 验证商城上货、须知和成交快照。
package server

import (
	"context"
	"fmt"
	"strings"
	"testing"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	rv1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/catalog"
	"github.com/go-blade/services/commerce/internal/config"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/servicefulfillment"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// TestShopUX 验证全品类的一站式写入、成交和复制。
func TestShopUX(t *testing.T) {
	exerciseShopUX(t, service(t, sqliteDB(t)))
}

func exerciseShopUX(t *testing.T, base *Server) {
	t.Helper()
	_, client := membershipRPC(t)
	s := NewWithProviders(base.db, "shop", base.inventory.Keys, base.files.Resource, base.policy, servicefulfillment.Providers{
		"membership": {
			Config: config.FulfillmentProvider{Name: "会员", TenantIDs: []string{"shop"}, SalesEnabled: true},
			Client: fulfillment.NewClient(client, []string{"shop"}),
		},
	})
	admin, buyer := actor(7), actor(8)
	policy, err := s.GetShopPolicy(admin, &v1.Empty{})
	require.NoError(t, err)
	require.Equal(t, "0", policy.LockVersion)
	require.NotEmpty(t, policy.EffectiveExchangeNotice)
	createdPolicy, err := s.SaveShopPolicy(admin, &v1.SaveShopPolicyRequest{DefaultExchangeNotice: "租户须知", LockVersion: policy.LockVersion})
	require.NoError(t, err)
	category, err := s.SaveCategory(admin, &v1.SaveCategoryRequest{Name: "商品", Status: 1})
	require.NoError(t, err)
	fund(t, s, 8, "500", "shop_ux_fund_00001")
	checkoutIDs := make([]string, 0, 3)
	for _, kind := range []string{model.DeliveryCard, model.DeliveryFile, model.DeliveryService} {
		t.Run(kind, func(t *testing.T) {
			input := &v1.SaveProductOneStopRequest{CategoryId: category.Id, Name: "Sample Product", DeliveryType: kind, Publish: true,
				CoverAttachId: "1234", PointsPrice: "10", Highlights: []string{" 快速 ", "快速", "正品"}, UsageGuide: "第一步\r\n第二步",
				NoticeMode: "prepend", ExchangeNotice: "单品提示"}
			switch kind {
			case model.DeliveryCard:
				input.InitialCards = []string{"stock-ux-1", "stock-ux-1 ", "", "stock-ux-2"}
			case model.DeliveryFile:
				input.AttachId = "345"
			case model.DeliveryService:
				input.ProviderCode, input.EntitlementVersionId = "membership", "member-v1"
			}
			product, err := s.SaveProductOneStop(admin, input)
			require.NoError(t, err)
			detail, err := s.GetShopProduct(buyer, &v1.IDRequest{Id: product.Id})
			require.NoError(t, err)
			require.EqualValues(t, model.ProductPublished, detail.Product.Status)
			require.Equal(t, []string{"快速", "正品"}, detail.Product.Highlights)
			require.Equal(t, "/blade-commerce/shop/cover?id=1234", detail.Product.CoverUrl)
			require.Equal(t, "单品提示\n\n租户须知", detail.Product.EffectiveExchangeNotice)
			require.Len(t, detail.Skus, 1)
			sku := detail.Skus[0]
			if kind == model.DeliveryCard {
				require.Equal(t, "2", sku.AvailableStock)
				edit := proto.Clone(input).(*v1.SaveProductOneStopRequest)
				edit.Id, edit.LockVersion, edit.PointsPrice = product.Id, product.LockVersion, "99"
				edit.Name, edit.InitialCards = "Rollback", []string{"stock-ux-1", "new-ux-card"}
				_, err = s.SaveProductOneStop(admin, edit)
				wantCode(t, err, xerr.CommerceImportInvalid)
				after, err := s.GetShopProduct(buyer, &v1.IDRequest{Id: product.Id})
				require.NoError(t, err)
				require.Equal(t, input.Name, after.Product.Name)
				require.Equal(t, product.LockVersion, after.Product.LockVersion)
				require.Equal(t, sku.SaleRevision, after.Skus[0].SaleRevision)
				require.Equal(t, "10", after.Skus[0].PointsPrice)
				require.Equal(t, "2", after.Skus[0].AvailableStock)

				invalid := proto.Clone(input).(*v1.SaveProductOneStopRequest)
				invalid.Code, invalid.InitialCards = "bad-stock", []string{strings.Repeat("x", 513)}
				_, err = s.SaveProductOneStop(admin, invalid)
				wantCode(t, err, xerr.CommerceImportInvalid)
				var count int64
				require.NoError(t, base.db.Model(&model.Product{}).Where("tenant_id = ? AND code = ?", "shop", invalid.Code).Count(&count).Error)
				require.Zero(t, count)
			}
			ord, err := s.Redeem(buyer, &v1.RedeemRequest{SkuId: sku.Id, Quantity: 1, SaleRevision: sku.SaleRevision,
				SettlementMethod: "POINTS", RequestId: "shop_ux_order_" + kind})
			require.NoError(t, err)
			require.Equal(t, "第一步\n第二步", ord.Item.UsageGuide)
			require.Equal(t, "单品提示\n\n租户须知", ord.Item.ExchangeNotice)
			checkoutIDs = append(checkoutIDs, ord.Order.Id)

			copyResult, err := s.DuplicateProduct(admin, &v1.DuplicateProductRequest{Id: product.Id, LockVersion: product.LockVersion})
			require.NoError(t, err)
			copyDetail, err := s.GetProduct(admin, &v1.IDRequest{Id: copyResult.Id})
			require.NoError(t, err)
			require.Equal(t, input.Name+"（副本）", copyDetail.Product.Name)
			require.EqualValues(t, model.ProductDraft, copyDetail.Product.Status)
			require.NotEqual(t, detail.Product.Code, copyDetail.Product.Code)
			require.Equal(t, detail.Product.Highlights, copyDetail.Product.Highlights)
			require.Equal(t, detail.Product.CoverUrl, copyDetail.Product.CoverUrl)
			require.Len(t, copyDetail.Skus, 1)
			require.Equal(t, "10", copyDetail.Skus[0].PointsPrice)
			switch kind {
			case model.DeliveryCard:
				require.Equal(t, "0", copyDetail.Skus[0].AvailableStock)
			case model.DeliveryFile:
				require.NotEmpty(t, copyDetail.Skus[0].ProductAssetId)
				require.NotEqual(t, sku.ProductAssetId, copyDetail.Skus[0].ProductAssetId)
			case model.DeliveryService:
				require.Equal(t, "member-v1", copyDetail.Skus[0].GetEntitlementVersion().GetVersionId())
			}

			input.Id, input.LockVersion, input.InitialCards = product.Id, product.LockVersion, nil
			input.PointsPrice, input.UsageGuide, input.NoticeMode, input.ExchangeNotice = "12", "新说明", "override", "单品新须知"
			updated, err := s.SaveProductOneStop(admin, input)
			require.NoError(t, err)
			require.NotEqual(t, product.LockVersion, updated.LockVersion)
			require.NotEqual(t, sku.SaleRevision, updated.SaleRevision)
			_, err = s.SaveProductOneStop(admin, input)
			wantCode(t, err, xerr.CommerceConflict)
			_, err = s.DuplicateProduct(admin, &v1.DuplicateProductRequest{Id: product.Id, LockVersion: product.LockVersion})
			wantCode(t, err, xerr.CommerceConflict)

			if kind == model.DeliveryCard {
				_, err = s.SaveSKU(admin, &v1.SaveSKURequest{ProductId: product.Id, Code: "legacy-sku", Name: "历史规格", PointsPrice: "8", Status: 1})
				require.NoError(t, err)
				input.LockVersion = updated.LockVersion
				_, err = s.SaveProductOneStop(admin, input)
				wantCode(t, err, xerr.CommerceMultipleSKUs)
			}
		})
	}
	second, err := s.SaveShopPolicy(admin, &v1.SaveShopPolicyRequest{DefaultExchangeNotice: "新租户须知", LockVersion: createdPolicy.LockVersion})
	require.NoError(t, err)
	_, err = s.SaveShopPolicy(admin, &v1.SaveShopPolicyRequest{DefaultExchangeNotice: "过期写入", LockVersion: createdPolicy.LockVersion})
	wantCode(t, err, xerr.CommerceConflict)
	require.NotEqual(t, createdPolicy.LockVersion, second.LockVersion)
	for _, id := range checkoutIDs {
		order, err := s.GetMyOrder(buyer, &v1.IDRequest{Id: id})
		require.NoError(t, err)
		require.Equal(t, "单品提示\n\n租户须知", order.Item.ExchangeNotice)
		require.Equal(t, "第一步\n第二步", order.Item.UsageGuide)
	}
}

// TestShopProductCustomFieldValidation 验证卖点上限、格式和须知的合并方式。
func TestShopProductCustomFieldValidation(t *testing.T) {
	s := service(t, sqliteDB(t))
	ctx := actor(7)
	category, err := s.SaveCategory(ctx, &v1.SaveCategoryRequest{Name: "Files", Status: 1})
	require.NoError(t, err)
	for i, labels := range [][]string{
		{"1", "2", "3", "4", "5", "6", "7"}, {strings.Repeat("标", 17)}, {"a\tb"}, {"   "},
	} {
		_, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: category.Id, Code: fmt.Sprint(i), Name: "File", DeliveryType: "FILE", Highlights: labels})
		wantCode(t, err, xerr.RequestParamError)
	}
	_, err = s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: category.Id, Code: "bad-file", Name: "File", DeliveryType: "FILE", RedeemUrl: "https://example.com"})
	wantCode(t, err, xerr.RequestParamError)
	_, err = s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: category.Id, Code: "bad-mode", Name: "File", DeliveryType: "FILE", NoticeMode: "invalid"})
	wantCode(t, err, xerr.RequestParamError)
	p, err := s.SaveProductOneStop(ctx, &v1.SaveProductOneStopRequest{CategoryId: category.Id, Name: "Card", DeliveryType: "CARD",
		NoticeMode: "default", ExchangeNotice: "忽略正文", PointsPrice: "10", Publish: true})
	require.NoError(t, err)
	detail, err := s.GetShopProduct(actor(8), &v1.IDRequest{Id: p.Id})
	require.NoError(t, err)
	require.Empty(t, detail.Product.ExchangeNotice)
	require.NotEmpty(t, detail.Product.EffectiveExchangeNotice)
}

type selectivePolicy struct {
	scope  database.DataScope
	denied map[string]bool
}

func (p selectivePolicy) Authorize(ctx context.Context, action string, _ snowflake.ID) (context.Context, snowflake.ID, error) {
	if !strings.HasPrefix(action, "commerce:") || p.denied[action] {
		return ctx, 0, xerr.NewCodeError(xerr.Forbidden, "无操作权限")
	}
	return database.WithDataScope(ctx, p.scope), 81, nil
}

func shopUXServerWithProviders(t *testing.T) *Server {
	t.Helper()
	base := service(t, sqliteDB(t))
	_, client := membershipRPC(t)
	return NewWithProviders(base.db, "shop", base.inventory.Keys, base.files.Resource, base.policy, servicefulfillment.Providers{
		"membership": {
			Config: config.FulfillmentProvider{Name: "会员", TenantIDs: []string{"shop"}, SalesEnabled: true},
			Client: fulfillment.NewClient(client, []string{"shop"}),
		},
		"paused": {
			Config: config.FulfillmentProvider{Name: "停售", TenantIDs: []string{"shop"}, SalesEnabled: false},
			Client: fulfillment.NewClient(client, []string{"shop"}),
		},
	})
}

// TestOneStopCompatSkuName 验证单规格兼容路径对可选 sku_name 的默认值、更新与合法性校验。
func TestOneStopCompatSkuName(t *testing.T) {
	s := service(t, sqliteDB(t))
	admin := actor(7)
	cat, err := s.SaveCategory(admin, &v1.SaveCategoryRequest{Name: "单规格", Status: 1})
	require.NoError(t, err)

	// 1. 省略 sku_name 时默认使用 "默认规格"。
	p1, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "兼容默认", DeliveryType: model.DeliveryCard, PointsPrice: "10",
	})
	require.NoError(t, err)
	d1, err := s.GetProduct(admin, &v1.IDRequest{Id: p1.Id})
	require.NoError(t, err)
	require.Len(t, d1.Skus, 1)
	require.Equal(t, "默认规格", d1.Skus[0].Name)

	// 2. 传入 sku_name 时裁剪空白并更新；再次编辑不传 sku_name 时保留原规格名。
	p2, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "自定义名称", DeliveryType: model.DeliveryCard, PointsPrice: "20", SkuName: " 标准版 ",
	})
	require.NoError(t, err)
	d2, err := s.GetProduct(admin, &v1.IDRequest{Id: p2.Id})
	require.NoError(t, err)
	require.Equal(t, "标准版", d2.Skus[0].Name)

	p2u, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		Id: p2.Id, LockVersion: p2.LockVersion, CategoryId: cat.Id, Name: "自定义名称", DeliveryType: model.DeliveryCard,
		PointsPrice: "25", SkuName: " 升级版 ",
	})
	require.NoError(t, err)
	d2u, err := s.GetProduct(admin, &v1.IDRequest{Id: p2.Id})
	require.NoError(t, err)
	require.Equal(t, "升级版", d2u.Skus[0].Name)
	require.Equal(t, "25", d2u.Skus[0].PointsPrice)

	_, err = s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		Id: p2.Id, LockVersion: p2u.LockVersion, CategoryId: cat.Id, Name: "自定义名称", DeliveryType: model.DeliveryCard,
		PointsPrice: "30",
	})
	require.NoError(t, err)
	d2k, err := s.GetProduct(admin, &v1.IDRequest{Id: p2.Id})
	require.NoError(t, err)
	require.Equal(t, "升级版", d2k.Skus[0].Name)

	// 3. 空白或超长 sku_name 拒绝。
	for _, bad := range []string{"   ", strings.Repeat("规", 201)} {
		_, err = s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
			CategoryId: cat.Id, Name: "坏规格名", DeliveryType: model.DeliveryCard, PointsPrice: "10", SkuName: bad,
		})
		wantCode(t, err, xerr.RequestParamError)
	}
}

// TestOneStopMultiSKUCreateCard 验证多规格 CARD 草稿与直接上架、停用规格持久化及买家可见性隔离。
func TestOneStopMultiSKUCreateCard(t *testing.T) {
	s := service(t, sqliteDB(t))
	admin, buyer := actor(7), actor(8)
	cat, err := s.SaveCategory(admin, &v1.SaveCategoryRequest{Name: "多规格卡密", Status: 1})
	require.NoError(t, err)
	fund(t, s, 8, "500", "multi_card_fund_01")

	// 1. 新建多规格草稿，包含启用规格与 Status=2 停用规格。
	draftRes, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "月季卡草稿", DeliveryType: model.DeliveryCard, Publish: false,
		Skus: []*v1.OneStopSKUInput{
			{Name: "月卡", PointsPrice: "30", Status: 1, Sort: 1, InitialCards: []string{"d-card-1", " d-card-1 ", "", "d-card-2"}},
			{Code: "custom_dis_sku", Name: "年卡停用", PointsPrice: "200", Status: 2, Sort: 2},
		},
	})
	require.NoError(t, err)
	require.NotEmpty(t, draftRes.SaleRevision)
	draftDetail, err := s.GetProduct(admin, &v1.IDRequest{Id: draftRes.Id})
	require.NoError(t, err)
	require.EqualValues(t, model.ProductDraft, draftDetail.Product.Status)
	require.Len(t, draftDetail.Skus, 2)
	require.EqualValues(t, model.SKUEnabled, draftDetail.Skus[0].Status)
	require.Equal(t, "2", draftDetail.Skus[0].AvailableStock)
	require.EqualValues(t, model.SKUDisabled, draftDetail.Skus[1].Status)
	require.Equal(t, "custom_dis_sku", draftDetail.Skus[1].Code)

	// 2. 新建并直接上架多规格 CARD 商品：sort=20 的启用规格排后，sort=10 的停用规格对买家不可见。
	pubRes, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "多规格上架卡密", DeliveryType: model.DeliveryCard, Publish: true,
		Skus: []*v1.OneStopSKUInput{
			{Name: "标准月卡", PointsPrice: "50", Status: 1, Sort: 20, InitialCards: []string{"pub-1", "pub-2"}},
			{Name: "停用季卡", PointsPrice: "120", Status: 2, Sort: 10, InitialCards: []string{"pub-off-1"}},
		},
	})
	require.NoError(t, err)
	adminView, err := s.GetProduct(admin, &v1.IDRequest{Id: pubRes.Id})
	require.NoError(t, err)
	require.EqualValues(t, model.ProductPublished, adminView.Product.Status)
	require.Len(t, adminView.Skus, 2)
	require.Equal(t, "停用季卡", adminView.Skus[0].Name)
	require.EqualValues(t, model.SKUDisabled, adminView.Skus[0].Status)
	require.Equal(t, "标准月卡", adminView.Skus[1].Name)
	require.EqualValues(t, model.SKUEnabled, adminView.Skus[1].Status)

	shopView, err := s.GetShopProduct(buyer, &v1.IDRequest{Id: pubRes.Id})
	require.NoError(t, err)
	require.Len(t, shopView.Skus, 1)
	require.Equal(t, "标准月卡", shopView.Skus[0].Name)
	require.Equal(t, "2", shopView.Skus[0].AvailableStock)

	// 启用规格可兑换，停用规格拒绝兑换。
	ord, err := s.Redeem(buyer, &v1.RedeemRequest{
		SkuId: shopView.Skus[0].Id, Quantity: 1, SaleRevision: shopView.Skus[0].SaleRevision,
		SettlementMethod: "POINTS", RequestId: "multi_card_redeem_01",
	})
	require.NoError(t, err)
	require.Equal(t, "标准月卡", ord.Item.SkuName)

	_, err = s.Redeem(buyer, &v1.RedeemRequest{
		SkuId: adminView.Skus[0].Id, Quantity: 1, SaleRevision: adminView.Skus[0].SaleRevision,
		SettlementMethod: "POINTS", RequestId: "multi_card_redeem_dis",
	})
	wantCode(t, err, xerr.CommerceNotSaleable)
}

// TestOneStopMultiSKUCreateFileAndService 验证 FILE 与 SERVICE 多规格草稿放宽与上架严格绑定校验。
func TestOneStopMultiSKUCreateFileAndService(t *testing.T) {
	s := shopUXServerWithProviders(t)
	admin, buyer := actor(7), actor(8)
	cat, err := s.SaveCategory(admin, &v1.SaveCategoryRequest{Name: "多规格数字", Status: 1})
	require.NoError(t, err)

	// FILE：草稿允许未绑定规格，直接上架时启用规格必须已绑定，停用规格可未绑定。
	fileDraft, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "多文件草稿", DeliveryType: model.DeliveryFile, Publish: false,
		Skus: []*v1.OneStopSKUInput{
			{Name: "基础包", PointsPrice: "20", Status: 1, Sort: 1},
			{Name: "扩展包", PointsPrice: "40", Status: 2, Sort: 2, AttachId: "201"},
		},
	})
	require.NoError(t, err)
	fileDraftDetail, err := s.GetProduct(admin, &v1.IDRequest{Id: fileDraft.Id})
	require.NoError(t, err)
	require.Empty(t, fileDraftDetail.Skus[0].ProductAssetId)
	require.NotEmpty(t, fileDraftDetail.Skus[1].ProductAssetId)

	_, err = s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "未绑文件上架", DeliveryType: model.DeliveryFile, Publish: true,
		Skus: []*v1.OneStopSKUInput{
			{Name: "缺文件启用", PointsPrice: "20", Status: 1, Sort: 1},
		},
	})
	wantCode(t, err, xerr.CommerceFileUnavailable)

	filePub, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "多文件上架", DeliveryType: model.DeliveryFile, Publish: true,
		Skus: []*v1.OneStopSKUInput{
			{Name: "标准包", PointsPrice: "30", Status: 1, Sort: 1, AttachId: "301"},
			{Name: "豪华包", PointsPrice: "60", Status: 1, Sort: 2, AttachId: "302"},
			{Name: "停用未绑包", PointsPrice: "90", Status: 2, Sort: 3},
		},
	})
	require.NoError(t, err)
	fileShop, err := s.GetShopProduct(buyer, &v1.IDRequest{Id: filePub.Id})
	require.NoError(t, err)
	require.Len(t, fileShop.Skus, 2)

	// SERVICE：草稿允许未绑定或绑定 paused 服务商；上架要求启用规格绑定 SalesEnabled 服务商。
	svcDraft, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "服务草稿", DeliveryType: model.DeliveryService, Publish: false,
		Skus: []*v1.OneStopSKUInput{
			{Name: "待配置档", PointsPrice: "50", Status: 1, Sort: 1},
			{Name: "停售商档", PointsPrice: "80", Status: 2, Sort: 2, ProviderCode: "paused", EntitlementVersionId: "member-v1"},
		},
	})
	require.NoError(t, err)
	svcDraftDetail, err := s.GetProduct(admin, &v1.IDRequest{Id: svcDraft.Id})
	require.NoError(t, err)
	require.Equal(t, "paused", svcDraftDetail.Skus[1].ProviderCode)

	_, err = s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "停售服务上架", DeliveryType: model.DeliveryService, Publish: true,
		Skus: []*v1.OneStopSKUInput{
			{Name: "停售商启用", PointsPrice: "50", Status: 1, Sort: 1, ProviderCode: "paused", EntitlementVersionId: "member-v1"},
		},
	})
	wantCode(t, err, xerr.CommerceNotSaleable)

	svcPub, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "会员多档上架", DeliveryType: model.DeliveryService, Publish: true,
		Skus: []*v1.OneStopSKUInput{
			{Name: "普通版", PointsPrice: "40", Status: 1, Sort: 1, ProviderCode: "membership", EntitlementVersionId: "member-v1"},
			{Name: "尊享版", PointsPrice: "80", Status: 1, Sort: 2, ProviderCode: "membership", EntitlementVersionId: "member-v2"},
			{Name: "停用未绑", PointsPrice: "120", Status: 2, Sort: 3},
		},
	})
	require.NoError(t, err)
	svcShop, err := s.GetShopProduct(buyer, &v1.IDRequest{Id: svcPub.Id})
	require.NoError(t, err)
	require.Len(t, svcShop.Skus, 2)
	require.Equal(t, "member-v1", svcShop.Skus[0].GetEntitlementVersion().GetVersionId())
	require.Equal(t, "member-v2", svcShop.Skus[1].GetEntitlementVersion().GetVersionId())
}

// TestOneStopUpgradeSingleToMultiSKU 验证单规格商品通过工作台一次升级为多规格并直接上架。
func TestOneStopUpgradeSingleToMultiSKU(t *testing.T) {
	s := service(t, sqliteDB(t))
	admin, buyer := actor(7), actor(8)
	cat, err := s.SaveCategory(admin, &v1.SaveCategoryRequest{Name: "升级", Status: 1})
	require.NoError(t, err)

	created, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "会员卡", DeliveryType: model.DeliveryCard, PointsPrice: "15", Publish: false,
	})
	require.NoError(t, err)
	before, err := s.GetProduct(admin, &v1.IDRequest{Id: created.Id})
	require.NoError(t, err)
	require.Len(t, before.Skus, 1)
	origSKU := before.Skus[0]

	upgraded, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		Id: created.Id, LockVersion: created.LockVersion, CategoryId: cat.Id,
		Name: "会员卡多规格", DeliveryType: model.DeliveryCard, Publish: true,
		Skus: []*v1.OneStopSKUInput{
			{Id: origSKU.Id, LockVersion: origSKU.LockVersion, Name: "月卡", PointsPrice: "20", Status: 1, Sort: 1},
			{Name: "季卡", PointsPrice: "55", Status: 1, Sort: 2, InitialCards: []string{"up-q-1"}},
			{Name: "年卡", PointsPrice: "180", Status: 1, Sort: 3, InitialCards: []string{"up-y-1", "up-y-2"}},
		},
	})
	require.NoError(t, err)
	require.NotEqual(t, created.LockVersion, upgraded.LockVersion)

	after, err := s.GetProduct(admin, &v1.IDRequest{Id: created.Id})
	require.NoError(t, err)
	require.EqualValues(t, model.ProductPublished, after.Product.Status)
	require.Len(t, after.Skus, 3)
	require.Equal(t, origSKU.Id, after.Skus[0].Id)
	require.Equal(t, "月卡", after.Skus[0].Name)
	require.Equal(t, "20", after.Skus[0].PointsPrice)
	require.NotEqual(t, origSKU.LockVersion, after.Skus[0].LockVersion)
	require.NotEqual(t, origSKU.SaleRevision, after.Skus[0].SaleRevision)

	shop, err := s.GetShopProduct(buyer, &v1.IDRequest{Id: created.Id})
	require.NoError(t, err)
	require.Len(t, shop.Skus, 3)
}

// TestOneStopMultiSKUEditRetainAndDeleteUnreferenced 验证多规格编辑、保留既有绑定（含未入参保留SKU）与删除无引用规格。
func TestOneStopMultiSKUEditRetainAndDeleteUnreferenced(t *testing.T) {
	s := shopUXServerWithProviders(t)
	admin := actor(7)
	cat, err := s.SaveCategory(admin, &v1.SaveCategoryRequest{Name: "保留与删减", Status: 1})
	require.NoError(t, err)

	// 1. SERVICE 多规格：保留编辑项隐式绑定 + 保留未列出的既有 SKU + 新增 + 删除无引用 SKU。
	svcInit, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "服务多档", DeliveryType: model.DeliveryService, Publish: true,
		Skus: []*v1.OneStopSKUInput{
			{Name: "档1", PointsPrice: "10", Status: 1, Sort: 1, ProviderCode: "membership", EntitlementVersionId: "member-v1"},
			{Name: "档2未动", PointsPrice: "20", Status: 1, Sort: 2, ProviderCode: "membership", EntitlementVersionId: "member-v2"},
			{Name: "档3待删", PointsPrice: "30", Status: 1, Sort: 3, ProviderCode: "membership", EntitlementVersionId: "member-v1"},
		},
	})
	require.NoError(t, err)
	svcDetail, err := s.GetProduct(admin, &v1.IDRequest{Id: svcInit.Id})
	require.NoError(t, err)
	require.Len(t, svcDetail.Skus, 3)

	_, err = s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		Id: svcInit.Id, LockVersion: svcInit.LockVersion, CategoryId: cat.Id,
		Name: "服务多档v2", DeliveryType: model.DeliveryService, Publish: true,
		Skus: []*v1.OneStopSKUInput{
			// 省略 ProviderCode/EntitlementVersionId，验证保留既有绑定。
			{Id: svcDetail.Skus[0].Id, LockVersion: svcDetail.Skus[0].LockVersion, Name: "档1改价", PointsPrice: "15", Status: 1, Sort: 1},
			{Name: "档4新增", PointsPrice: "40", Status: 1, Sort: 4, ProviderCode: "membership", EntitlementVersionId: "member-v2"},
		},
		RemovedSkus: []*v1.DeleteRequest{
			{Id: svcDetail.Skus[2].Id, LockVersion: svcDetail.Skus[2].LockVersion},
		},
	})
	require.NoError(t, err)

	svcAfter, err := s.GetProduct(admin, &v1.IDRequest{Id: svcInit.Id})
	require.NoError(t, err)
	require.Len(t, svcAfter.Skus, 3)
	require.Equal(t, "档1改价", svcAfter.Skus[0].Name)
	require.Equal(t, "member-v1", svcAfter.Skus[0].GetEntitlementVersion().GetVersionId())
	require.Equal(t, "档2未动", svcAfter.Skus[1].Name)
	require.NotEqual(t, svcDetail.Skus[1].SaleRevision, svcAfter.Skus[1].SaleRevision)
	require.Equal(t, "档4新增", svcAfter.Skus[2].Name)

	// 2. FILE 多规格：省略 AttachId 保留既有绑定，且可删除尚未绑定资产的 SKU。
	fileInit, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "文件多档", DeliveryType: model.DeliveryFile, Publish: false,
		Skus: []*v1.OneStopSKUInput{
			{Name: "文件1", PointsPrice: "50", Status: 1, Sort: 1, AttachId: "401"},
			{Name: "文件2未动", PointsPrice: "60", Status: 1, Sort: 2, AttachId: "402"},
			{Name: "文件3未绑待删", PointsPrice: "70", Status: 2, Sort: 3},
		},
	})
	require.NoError(t, err)
	fileDetail, err := s.GetProduct(admin, &v1.IDRequest{Id: fileInit.Id})
	require.NoError(t, err)

	_, err = s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		Id: fileInit.Id, LockVersion: fileInit.LockVersion, CategoryId: cat.Id,
		Name: "文件多档上架", DeliveryType: model.DeliveryFile, Publish: true,
		Skus: []*v1.OneStopSKUInput{
			{Id: fileDetail.Skus[0].Id, LockVersion: fileDetail.Skus[0].LockVersion, Name: "文件1改价", PointsPrice: "55", Status: 1, Sort: 1},
		},
		RemovedSkus: []*v1.DeleteRequest{
			{Id: fileDetail.Skus[2].Id, LockVersion: fileDetail.Skus[2].LockVersion},
		},
	})
	require.NoError(t, err)
	fileAfter, err := s.GetProduct(admin, &v1.IDRequest{Id: fileInit.Id})
	require.NoError(t, err)
	require.Len(t, fileAfter.Skus, 2)
	require.Equal(t, fileDetail.Skus[0].ProductAssetId, fileAfter.Skus[0].ProductAssetId)
	require.Equal(t, fileDetail.Skus[1].ProductAssetId, fileAfter.Skus[1].ProductAssetId)

	// 3. CARD 无库存 SKU 删除成功。
	cardInit, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "卡密删无引用", DeliveryType: model.DeliveryCard, Publish: true,
		Skus: []*v1.OneStopSKUInput{
			{Name: "保留卡", PointsPrice: "10", Status: 1, Sort: 1},
			{Name: "无引用卡", PointsPrice: "20", Status: 1, Sort: 2},
		},
	})
	require.NoError(t, err)
	cardDetail, err := s.GetProduct(admin, &v1.IDRequest{Id: cardInit.Id})
	require.NoError(t, err)
	_, err = s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		Id: cardInit.Id, LockVersion: cardInit.LockVersion, CategoryId: cat.Id,
		Name: "卡密删无引用", DeliveryType: model.DeliveryCard, Publish: true,
		Skus: []*v1.OneStopSKUInput{
			{Id: cardDetail.Skus[0].Id, LockVersion: cardDetail.Skus[0].LockVersion, Name: "保留卡", PointsPrice: "12", Status: 1, Sort: 1},
		},
		RemovedSkus: []*v1.DeleteRequest{
			{Id: cardDetail.Skus[1].Id, LockVersion: cardDetail.Skus[1].LockVersion},
		},
	})
	require.NoError(t, err)
	cardAfter, err := s.GetProduct(admin, &v1.IDRequest{Id: cardInit.Id})
	require.NoError(t, err)
	require.Len(t, cardAfter.Skus, 1)
}

// TestOneStopMultiSKUDeleteReferencedRollback 验证删除已被卡密/订单/资料引用的 SKU 返回 CommerceDeleteForbidden 并整事务回滚。
func TestOneStopMultiSKUDeleteReferencedRollback(t *testing.T) {
	s := service(t, sqliteDB(t))
	admin, buyer := actor(7), actor(8)
	cat, err := s.SaveCategory(admin, &v1.SaveCategoryRequest{Name: "引用回滚", Status: 1})
	require.NoError(t, err)
	fund(t, s, 8, "500", "ref_rollback_fund_01")

	// 1. CARD：SKU1 有卡密库存（被 card 引用），SKU2 无卡密；尝试同批改名+改价+新增+删 SKU1 须整体回滚。
	cardProd, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "卡密回滚原名", DeliveryType: model.DeliveryCard, Publish: true,
		Skus: []*v1.OneStopSKUInput{
			{Name: "有卡规格", PointsPrice: "10", Status: 1, Sort: 1, InitialCards: []string{"ref-card-1"}},
			{Name: "空卡规格", PointsPrice: "20", Status: 1, Sort: 2},
		},
	})
	require.NoError(t, err)
	cardDetail, err := s.GetProduct(admin, &v1.IDRequest{Id: cardProd.Id})
	require.NoError(t, err)
	_, err = s.Redeem(buyer, &v1.RedeemRequest{
		SkuId: cardDetail.Skus[0].Id, Quantity: 1, SaleRevision: cardDetail.Skus[0].SaleRevision,
		SettlementMethod: "POINTS", RequestId: "ref_rollback_order_01",
	})
	require.NoError(t, err)

	cardBeforeSnap := snapshot(t, s.db)
	_, err = s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		Id: cardProd.Id, LockVersion: cardProd.LockVersion, CategoryId: cat.Id,
		Name: "不应落盘的名称", DeliveryType: model.DeliveryCard, Publish: true,
		Skus: []*v1.OneStopSKUInput{
			{Id: cardDetail.Skus[1].Id, LockVersion: cardDetail.Skus[1].LockVersion, Name: "改价也不落盘", PointsPrice: "99", Status: 1, Sort: 2},
			{Name: "新增也不落盘", PointsPrice: "50", Status: 1, Sort: 3},
		},
		RemovedSkus: []*v1.DeleteRequest{
			{Id: cardDetail.Skus[0].Id, LockVersion: cardDetail.Skus[0].LockVersion},
		},
	})
	wantCode(t, err, xerr.CommerceDeleteForbidden)
	require.Equal(t, cardBeforeSnap, snapshot(t, s.db))

	// 2. FILE：SKU1 已绑定 product_asset；删除触发 CommerceDeleteForbidden 并整事务回滚。
	fileProd, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "文件回滚原名", DeliveryType: model.DeliveryFile, Publish: false,
		Skus: []*v1.OneStopSKUInput{
			{Name: "已绑规格", PointsPrice: "30", Status: 1, Sort: 1, AttachId: "501"},
			{Name: "未绑规格", PointsPrice: "40", Status: 1, Sort: 2},
		},
	})
	require.NoError(t, err)
	fileDetail, err := s.GetProduct(admin, &v1.IDRequest{Id: fileProd.Id})
	require.NoError(t, err)

	fileBeforeSnap := snapshot(t, s.db)
	_, err = s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		Id: fileProd.Id, LockVersion: fileProd.LockVersion, CategoryId: cat.Id,
		Name: "文件不应改名", DeliveryType: model.DeliveryFile, Publish: false,
		Skus: []*v1.OneStopSKUInput{
			{Id: fileDetail.Skus[1].Id, LockVersion: fileDetail.Skus[1].LockVersion, Name: "未绑改名", PointsPrice: "88", Status: 1, Sort: 2},
		},
		RemovedSkus: []*v1.DeleteRequest{
			{Id: fileDetail.Skus[0].Id, LockVersion: fileDetail.Skus[0].LockVersion},
		},
	})
	wantCode(t, err, xerr.CommerceDeleteForbidden)
	require.Equal(t, fileBeforeSnap, snapshot(t, s.db))
}

// TestOneStopMultiSKUValidationAndConflicts 验证多规格入参校验、编码查重、卡密重复回滚与乐观锁冲突。
func TestOneStopMultiSKUValidationAndConflicts(t *testing.T) {
	s := service(t, sqliteDB(t))
	admin := actor(7)
	cat, err := s.SaveCategory(admin, &v1.SaveCategoryRequest{Name: "校验冲突", Status: 1})
	require.NoError(t, err)

	// 准备两个已存在商品以验证 CAS 与跨商品 SKU ID 越权/冲突。
	p1, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Code: "valid_prod_1", Name: "商品1", DeliveryType: model.DeliveryCard, Publish: true,
		Skus: []*v1.OneStopSKUInput{
			{Code: "valid_sku_1", Name: "规格1", PointsPrice: "10", Status: 1, Sort: 1, InitialCards: []string{"exist-card-1"}},
			{Code: "valid_sku_2", Name: "规格2", PointsPrice: "20", Status: 1, Sort: 2},
		},
	})
	require.NoError(t, err)
	d1, err := s.GetProduct(admin, &v1.IDRequest{Id: p1.Id})
	require.NoError(t, err)

	p2, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Code: "valid_prod_2", Name: "商品2", DeliveryType: model.DeliveryCard, Publish: false,
		Skus: []*v1.OneStopSKUInput{
			{Code: "other_prod_sku", Name: "他品规格", PointsPrice: "15", Status: 1, Sort: 1},
		},
	})
	require.NoError(t, err)
	d2, err := s.GetProduct(admin, &v1.IDRequest{Id: p2.Id})
	require.NoError(t, err)

	baseValid := func() *v1.SaveProductOneStopRequest {
		return &v1.SaveProductOneStopRequest{
			CategoryId: cat.Id, Name: "合法多规格", DeliveryType: model.DeliveryCard,
			Skus: []*v1.OneStopSKUInput{{Name: "A", PointsPrice: "10", Status: 1}},
		}
	}

	// 1. 混传顶层遗留字段。
	for _, mutate := range []func(*v1.SaveProductOneStopRequest){
		func(r *v1.SaveProductOneStopRequest) { r.PointsPrice = "10" },
		func(r *v1.SaveProductOneStopRequest) { r.ProviderCode = "membership" },
		func(r *v1.SaveProductOneStopRequest) { r.EntitlementVersionId = "member-v1" },
		func(r *v1.SaveProductOneStopRequest) { r.AttachId = "123" },
		func(r *v1.SaveProductOneStopRequest) { r.InitialCards = []string{"c1"} },
		func(r *v1.SaveProductOneStopRequest) { r.SkuName = "单规格名" },
	} {
		req := baseValid()
		mutate(req)
		_, err := s.SaveProductOneStop(admin, req)
		wantCode(t, err, xerr.RequestParamError)
	}

	// 2. removed_skus 仅删除无 skus 或新建传 removed_skus、超 100 规格。
	_, err = s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		Id: p1.Id, LockVersion: p1.LockVersion, CategoryId: cat.Id, Name: "仅删", DeliveryType: model.DeliveryCard,
		RemovedSkus: []*v1.DeleteRequest{{Id: d1.Skus[1].Id, LockVersion: d1.Skus[1].LockVersion}},
	})
	wantCode(t, err, xerr.RequestParamError)

	_, err = s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "新建传删除", DeliveryType: model.DeliveryCard,
		Skus:        []*v1.OneStopSKUInput{{Name: "A", PointsPrice: "10", Status: 1}},
		RemovedSkus: []*v1.DeleteRequest{{Id: d1.Skus[1].Id, LockVersion: "1"}},
	})
	wantCode(t, err, xerr.RequestParamError)

	tooMany := make([]*v1.OneStopSKUInput, 101)
	for i := range tooMany {
		tooMany[i] = &v1.OneStopSKUInput{Name: fmt.Sprintf("S%d", i), PointsPrice: "10", Status: 1}
	}
	_, err = s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "超上限", DeliveryType: model.DeliveryCard, Skus: tooMany,
	})
	wantCode(t, err, xerr.RequestParamError)

	// 3. SKU 字段边界、交集与重复。
	for _, mutate := range []func(*v1.SaveProductOneStopRequest){
		func(r *v1.SaveProductOneStopRequest) { r.Skus[0].Name = "   " },
		func(r *v1.SaveProductOneStopRequest) { r.Skus[0].Sort = -1 },
		func(r *v1.SaveProductOneStopRequest) { r.Skus[0].Status = 3 },
		func(r *v1.SaveProductOneStopRequest) { r.Skus[0].AttachId = "99" },
		func(r *v1.SaveProductOneStopRequest) { r.Skus[0].ProviderCode = "membership" },
		func(r *v1.SaveProductOneStopRequest) {
			r.DeliveryType = model.DeliveryFile
			r.Skus[0].InitialCards = []string{"c1"}
		},
		func(r *v1.SaveProductOneStopRequest) {
			r.DeliveryType = model.DeliveryService
			r.Skus[0].ProviderCode = "membership"
		},
		func(r *v1.SaveProductOneStopRequest) {
			r.Skus = append(r.Skus, &v1.OneStopSKUInput{Code: "dup_c", Name: "B", PointsPrice: "10", Status: 1})
			r.Skus[0].Code = "dup_c"
		},
		func(r *v1.SaveProductOneStopRequest) {
			r.Id, r.LockVersion = p1.Id, p1.LockVersion
			r.Skus = []*v1.OneStopSKUInput{
				{Id: d1.Skus[0].Id, LockVersion: d1.Skus[0].LockVersion, Name: "A", PointsPrice: "10", Status: 1},
				{Id: d1.Skus[0].Id, LockVersion: d1.Skus[0].LockVersion, Name: "B", PointsPrice: "10", Status: 1},
			}
		},
		func(r *v1.SaveProductOneStopRequest) {
			r.Id, r.LockVersion = p1.Id, p1.LockVersion
			r.Skus = []*v1.OneStopSKUInput{
				{Id: d1.Skus[0].Id, LockVersion: d1.Skus[0].LockVersion, Name: "A", PointsPrice: "10", Status: 1},
			}
			r.RemovedSkus = []*v1.DeleteRequest{{Id: d1.Skus[0].Id, LockVersion: d1.Skus[0].LockVersion}}
		},
		func(r *v1.SaveProductOneStopRequest) { r.Publish = true; r.Skus[0].Status = 2 },
	} {
		req := baseValid()
		mutate(req)
		_, err := s.SaveProductOneStop(admin, req)
		if req.Publish && req.Skus[0].Status == 2 {
			wantCode(t, err, xerr.CommerceNotSaleable)
		} else {
			wantCode(t, err, xerr.RequestParamError)
		}
	}

	_, err = s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "无效价格", DeliveryType: model.DeliveryCard,
		Skus: []*v1.OneStopSKUInput{{Name: "A", PointsPrice: "0", Status: 1}},
	})
	wantCode(t, err, xerr.CommerceArithmeticInvalid)

	// 4. 显式重复 SKU 编码与商品编码。
	_, err = s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Code: "valid_prod_1", Name: "重复商品码", DeliveryType: model.DeliveryCard,
		Skus: []*v1.OneStopSKUInput{{Name: "A", PointsPrice: "10", Status: 1}},
	})
	wantCode(t, err, xerr.CommerceCodeDuplicate)

	_, err = s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "重复SKU码", DeliveryType: model.DeliveryCard,
		Skus: []*v1.OneStopSKUInput{{Code: "valid_sku_1", Name: "A", PointsPrice: "10", Status: 1}},
	})
	wantCode(t, err, xerr.CommerceCodeDuplicate)

	// 5. 重复卡密导致整批多规格回滚。
	snapBeforeDupCard := snapshot(t, s.db)
	_, err = s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		Id: p1.Id, LockVersion: p1.LockVersion, CategoryId: cat.Id, Name: "卡密重复回滚", DeliveryType: model.DeliveryCard, Publish: true,
		Skus: []*v1.OneStopSKUInput{
			{Id: d1.Skus[0].Id, LockVersion: d1.Skus[0].LockVersion, Name: "规格1改名", PointsPrice: "10", Status: 1, InitialCards: []string{"exist-card-1"}},
			{Name: "新规格不落盘", PointsPrice: "30", Status: 1, InitialCards: []string{"brand-new-card"}},
		},
	})
	wantCode(t, err, xerr.CommerceImportInvalid)
	require.Equal(t, snapBeforeDupCard, snapshot(t, s.db))

	// 6. CAS 乐观锁冲突与跨商品 SKU ID。
	_, err = s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		Id: p1.Id, LockVersion: "99", CategoryId: cat.Id, Name: "旧商品版本", DeliveryType: model.DeliveryCard,
		Skus: []*v1.OneStopSKUInput{{Id: d1.Skus[0].Id, LockVersion: d1.Skus[0].LockVersion, Name: "规格1", PointsPrice: "10", Status: 1}},
	})
	wantCode(t, err, xerr.CommerceConflict)

	_, err = s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		Id: p1.Id, LockVersion: p1.LockVersion, CategoryId: cat.Id, Name: "旧SKU版本", DeliveryType: model.DeliveryCard,
		Skus: []*v1.OneStopSKUInput{{Id: d1.Skus[0].Id, LockVersion: "99", Name: "规格1", PointsPrice: "10", Status: 1}},
	})
	wantCode(t, err, xerr.CommerceConflict)

	_, err = s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		Id: p1.Id, LockVersion: p1.LockVersion, CategoryId: cat.Id, Name: "旧删除SKU版本", DeliveryType: model.DeliveryCard,
		Skus:        []*v1.OneStopSKUInput{{Id: d1.Skus[0].Id, LockVersion: d1.Skus[0].LockVersion, Name: "规格1", PointsPrice: "10", Status: 1}},
		RemovedSkus: []*v1.DeleteRequest{{Id: d1.Skus[1].Id, LockVersion: "99"}},
	})
	wantCode(t, err, xerr.CommerceConflict)

	_, err = s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		Id: p1.Id, LockVersion: p1.LockVersion, CategoryId: cat.Id, Name: "他品SKU", DeliveryType: model.DeliveryCard,
		Skus: []*v1.OneStopSKUInput{{Id: d2.Skus[0].Id, LockVersion: d2.Skus[0].LockVersion, Name: "他品", PointsPrice: "10", Status: 1}},
	})
	wantCode(t, err, xerr.CommerceConflict)
	require.Equal(t, snapBeforeDupCard, snapshot(t, s.db))
}

// TestOneStopOverlayAuthorization 验证多规格保存中的细粒度叠加权限校验。
func TestOneStopOverlayAuthorization(t *testing.T) {
	s := service(t, sqliteDB(t))
	admin := actor(7)
	cat, err := s.SaveCategory(admin, &v1.SaveCategoryRequest{Name: "权限", Status: 1})
	require.NoError(t, err)

	// 先创建待测试的已上架多规格商品（后续测试编辑非草稿需要 publish 权限、删除需要 delete 权限）。
	pub, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "权限基线商品", DeliveryType: model.DeliveryCard, Publish: true,
		Skus: []*v1.OneStopSKUInput{
			{Name: "S1", PointsPrice: "10", Status: 1, Sort: 1},
			{Name: "S2", PointsPrice: "20", Status: 1, Sort: 2},
		},
	})
	require.NoError(t, err)
	pubDetail, err := s.GetProduct(admin, &v1.IDRequest{Id: pub.Id})
	require.NoError(t, err)

	// 1. 缺少 catalog:edit。
	s.policy = selectivePolicy{scope: database.DataScope{Type: database.DataScopeAll}, denied: map[string]bool{v1.PermissionCatalogEdit: true}}
	_, err = s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "无编辑权", DeliveryType: model.DeliveryCard,
		Skus: []*v1.OneStopSKUInput{{Name: "A", PointsPrice: "10", Status: 1}},
	})
	wantCode(t, err, xerr.Forbidden)

	// 2. 任一 SKU 含 initial_cards 时缺少 inventory:import。
	s.policy = selectivePolicy{scope: database.DataScope{Type: database.DataScopeAll}, denied: map[string]bool{v1.PermissionInventoryImport: true}}
	_, err = s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "缺卡密权", DeliveryType: model.DeliveryCard,
		Skus: []*v1.OneStopSKUInput{
			{Name: "A", PointsPrice: "10", Status: 1},
			{Name: "B", PointsPrice: "20", Status: 1, InitialCards: []string{"perm-card-1"}},
		},
	})
	wantCode(t, err, xerr.Forbidden)

	// 3. 任一 SKU 含 attach_id 时缺少 catalog:file。
	s.policy = selectivePolicy{scope: database.DataScope{Type: database.DataScopeAll}, denied: map[string]bool{v1.PermissionCatalogFile: true}}
	_, err = s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "缺文件权", DeliveryType: model.DeliveryFile,
		Skus: []*v1.OneStopSKUInput{
			{Name: "A", PointsPrice: "10", Status: 1},
			{Name: "B", PointsPrice: "20", Status: 1, AttachId: "888"},
		},
	})
	wantCode(t, err, xerr.Forbidden)

	// 4. 含 removed_skus 时缺少 catalog:delete。
	s.policy = selectivePolicy{scope: database.DataScope{Type: database.DataScopeAll}, denied: map[string]bool{v1.PermissionCatalogDelete: true}}
	_, err = s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		Id: pub.Id, LockVersion: pub.LockVersion, CategoryId: cat.Id, Name: "缺删权", DeliveryType: model.DeliveryCard,
		Skus:        []*v1.OneStopSKUInput{{Id: pubDetail.Skus[0].Id, LockVersion: pubDetail.Skus[0].LockVersion, Name: "S1", PointsPrice: "10", Status: 1}},
		RemovedSkus: []*v1.DeleteRequest{{Id: pubDetail.Skus[1].Id, LockVersion: pubDetail.Skus[1].LockVersion}},
	})
	wantCode(t, err, xerr.Forbidden)

	// 5. publish=true 时缺少 catalog:publish。
	s.policy = selectivePolicy{scope: database.DataScope{Type: database.DataScopeAll}, denied: map[string]bool{v1.PermissionCatalogPublish: true}}
	_, err = s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "缺发布权", DeliveryType: model.DeliveryCard, Publish: true,
		Skus: []*v1.OneStopSKUInput{{Name: "A", PointsPrice: "10", Status: 1}},
	})
	wantCode(t, err, xerr.Forbidden)

	// 6. 编辑已上架商品（即便 publish=false 退回草稿）也要求 catalog:publish。
	_, err = s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		Id: pub.Id, LockVersion: pub.LockVersion, CategoryId: cat.Id, Name: "改已上架无发布权", DeliveryType: model.DeliveryCard, Publish: false,
		Skus: []*v1.OneStopSKUInput{{Id: pubDetail.Skus[0].Id, LockVersion: pubDetail.Skus[0].LockVersion, Name: "S1", PointsPrice: "10", Status: 1}},
	})
	wantCode(t, err, xerr.Forbidden)

	// 7. 仅保存不含卡密/文件/删除的新建草稿时，不需要这四项叠加权限。
	s.policy = selectivePolicy{
		scope: database.DataScope{Type: database.DataScopeAll},
		denied: map[string]bool{
			v1.PermissionInventoryImport: true,
			v1.PermissionCatalogFile:     true,
			v1.PermissionCatalogDelete:   true,
			v1.PermissionCatalogPublish:  true,
		},
	}
	draftOnly, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "纯草稿允许", DeliveryType: model.DeliveryCard, Publish: false,
		Skus: []*v1.OneStopSKUInput{{Name: "A", PointsPrice: "10", Status: 1}},
	})
	require.NoError(t, err)
	require.NotEmpty(t, draftOnly.Id)
}

// TestDuplicateProductMultiSKU 验证多规格 CARD/FILE/SERVICE 与零规格商品复制、排序/状态保留与零卡密复制。
func TestDuplicateProductMultiSKU(t *testing.T) {
	s := shopUXServerWithProviders(t)
	admin := actor(7)
	cat, err := s.SaveCategory(admin, &v1.SaveCategoryRequest{Name: "多规格复制", Status: 1})
	require.NoError(t, err)

	// 1. CARD：包含 sort=20 启用（带卡密）、sort=10 停用（带卡密）、以及已删 SKU（应跳过）。
	cardRes, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "卡密母商品", DeliveryType: model.DeliveryCard, Publish: true,
		Skus: []*v1.OneStopSKUInput{
			{Name: "高价启用", PointsPrice: "100", Status: 1, Sort: 20, InitialCards: []string{"dup-c-1", "dup-c-2"}},
			{Name: "低价停用", PointsPrice: "50", Status: 2, Sort: 10, InitialCards: []string{"dup-c-3"}},
			{Name: "待删规格", PointsPrice: "30", Status: 1, Sort: 30},
		},
	})
	require.NoError(t, err)
	cardOrig, err := s.GetProduct(admin, &v1.IDRequest{Id: cardRes.Id})
	require.NoError(t, err)
	_, err = s.DeleteSKU(admin, &v1.DeleteRequest{Id: cardOrig.Skus[2].Id, LockVersion: cardOrig.Skus[2].LockVersion})
	require.NoError(t, err)
	cardOrig, err = s.GetProduct(admin, &v1.IDRequest{Id: cardRes.Id})
	require.NoError(t, err)
	require.Len(t, cardOrig.Skus, 2)

	// 校验 stale lock_version 冲突。
	_, err = s.DuplicateProduct(admin, &v1.DuplicateProductRequest{Id: cardRes.Id, LockVersion: "99"})
	wantCode(t, err, xerr.CommerceConflict)

	copy1, err := s.DuplicateProduct(admin, &v1.DuplicateProductRequest{Id: cardRes.Id, LockVersion: cardOrig.Product.LockVersion})
	require.NoError(t, err)
	require.Equal(t, "1", copy1.SaleRevision)
	copy1Detail, err := s.GetProduct(admin, &v1.IDRequest{Id: copy1.Id})
	require.NoError(t, err)
	require.Equal(t, "卡密母商品（副本）", copy1Detail.Product.Name)
	require.EqualValues(t, model.ProductDraft, copy1Detail.Product.Status)
	require.NotEqual(t, cardOrig.Product.Code, copy1Detail.Product.Code)
	require.Len(t, copy1Detail.Skus, 2)
	// 按 (sort, id) 升序：低价停用(sort=10, status=2) 在前，高价启用(sort=20, status=1) 在后，且零卡密。
	require.Equal(t, "低价停用", copy1Detail.Skus[0].Name)
	require.Equal(t, "50", copy1Detail.Skus[0].PointsPrice)
	require.EqualValues(t, model.SKUDisabled, copy1Detail.Skus[0].Status)
	require.EqualValues(t, 10, copy1Detail.Skus[0].Sort)
	require.Equal(t, "0", copy1Detail.Skus[0].AvailableStock)
	require.NotEqual(t, cardOrig.Skus[0].Code, copy1Detail.Skus[0].Code)

	require.Equal(t, "高价启用", copy1Detail.Skus[1].Name)
	require.Equal(t, "100", copy1Detail.Skus[1].PointsPrice)
	require.EqualValues(t, model.SKUEnabled, copy1Detail.Skus[1].Status)
	require.EqualValues(t, 20, copy1Detail.Skus[1].Sort)
	require.Equal(t, "0", copy1Detail.Skus[1].AvailableStock)
	require.NotEqual(t, cardOrig.Skus[1].Code, copy1Detail.Skus[1].Code)

	// 再次复制同一个商品（编码不冲突）且指定自定义名称。
	copy2, err := s.DuplicateProduct(admin, &v1.DuplicateProductRequest{Id: cardRes.Id, NewName: "二次副本"})
	require.NoError(t, err)
	copy2Detail, err := s.GetProduct(admin, &v1.IDRequest{Id: copy2.Id})
	require.NoError(t, err)
	require.Equal(t, "二次副本", copy2Detail.Product.Name)
	require.NotEqual(t, copy1Detail.Product.Code, copy2Detail.Product.Code)
	require.Len(t, copy2Detail.Skus, 2)

	// 2. FILE 多规格复制：保留两个 SKU 各自的独立资产绑定。
	fileRes, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "文件母商品", DeliveryType: model.DeliveryFile, Publish: true,
		Skus: []*v1.OneStopSKUInput{
			{Name: "文件A", PointsPrice: "10", Status: 1, Sort: 1, AttachId: "601"},
			{Name: "文件B", PointsPrice: "20", Status: 2, Sort: 2, AttachId: "602"},
		},
	})
	require.NoError(t, err)
	fileOrig, err := s.GetProduct(admin, &v1.IDRequest{Id: fileRes.Id})
	require.NoError(t, err)
	fileCopy, err := s.DuplicateProduct(admin, &v1.DuplicateProductRequest{Id: fileRes.Id})
	require.NoError(t, err)
	fileCopyDetail, err := s.GetProduct(admin, &v1.IDRequest{Id: fileCopy.Id})
	require.NoError(t, err)
	require.Len(t, fileCopyDetail.Skus, 2)
	require.NotEmpty(t, fileCopyDetail.Skus[0].ProductAssetId)
	require.NotEqual(t, fileOrig.Skus[0].ProductAssetId, fileCopyDetail.Skus[0].ProductAssetId)
	require.Equal(t, "synthetic.txt", fileCopyDetail.Skus[0].ProductAssetName)
	require.NotEmpty(t, fileCopyDetail.Skus[1].ProductAssetId)
	require.NotEqual(t, fileOrig.Skus[1].ProductAssetId, fileCopyDetail.Skus[1].ProductAssetId)
	require.EqualValues(t, model.SKUDisabled, fileCopyDetail.Skus[1].Status)

	// 3. SERVICE 多规格复制：保留两个 SKU 各自的服务绑定。
	svcRes, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "服务母商品", DeliveryType: model.DeliveryService, Publish: true,
		Skus: []*v1.OneStopSKUInput{
			{Name: "档位1", PointsPrice: "30", Status: 1, Sort: 1, ProviderCode: "membership", EntitlementVersionId: "member-v1"},
			{Name: "档位2", PointsPrice: "60", Status: 1, Sort: 2, ProviderCode: "membership", EntitlementVersionId: "member-v2"},
		},
	})
	require.NoError(t, err)
	svcCopy, err := s.DuplicateProduct(admin, &v1.DuplicateProductRequest{Id: svcRes.Id})
	require.NoError(t, err)
	svcCopyDetail, err := s.GetProduct(admin, &v1.IDRequest{Id: svcCopy.Id})
	require.NoError(t, err)
	require.Len(t, svcCopyDetail.Skus, 2)
	require.Equal(t, "member-v1", svcCopyDetail.Skus[0].GetEntitlementVersion().GetVersionId())
	require.Equal(t, "member-v2", svcCopyDetail.Skus[1].GetEntitlementVersion().GetVersionId())

	// 4. 0-SKU 兼容复制。
	emptyProd, err := s.SaveProduct(admin, &v1.SaveProductRequest{
		CategoryId: cat.Id, Code: "empty_dup_src", Name: "空规格商品", DeliveryType: model.DeliveryCard,
	})
	require.NoError(t, err)
	emptyCopy, err := s.DuplicateProduct(admin, &v1.DuplicateProductRequest{Id: emptyProd.Id})
	require.NoError(t, err)
	require.Empty(t, emptyCopy.SaleRevision)
	emptyCopyDetail, err := s.GetProduct(admin, &v1.IDRequest{Id: emptyCopy.Id})
	require.NoError(t, err)
	require.Empty(t, emptyCopyDetail.Skus)
}

type hookCoverResource struct {
	*testResource
	onValidateCover func(context.Context) error
}

// ValidateCommerceCover 在验证封面前触发并发注入钩子。
func (r *hookCoverResource) ValidateCommerceCover(ctx context.Context, req *rv1.RegisterCommerceAssetRequest, o ...grpc.CallOption) (*rv1.RegisterCommerceAssetResponse, error) {
	if r.onValidateCover != nil {
		if err := r.onValidateCover(ctx); err != nil {
			return nil, err
		}
	}
	return r.testResource.ValidateCommerceCover(ctx, req, o...)
}

// TestOneStopMultiSKUTOCTOURacePublishRejected 验证草稿服务商品在锁外预检与事务加锁之间遭遇并发 SaveSKU 注入停售规格或启用停用规格时，直接上架会被拒绝并保持草稿态。
func TestOneStopMultiSKUTOCTOURacePublishRejected(t *testing.T) {
	base := service(t, sqliteDB(t))
	_, client := membershipRPC(t)
	hookRes := &hookCoverResource{testResource: &testResource{version: "resource-v1"}}
	s := NewWithProviders(base.db, "shop", base.inventory.Keys, hookRes, base.policy, servicefulfillment.Providers{
		"membership": {
			Config: config.FulfillmentProvider{Name: "会员", TenantIDs: []string{"shop"}, SalesEnabled: true},
			Client: fulfillment.NewClient(client, []string{"shop"}),
		},
		"paused": {
			Config: config.FulfillmentProvider{Name: "停售", TenantIDs: []string{"shop"}, SalesEnabled: false},
			Client: fulfillment.NewClient(client, []string{"shop"}),
		},
	})
	admin := actor(7)
	cat, err := s.SaveCategory(admin, &v1.SaveCategoryRequest{Name: "并发防线", Status: 1})
	require.NoError(t, err)

	// 1. 并发 SaveSKU 在锁外预检封面阶段插入启用但绑定 paused 服务商的新规格：必须被锁内快照集合校验拒绝。
	draft1, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "草稿服务商品1", DeliveryType: model.DeliveryService, Publish: false,
		Skus: []*v1.OneStopSKUInput{
			{Name: "正常档", PointsPrice: "10", Status: 1, Sort: 1, ProviderCode: "membership", EntitlementVersionId: "member-v1"},
		},
	})
	require.NoError(t, err)
	detail1, err := s.GetProduct(admin, &v1.IDRequest{Id: draft1.Id})
	require.NoError(t, err)

	injectedAdd := false
	hookRes.onValidateCover = func(context.Context) error {
		if injectedAdd {
			return nil
		}
		injectedAdd = true
		_, saveErr := s.SaveSKU(admin, &v1.SaveSKURequest{
			ProductId:            draft1.Id,
			Code:                 "sneaky_paused_sku",
			Name:                 "并发停售规格",
			PointsPrice:          "99",
			Status:               1,
			ProviderCode:         "paused",
			EntitlementVersionId: "member-v1",
		})
		return saveErr
	}
	_, err = s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		Id: draft1.Id, LockVersion: detail1.Product.LockVersion, CategoryId: cat.Id,
		Name: "并发上架1", DeliveryType: model.DeliveryService, CoverAttachId: "1234", Publish: true,
		Skus: []*v1.OneStopSKUInput{
			{Id: detail1.Skus[0].Id, LockVersion: detail1.Skus[0].LockVersion, Name: "正常档", PointsPrice: "10", Status: 1, Sort: 1},
		},
	})
	wantCode(t, err, xerr.CommerceConflict)
	require.True(t, injectedAdd)
	after1, err := s.GetProduct(admin, &v1.IDRequest{Id: draft1.Id})
	require.NoError(t, err)
	require.EqualValues(t, model.ProductDraft, after1.Product.Status)

	// 2. 并发 SaveSKU 在锁外预检封面阶段将未传入的既有停用 paused 规格改为启用，同时本次仅新增规格并请求上架：必须被未处理活跃规格校验拒绝。
	hookRes.onValidateCover = nil
	draft2, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "草稿服务商品2", DeliveryType: model.DeliveryService, Publish: false,
		Skus: []*v1.OneStopSKUInput{
			{Name: "停售原停用档", PointsPrice: "20", Status: 2, Sort: 1, ProviderCode: "paused", EntitlementVersionId: "member-v1"},
		},
	})
	require.NoError(t, err)
	detail2, err := s.GetProduct(admin, &v1.IDRequest{Id: draft2.Id})
	require.NoError(t, err)

	injectedEnable := false
	hookRes.onValidateCover = func(context.Context) error {
		if injectedEnable {
			return nil
		}
		injectedEnable = true
		_, saveErr := s.SaveSKU(admin, &v1.SaveSKURequest{
			Id:                   detail2.Skus[0].Id,
			LockVersion:          detail2.Skus[0].LockVersion,
			ProductId:            draft2.Id,
			Code:                 detail2.Skus[0].Code,
			Name:                 detail2.Skus[0].Name,
			PointsPrice:          detail2.Skus[0].PointsPrice,
			Status:               1,
			ProviderCode:         "paused",
			EntitlementVersionId: "member-v1",
		})
		return saveErr
	}
	_, err = s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		Id: draft2.Id, LockVersion: detail2.Product.LockVersion, CategoryId: cat.Id,
		Name: "并发上架2", DeliveryType: model.DeliveryService, CoverAttachId: "1234", Publish: true,
		Skus: []*v1.OneStopSKUInput{
			{Name: "新增正常档", PointsPrice: "30", Status: 1, Sort: 2, ProviderCode: "membership", EntitlementVersionId: "member-v1"},
		},
	})
	wantCode(t, err, xerr.CommerceSaleChanged)
	require.True(t, injectedEnable)
	after2, err := s.GetProduct(admin, &v1.IDRequest{Id: draft2.Id})
	require.NoError(t, err)
	require.EqualValues(t, model.ProductDraft, after2.Product.Status)
}

// TestShopUXStockDisplayPolicyLifecycleAndMasking 验证库存展示策略默认值、参数校验、CAS 正交保存、买家最小白名单与服务端真脱敏。
func TestShopUXStockDisplayPolicyLifecycleAndMasking(t *testing.T) {
	// 0. ComputeStockStatus 纯函数三档边界与非正阈值兜底。
	require.Equal(t, catalog.StockStatusOutOfStock, catalog.ComputeStockStatus(-1, 0))
	require.Equal(t, catalog.StockStatusOutOfStock, catalog.ComputeStockStatus(0, 0))
	require.Equal(t, catalog.StockStatusLow, catalog.ComputeStockStatus(1, 0))
	require.Equal(t, catalog.StockStatusLow, catalog.ComputeStockStatus(5, 0))
	require.Equal(t, catalog.StockStatusSufficient, catalog.ComputeStockStatus(6, 0))
	require.Equal(t, catalog.StockStatusOutOfStock, catalog.ComputeStockStatus(0, 1))
	require.Equal(t, catalog.StockStatusLow, catalog.ComputeStockStatus(1, 1))
	require.Equal(t, catalog.StockStatusSufficient, catalog.ComputeStockStatus(2, 1))
	require.Equal(t, catalog.StockStatusLow, catalog.ComputeStockStatus(3, 3))
	require.Equal(t, catalog.StockStatusSufficient, catalog.ComputeStockStatus(4, 3))

	s := shopUXServerWithProviders(t)
	admin, buyer := actor(7), actor(8)

	// 1. 缺省策略回退（未落库）：管理端与买家端默认均为 exact / 5，买家端严禁返回 lock_version 与草稿须知。
	initAdminPolicy, err := s.GetShopPolicy(admin, &v1.Empty{})
	require.NoError(t, err)
	require.Equal(t, "0", initAdminPolicy.LockVersion)
	require.Equal(t, "", initAdminPolicy.DefaultExchangeNotice)
	require.NotEmpty(t, initAdminPolicy.EffectiveExchangeNotice)
	require.Equal(t, catalog.StockDisplayExact, initAdminPolicy.StockDisplayMode)
	require.EqualValues(t, catalog.DefaultBuyerLowStockThreshold, initAdminPolicy.LowStockThreshold)

	initBuyerPolicy, err := s.GetBuyerShopPolicy(buyer, &v1.Empty{})
	require.NoError(t, err)
	require.Equal(t, initAdminPolicy.EffectiveExchangeNotice, initBuyerPolicy.EffectiveExchangeNotice)
	require.Equal(t, catalog.StockDisplayExact, initBuyerPolicy.StockDisplayMode)
	require.EqualValues(t, catalog.DefaultBuyerLowStockThreshold, initBuyerPolicy.LowStockThreshold)
	require.Empty(t, initBuyerPolicy.LockVersion)
	require.Empty(t, initBuyerPolicy.DefaultExchangeNotice)

	// 2. 参数白名单校验与首次建行 CAS 冲突。
	_, err = s.SaveShopStockDisplayPolicy(admin, nil)
	wantCode(t, err, xerr.RequestParamError)
	for _, bad := range []*v1.SaveShopStockDisplayPolicyRequest{
		{StockDisplayMode: "", LowStockThreshold: 5},
		{StockDisplayMode: "LEVEL", LowStockThreshold: 5},
		{StockDisplayMode: " exact", LowStockThreshold: 5},
		{StockDisplayMode: "fuzzy", LowStockThreshold: 5},
		{StockDisplayMode: catalog.StockDisplayLevel, LowStockThreshold: 0},
		{StockDisplayMode: catalog.StockDisplayLevel, LowStockThreshold: -5},
		{StockDisplayMode: catalog.StockDisplayLevel, LowStockThreshold: 1000000},
	} {
		_, err = s.SaveShopStockDisplayPolicy(admin, bad)
		wantCode(t, err, xerr.RequestParamError)
	}
	_, err = s.SaveShopStockDisplayPolicy(admin, &v1.SaveShopStockDisplayPolicyRequest{
		StockDisplayMode: catalog.StockDisplayLevel, LowStockThreshold: 10, LockVersion: "1",
	})
	wantCode(t, err, xerr.CommerceConflict)

	// 3. 权限隔离校验：缺少 settings:edit 拒绝保存，缺少 shop:view 拒绝读取买家策略。
	origPolicy := s.policy
	s.policy = selectivePolicy{scope: database.DataScope{Type: database.DataScopeAll}, denied: map[string]bool{v1.PermissionSettingsEdit: true}}
	_, err = s.SaveShopStockDisplayPolicy(admin, &v1.SaveShopStockDisplayPolicyRequest{
		StockDisplayMode: catalog.StockDisplayLevel, LowStockThreshold: 10,
	})
	wantCode(t, err, xerr.Forbidden)
	s.policy = selectivePolicy{scope: database.DataScope{Type: database.DataScopeAll}, denied: map[string]bool{v1.PermissionShopView: true}}
	_, err = s.GetBuyerShopPolicy(buyer, &v1.Empty{})
	wantCode(t, err, xerr.Forbidden)
	s.policy = origPolicy

	// 4. 首次建行与双面板正交保存（零互覆）+ CAS 冲突。
	p1, err := s.SaveShopStockDisplayPolicy(admin, &v1.SaveShopStockDisplayPolicyRequest{
		StockDisplayMode: catalog.StockDisplayLevel, LowStockThreshold: 10, LockVersion: "",
	})
	require.NoError(t, err)
	require.Equal(t, "1", p1.LockVersion)
	require.Equal(t, "", p1.DefaultExchangeNotice)
	require.NotEmpty(t, p1.EffectiveExchangeNotice)
	require.Equal(t, catalog.StockDisplayLevel, p1.StockDisplayMode)
	require.EqualValues(t, 10, p1.LowStockThreshold)

	// 已建行后再传空版本或 "0" 必须报并发冲突。
	for _, staleVer := range []string{"", "0", "99"} {
		_, err = s.SaveShopStockDisplayPolicy(admin, &v1.SaveShopStockDisplayPolicyRequest{
			StockDisplayMode: catalog.StockDisplayExact, LowStockThreshold: 5, LockVersion: staleVer,
		})
		wantCode(t, err, xerr.CommerceConflict)
	}

	// SaveShopPolicy 仅改兑换须知，不覆盖库存展示列。
	p2, err := s.SaveShopPolicy(admin, &v1.SaveShopPolicyRequest{
		DefaultExchangeNotice: "租户自定义须知", LockVersion: p1.LockVersion,
	})
	require.NoError(t, err)
	require.Equal(t, "2", p2.LockVersion)
	require.Equal(t, "租户自定义须知", p2.DefaultExchangeNotice)
	require.Equal(t, "租户自定义须知", p2.EffectiveExchangeNotice)
	require.Equal(t, catalog.StockDisplayLevel, p2.StockDisplayMode)
	require.EqualValues(t, 10, p2.LowStockThreshold)

	// 过期版本保存库存展示策略被 CAS 拒绝。
	_, err = s.SaveShopStockDisplayPolicy(admin, &v1.SaveShopStockDisplayPolicyRequest{
		StockDisplayMode: catalog.StockDisplayExact, LowStockThreshold: 1, LockVersion: p1.LockVersion,
	})
	wantCode(t, err, xerr.CommerceConflict)

	// SaveShopStockDisplayPolicy 支持边界值 1 与 999999，且不覆盖兑换须知。
	p3, err := s.SaveShopStockDisplayPolicy(admin, &v1.SaveShopStockDisplayPolicyRequest{
		StockDisplayMode: catalog.StockDisplayExact, LowStockThreshold: 1, LockVersion: p2.LockVersion,
	})
	require.NoError(t, err)
	require.Equal(t, "3", p3.LockVersion)
	require.Equal(t, "租户自定义须知", p3.DefaultExchangeNotice)
	require.Equal(t, catalog.StockDisplayExact, p3.StockDisplayMode)
	require.EqualValues(t, 1, p3.LowStockThreshold)

	p4, err := s.SaveShopStockDisplayPolicy(admin, &v1.SaveShopStockDisplayPolicyRequest{
		StockDisplayMode: catalog.StockDisplayLevel, LowStockThreshold: 999999, LockVersion: p3.LockVersion,
	})
	require.NoError(t, err)
	require.Equal(t, "4", p4.LockVersion)
	require.Equal(t, "租户自定义须知", p4.DefaultExchangeNotice)
	require.Equal(t, catalog.StockDisplayLevel, p4.StockDisplayMode)
	require.EqualValues(t, 999999, p4.LowStockThreshold)

	// GetBuyerShopPolicy 白名单校验：返回生效须知与库存策略，不暴露 lock_version 与草稿须知。
	buyerPolicy, err := s.GetBuyerShopPolicy(buyer, &v1.Empty{})
	require.NoError(t, err)
	require.Equal(t, "租户自定义须知", buyerPolicy.EffectiveExchangeNotice)
	require.Equal(t, catalog.StockDisplayLevel, buyerPolicy.StockDisplayMode)
	require.EqualValues(t, 999999, buyerPolicy.LowStockThreshold)
	require.Empty(t, buyerPolicy.LockVersion)
	require.Empty(t, buyerPolicy.DefaultExchangeNotice)

	// 另起隔离库验证首次由 SaveShopPolicy 建行时，库存列自动补写 exact / 5 且后续 SaveShopStockDisplayPolicy 互不覆盖。
	t.Run("NoticeFirstInitDefaults", func(t *testing.T) {
		fresh := service(t, sqliteDB(t))
		first, err := fresh.SaveShopPolicy(admin, &v1.SaveShopPolicyRequest{DefaultExchangeNotice: "先建须知", LockVersion: "0"})
		require.NoError(t, err)
		require.Equal(t, "1", first.LockVersion)
		require.Equal(t, catalog.StockDisplayExact, first.StockDisplayMode)
		require.EqualValues(t, 5, first.LowStockThreshold)

		var persisted model.ShopPolicy
		require.NoError(t, fresh.db.WithContext(admin).Where("tenant_id = ? AND is_deleted = 0", "shop").Take(&persisted).Error)
		require.Equal(t, catalog.StockDisplayExact, persisted.StockDisplayMode)
		require.EqualValues(t, 5, persisted.LowStockThreshold)

		updated, err := fresh.SaveShopStockDisplayPolicy(admin, &v1.SaveShopStockDisplayPolicyRequest{
			StockDisplayMode: catalog.StockDisplayLevel, LowStockThreshold: 7, LockVersion: first.LockVersion,
		})
		require.NoError(t, err)
		require.Equal(t, "2", updated.LockVersion)
		require.Equal(t, "先建须知", updated.DefaultExchangeNotice)
		require.Equal(t, catalog.StockDisplayLevel, updated.StockDisplayMode)
		require.EqualValues(t, 7, updated.LowStockThreshold)
	})

	// 5. 准备 CARD(default)、CARD(override)、FILE、SERVICE 商品验证 level 脱敏与 exact 精确展示。
	cat, err := s.SaveCategory(admin, &v1.SaveCategoryRequest{Name: "库存策略测试", Status: 1})
	require.NoError(t, err)

	cardDefault, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "默认须知卡密", DeliveryType: model.DeliveryCard, Publish: true, NoticeMode: "default",
		Skus: []*v1.OneStopSKUInput{
			{Name: "售罄档", PointsPrice: "10", Status: 1, Sort: 1},
			{Name: "临界低库存档", PointsPrice: "20", Status: 1, Sort: 2, InitialCards: []string{"m-low-1", "m-low-2", "m-low-3"}},
			{Name: "充足档", PointsPrice: "30", Status: 1, Sort: 3, InitialCards: []string{"m-ok-1", "m-ok-2", "m-ok-3", "m-ok-4"}},
		},
	})
	require.NoError(t, err)

	cardOverride, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "覆盖须知卡密", DeliveryType: model.DeliveryCard, Publish: true,
		NoticeMode: "override", ExchangeNotice: "单品覆盖须知",
		Skus: []*v1.OneStopSKUInput{
			{Name: "覆盖档", PointsPrice: "15", Status: 1, Sort: 1, InitialCards: []string{"m-ov-1", "m-ov-2"}},
		},
	})
	require.NoError(t, err)

	fileProd, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "资料商品", DeliveryType: model.DeliveryFile, Publish: true,
		Skus: []*v1.OneStopSKUInput{{Name: "资料档", PointsPrice: "25", Status: 1, Sort: 1, AttachId: "701"}},
	})
	require.NoError(t, err)

	svcProd, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "服务商品", DeliveryType: model.DeliveryService, Publish: true,
		Skus: []*v1.OneStopSKUInput{{Name: "服务档", PointsPrice: "35", Status: 1, Sort: 1, ProviderCode: "membership", EntitlementVersionId: "member-v1"}},
	})
	require.NoError(t, err)

	// 切换策略为 level + threshold=3。
	pLevel, err := s.SaveShopStockDisplayPolicy(admin, &v1.SaveShopStockDisplayPolicyRequest{
		StockDisplayMode: catalog.StockDisplayLevel, LowStockThreshold: 3, LockVersion: p4.LockVersion,
	})
	require.NoError(t, err)

	// 5a. level 模式下：买家列表全部 CARD SKU 清空 AvailableStock，填充 StockStatus 与 StockDisplayMode；非 CARD 保持为空。
	shopList, err := s.ListShopProducts(buyer, &v1.ProductListRequest{Current: 1, Size: 20})
	require.NoError(t, err)
	listByID := make(map[string]*v1.Product, len(shopList.Records))
	for _, rec := range shopList.Records {
		listByID[rec.Id] = rec
	}

	gotDefList := listByID[cardDefault.Id]
	require.NotNil(t, gotDefList)
	require.Len(t, gotDefList.Skus, 3)
	require.Equal(t, []string{"", "", ""}, []string{gotDefList.Skus[0].AvailableStock, gotDefList.Skus[1].AvailableStock, gotDefList.Skus[2].AvailableStock})
	require.Equal(t, []string{catalog.StockStatusOutOfStock, catalog.StockStatusLow, catalog.StockStatusSufficient}, []string{gotDefList.Skus[0].StockStatus, gotDefList.Skus[1].StockStatus, gotDefList.Skus[2].StockStatus})
	require.Equal(t, []string{catalog.StockDisplayLevel, catalog.StockDisplayLevel, catalog.StockDisplayLevel}, []string{gotDefList.Skus[0].StockDisplayMode, gotDefList.Skus[1].StockDisplayMode, gotDefList.Skus[2].StockDisplayMode})

	gotOvList := listByID[cardOverride.Id]
	require.NotNil(t, gotOvList)
	require.Equal(t, "单品覆盖须知", gotOvList.EffectiveExchangeNotice)
	require.Len(t, gotOvList.Skus, 1)
	require.Empty(t, gotOvList.Skus[0].AvailableStock)
	require.Equal(t, catalog.StockStatusLow, gotOvList.Skus[0].StockStatus)
	require.Equal(t, catalog.StockDisplayLevel, gotOvList.Skus[0].StockDisplayMode)

	for _, nonCardID := range []string{fileProd.Id, svcProd.Id} {
		rec := listByID[nonCardID]
		require.NotNil(t, rec)
		require.Len(t, rec.Skus, 1)
		require.Empty(t, rec.Skus[0].AvailableStock)
		require.Empty(t, rec.Skus[0].StockStatus)
		require.Empty(t, rec.Skus[0].StockDisplayMode)
	}

	// 5b. level 模式下：买家详情（含 notice_mode="override"）必须同样清空 AvailableStock 并计算三档状态。
	defDetail, err := s.GetShopProduct(buyer, &v1.IDRequest{Id: cardDefault.Id})
	require.NoError(t, err)
	require.Len(t, defDetail.Skus, 3)
	require.Equal(t, []string{"", "", ""}, []string{defDetail.Skus[0].AvailableStock, defDetail.Skus[1].AvailableStock, defDetail.Skus[2].AvailableStock})
	require.Equal(t, []string{catalog.StockStatusOutOfStock, catalog.StockStatusLow, catalog.StockStatusSufficient}, []string{defDetail.Skus[0].StockStatus, defDetail.Skus[1].StockStatus, defDetail.Skus[2].StockStatus})
	require.Equal(t, []string{catalog.StockDisplayLevel, catalog.StockDisplayLevel, catalog.StockDisplayLevel}, []string{defDetail.Skus[0].StockDisplayMode, defDetail.Skus[1].StockDisplayMode, defDetail.Skus[2].StockDisplayMode})

	ovDetail, err := s.GetShopProduct(buyer, &v1.IDRequest{Id: cardOverride.Id})
	require.NoError(t, err)
	require.Equal(t, "单品覆盖须知", ovDetail.Product.EffectiveExchangeNotice)
	require.Len(t, ovDetail.Skus, 1)
	require.Empty(t, ovDetail.Skus[0].AvailableStock)
	require.Equal(t, catalog.StockStatusLow, ovDetail.Skus[0].StockStatus)
	require.Equal(t, catalog.StockDisplayLevel, ovDetail.Skus[0].StockDisplayMode)

	// 5c. level 模式下：管理端 GetProduct / ListSKUs 仍返回精确库存，且不填充买家 StockDisplayMode。
	adminDetail, err := s.GetProduct(admin, &v1.IDRequest{Id: cardDefault.Id})
	require.NoError(t, err)
	require.Equal(t, []string{"0", "3", "4"}, []string{adminDetail.Skus[0].AvailableStock, adminDetail.Skus[1].AvailableStock, adminDetail.Skus[2].AvailableStock})
	require.Equal(t, []string{"", "", ""}, []string{adminDetail.Skus[0].StockDisplayMode, adminDetail.Skus[1].StockDisplayMode, adminDetail.Skus[2].StockDisplayMode})
	require.Equal(t, []string{catalog.StockStatusOutOfStock, catalog.StockStatusLow, catalog.StockStatusLow}, []string{adminDetail.Skus[0].StockStatus, adminDetail.Skus[1].StockStatus, adminDetail.Skus[2].StockStatus})

	adminSKUs, err := s.ListSKUs(admin, &v1.IDRequest{Id: cardOverride.Id})
	require.NoError(t, err)
	require.Len(t, adminSKUs.Records, 1)
	require.Equal(t, "2", adminSKUs.Records[0].AvailableStock)
	require.Equal(t, catalog.StockStatusLow, adminSKUs.Records[0].StockStatus)
	require.Empty(t, adminSKUs.Records[0].StockDisplayMode)

	// 5d. 切回 exact + threshold=2：买家列表与详情恢复精确 AvailableStock，并按新阈值重算 StockStatus（3 件 > 2 -> SUFFICIENT）。
	_, err = s.SaveShopStockDisplayPolicy(admin, &v1.SaveShopStockDisplayPolicyRequest{
		StockDisplayMode: catalog.StockDisplayExact, LowStockThreshold: 2, LockVersion: pLevel.LockVersion,
	})
	require.NoError(t, err)

	exactList, err := s.ListShopProducts(buyer, &v1.ProductListRequest{Current: 1, Size: 20, DeliveryType: model.DeliveryCard})
	require.NoError(t, err)
	exactByID := make(map[string]*v1.Product, len(exactList.Records))
	for _, rec := range exactList.Records {
		exactByID[rec.Id] = rec
	}
	require.Equal(t, []string{"0", "3", "4"}, []string{exactByID[cardDefault.Id].Skus[0].AvailableStock, exactByID[cardDefault.Id].Skus[1].AvailableStock, exactByID[cardDefault.Id].Skus[2].AvailableStock})
	require.Equal(t, []string{catalog.StockStatusOutOfStock, catalog.StockStatusSufficient, catalog.StockStatusSufficient}, []string{exactByID[cardDefault.Id].Skus[0].StockStatus, exactByID[cardDefault.Id].Skus[1].StockStatus, exactByID[cardDefault.Id].Skus[2].StockStatus})
	require.Equal(t, []string{catalog.StockDisplayExact, catalog.StockDisplayExact, catalog.StockDisplayExact}, []string{exactByID[cardDefault.Id].Skus[0].StockDisplayMode, exactByID[cardDefault.Id].Skus[1].StockDisplayMode, exactByID[cardDefault.Id].Skus[2].StockDisplayMode})

	ovExactDetail, err := s.GetShopProduct(buyer, &v1.IDRequest{Id: cardOverride.Id})
	require.NoError(t, err)
	require.Equal(t, "2", ovExactDetail.Skus[0].AvailableStock)
	require.Equal(t, catalog.StockStatusLow, ovExactDetail.Skus[0].StockStatus)
	require.Equal(t, catalog.StockDisplayExact, ovExactDetail.Skus[0].StockDisplayMode)
}

// TestProductAndSKUCoverValidationIdempotentAndMultiSKUDedup 验证 SaveProduct / SaveSKU / SaveProductOneStop 对直传封面的幂等冻结、去重校验及逻辑引用输出。
func TestProductAndSKUCoverValidationIdempotentAndMultiSKUDedup(t *testing.T) {
	base := service(t, sqliteDB(t))
	spyRes := &spyCoverResource{
		testResource: &testResource{version: "resource-v1"},
		rejectIDs: map[int64]error{
			88888: status.Error(codes.PermissionDenied, "private asset cannot be public cover"),
		},
	}
	s := NewWithProviders(base.db, "shop", base.inventory.Keys, spyRes, base.policy, nil)
	admin := actor(7)

	cat, err := s.SaveCategory(admin, &v1.SaveCategoryRequest{Name: "封面直传冻结类目", Status: 1})
	require.NoError(t, err)

	// 1. SaveProduct 冻结商品封面并返回稳定逻辑引用路径 /blade-commerce/shop/cover?id=<attach_id>（绝不持久化签名 URL）。
	prod, err := s.SaveProduct(admin, &v1.SaveProductRequest{
		CategoryId:    cat.Id,
		Code:          "cover-direct-prod",
		Name:          "封面直传商品",
		DeliveryType:  model.DeliveryCard,
		CoverAttachId: "3001",
	})
	require.NoError(t, err)
	require.Equal(t, []int64{3001}, spyRes.validatedIDs)

	prodDetail, err := s.GetProduct(admin, &v1.IDRequest{Id: prod.Id})
	require.NoError(t, err)
	require.Equal(t, "3001", prodDetail.Product.GetCoverAttachId())
	require.Equal(t, "/blade-commerce/shop/cover?id=3001", prodDetail.Product.GetCoverUrl())

	// 2. SaveSKU 冻结规格独立封面，且重复保存同一封面保持幂等。
	spyRes.validatedIDs = nil
	sku, err := s.SaveSKU(admin, &v1.SaveSKURequest{
		ProductId:     prod.Id,
		Code:          "cover-direct-sku",
		Name:          "独立封面规格",
		PointsPrice:   "50",
		Status:        1,
		CoverAttachId: "3002",
	})
	require.NoError(t, err)
	require.Equal(t, []int64{3002}, spyRes.validatedIDs)

	skuList, err := s.ListSKUs(admin, &v1.IDRequest{Id: prod.Id})
	require.NoError(t, err)
	require.Len(t, skuList.Records, 1)
	require.Equal(t, "3002", skuList.Records[0].GetCoverAttachId())
	require.Equal(t, "/blade-commerce/shop/cover?id=3002", skuList.Records[0].GetCoverUrl())

	spyRes.validatedIDs = nil
	_, err = s.SaveSKU(admin, &v1.SaveSKURequest{
		Id:            sku.Id,
		ProductId:     prod.Id,
		Code:          "cover-direct-sku",
		Name:          "独立封面规格",
		PointsPrice:   "50",
		Status:        1,
		LockVersion:   sku.LockVersion,
		CoverAttachId: "3002",
	})
	require.NoError(t, err)
	require.Equal(t, []int64{3002}, spyRes.validatedIDs)

	skuListAgain, err := s.ListSKUs(admin, &v1.IDRequest{Id: prod.Id})
	require.NoError(t, err)
	require.Len(t, skuListAgain.Records, 1)
	require.Equal(t, "3002", skuListAgain.Records[0].GetCoverAttachId())
	require.Equal(t, "/blade-commerce/shop/cover?id=3002", skuListAgain.Records[0].GetCoverUrl())

	// 3. SaveProductOneStop 多 SKU 共用封面去重调用 ValidateCommerceCover，拒绝私有或非法附件 ID。
	spyRes.validatedIDs = nil
	_, err = s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId:    cat.Id,
		Name:          "非法封面拦截商品",
		DeliveryType:  model.DeliveryCard,
		CoverAttachId: "3001",
		Skus: []*v1.OneStopSKUInput{
			{Name: "合法档", PointsPrice: "10", Status: 1, Sort: 1, CoverAttachId: "3001"},
			{Name: "私有附件档", PointsPrice: "20", Status: 1, Sort: 2, CoverAttachId: "88888"},
		},
	})
	wantCode(t, err, xerr.CommerceFileUnavailable)
	require.Equal(t, []int64{3001, 88888}, spyRes.validatedIDs)
}

type spyCoverResource struct {
	*testResource
	validatedIDs []int64
	rejectIDs    map[int64]error
}

func (r *spyCoverResource) ValidateCommerceCover(ctx context.Context, req *rv1.RegisterCommerceAssetRequest, o ...grpc.CallOption) (*rv1.RegisterCommerceAssetResponse, error) {
	r.validatedIDs = append(r.validatedIDs, req.GetAttachId())
	if err, reject := r.rejectIDs[req.GetAttachId()]; reject {
		return nil, err
	}
	return r.testResource.ValidateCommerceCover(ctx, req, o...)
}

// TestSKUCoverInheritanceClearDuplicateAndValidation 验证 AC-001~AC-003：SKU 独立封面优先级、去重事务外校验、清空恢复沿用、行内保存防丢失、单规格兼容保留及复制拷贝。
func TestSKUCoverInheritanceClearDuplicateAndValidation(t *testing.T) {
	base := service(t, sqliteDB(t))
	spyRes := &spyCoverResource{
		testResource: &testResource{version: "resource-v1"},
		rejectIDs: map[int64]error{
			99999: status.Error(codes.NotFound, "cross-tenant or missing cover"),
		},
	}
	s := NewWithProviders(base.db, "shop", base.inventory.Keys, spyRes, base.policy, nil)
	admin, buyer := actor(7), actor(8)

	cat, err := s.SaveCategory(admin, &v1.SaveCategoryRequest{Name: "规格配图类目", Status: 1})
	require.NoError(t, err)

	// 1. AC-001：商品主图 C0=1000，S1 沿用主图，S2/S3 共享专属封面 C2=2002（校验 RPC 必须去重只调一次 1000 与一次 2002）。
	created, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "多图商品", DeliveryType: model.DeliveryCard, CoverAttachId: "1000", Publish: true,
		Skus: []*v1.OneStopSKUInput{
			{Name: "沿用档", PointsPrice: "10", Status: 1, Sort: 1},
			{Name: "专属档A", PointsPrice: "20", Status: 1, Sort: 2, CoverAttachId: "2002"},
			{Name: "专属档B", PointsPrice: "30", Status: 1, Sort: 3, CoverAttachId: "2002"},
		},
	})
	require.NoError(t, err)
	require.Equal(t, []int64{1000, 2002}, spyRes.validatedIDs)

	assertCoverVO := func(skus []*v1.SKU) {
		require.Len(t, skus, 3)
		require.Empty(t, skus[0].GetCoverAttachId())
		require.Empty(t, skus[0].GetCoverUrl())
		require.Equal(t, "/blade-commerce/shop/cover?id=1000", skus[0].GetEffectiveCoverUrl())

		require.Equal(t, "2002", skus[1].GetCoverAttachId())
		require.Equal(t, "/blade-commerce/shop/cover?id=2002", skus[1].GetCoverUrl())
		require.Equal(t, "/blade-commerce/shop/cover?id=2002", skus[1].GetEffectiveCoverUrl())

		require.Equal(t, "2002", skus[2].GetCoverAttachId())
		require.Equal(t, "/blade-commerce/shop/cover?id=2002", skus[2].GetCoverUrl())
		require.Equal(t, "/blade-commerce/shop/cover?id=2002", skus[2].GetEffectiveCoverUrl())
	}

	adminDetail, err := s.GetProduct(admin, &v1.IDRequest{Id: created.Id})
	require.NoError(t, err)
	assertCoverVO(adminDetail.Skus)

	adminSKUList, err := s.ListSKUs(admin, &v1.IDRequest{Id: created.Id})
	require.NoError(t, err)
	assertCoverVO(adminSKUList.Records)

	shopDetail, err := s.GetShopProduct(buyer, &v1.IDRequest{Id: created.Id})
	require.NoError(t, err)
	assertCoverVO(shopDetail.Skus)

	shopList, err := s.ListShopProducts(buyer, &v1.ProductListRequest{Current: 1, Size: 20})
	require.NoError(t, err)
	require.Len(t, shopList.Records, 1)
	assertCoverVO(shopList.Records[0].Skus)

	// 2. AC-002：SaveSKU 透传保留封面、显式置空恢复沿用商品主图。
	s2 := adminDetail.Skus[1]
	spyRes.validatedIDs = nil
	keepRes, err := s.SaveSKU(admin, &v1.SaveSKURequest{
		Id: s2.Id, LockVersion: s2.LockVersion, ProductId: created.Id,
		Code: s2.Code, Name: s2.Name, PointsPrice: "25", Status: 1, Sort: s2.Sort,
		CoverAttachId: s2.CoverAttachId,
	})
	require.NoError(t, err)
	require.Equal(t, []int64{2002}, spyRes.validatedIDs)

	afterKeep, err := s.GetProduct(admin, &v1.IDRequest{Id: created.Id})
	require.NoError(t, err)
	require.Equal(t, "2002", afterKeep.Skus[1].GetCoverAttachId())
	require.Equal(t, "/blade-commerce/shop/cover?id=2002", afterKeep.Skus[1].GetEffectiveCoverUrl())

	// SaveSKU 传空字符串清空专属封面 -> 恢复沿用商品主图 1000。
	spyRes.validatedIDs = nil
	_, err = s.SaveSKU(admin, &v1.SaveSKURequest{
		Id: s2.Id, LockVersion: keepRes.LockVersion, ProductId: created.Id,
		Code: s2.Code, Name: s2.Name, PointsPrice: "25", Status: 1, Sort: s2.Sort,
		CoverAttachId: "",
	})
	require.NoError(t, err)
	require.Empty(t, spyRes.validatedIDs)

	afterClear, err := s.GetShopProduct(buyer, &v1.IDRequest{Id: created.Id})
	require.NoError(t, err)
	require.Empty(t, afterClear.Skus[1].GetCoverAttachId())
	require.Empty(t, afterClear.Skus[1].GetCoverUrl())
	require.Equal(t, "/blade-commerce/shop/cover?id=1000", afterClear.Skus[1].GetEffectiveCoverUrl())

	// SaveProductOneStop 多规格更新设置新图 2004 并清空 S3 图。
	adminAfterClear, err := s.GetProduct(admin, &v1.IDRequest{Id: created.Id})
	require.NoError(t, err)
	spyRes.validatedIDs = nil
	_, err = s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		Id: created.Id, LockVersion: adminAfterClear.Product.LockVersion,
		CategoryId: cat.Id, Name: "多图商品", DeliveryType: model.DeliveryCard, CoverAttachId: "1000", Publish: true,
		Skus: []*v1.OneStopSKUInput{
			{Id: adminAfterClear.Skus[0].Id, LockVersion: adminAfterClear.Skus[0].LockVersion, Name: "沿用档", PointsPrice: "10", Status: 1, Sort: 1},
			{Id: adminAfterClear.Skus[1].Id, LockVersion: adminAfterClear.Skus[1].LockVersion, Name: "专属档A", PointsPrice: "25", Status: 1, Sort: 2, CoverAttachId: "2004"},
			{Id: adminAfterClear.Skus[2].Id, LockVersion: adminAfterClear.Skus[2].LockVersion, Name: "专属档B", PointsPrice: "30", Status: 1, Sort: 3, CoverAttachId: ""},
		},
	})
	require.NoError(t, err)
	require.Equal(t, []int64{1000, 2004}, spyRes.validatedIDs)

	// DuplicateProduct 同步拷贝 SKU 专属封面。
	dupRes, err := s.DuplicateProduct(admin, &v1.DuplicateProductRequest{Id: created.Id})
	require.NoError(t, err)
	dupDetail, err := s.GetProduct(admin, &v1.IDRequest{Id: dupRes.Id})
	require.NoError(t, err)
	require.Equal(t, "1000", dupDetail.Product.GetCoverAttachId())
	require.Len(t, dupDetail.Skus, 3)
	require.Empty(t, dupDetail.Skus[0].GetCoverAttachId())
	require.Equal(t, "/blade-commerce/shop/cover?id=1000", dupDetail.Skus[0].GetEffectiveCoverUrl())
	require.Equal(t, "2004", dupDetail.Skus[1].GetCoverAttachId())
	require.Equal(t, "/blade-commerce/shop/cover?id=2004", dupDetail.Skus[1].GetCoverUrl())
	require.Equal(t, "/blade-commerce/shop/cover?id=2004", dupDetail.Skus[1].GetEffectiveCoverUrl())
	require.Empty(t, dupDetail.Skus[2].GetCoverAttachId())
	require.Equal(t, "/blade-commerce/shop/cover?id=1000", dupDetail.Skus[2].GetEffectiveCoverUrl())

	// 单规格兼容分支（不传 Skus 数组）：保留原有 SKU 独立封面不清零。
	singleRes, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "单规格兼容商品", DeliveryType: model.DeliveryCard, CoverAttachId: "1000", PointsPrice: "10",
	})
	require.NoError(t, err)
	singleBefore, err := s.GetProduct(admin, &v1.IDRequest{Id: singleRes.Id})
	require.NoError(t, err)
	_, err = s.SaveSKU(admin, &v1.SaveSKURequest{
		Id: singleBefore.Skus[0].Id, LockVersion: singleBefore.Skus[0].LockVersion, ProductId: singleRes.Id,
		Code: singleBefore.Skus[0].Code, Name: singleBefore.Skus[0].Name, PointsPrice: "10", Status: 1,
		CoverAttachId: "2005",
	})
	require.NoError(t, err)
	singleBefore, err = s.GetProduct(admin, &v1.IDRequest{Id: singleRes.Id})
	require.NoError(t, err)
	_, err = s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		Id: singleRes.Id, LockVersion: singleBefore.Product.LockVersion,
		CategoryId: cat.Id, Name: "单规格兼容改价", DeliveryType: model.DeliveryCard, CoverAttachId: "1000", PointsPrice: "15",
	})
	require.NoError(t, err)
	singleAfter, err := s.GetProduct(admin, &v1.IDRequest{Id: singleRes.Id})
	require.NoError(t, err)
	require.Equal(t, "2005", singleAfter.Skus[0].GetCoverAttachId())
	require.Equal(t, "/blade-commerce/shop/cover?id=2005", singleAfter.Skus[0].GetEffectiveCoverUrl())

	// 3. AC-003：非法格式与跨租户/无效封面 ID 在事务外拦截，DB 状态不变。
	snapBeforeErr := snapshot(t, s.db)
	for _, badCover := range []string{"abc", "-1", "0"} {
		_, err = s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
			CategoryId: cat.Id, Name: "非法封面商品", DeliveryType: model.DeliveryCard,
			Skus: []*v1.OneStopSKUInput{{Name: "档", PointsPrice: "10", Status: 1, CoverAttachId: badCover}},
		})
		wantCode(t, err, xerr.RequestParamError)

		_, err = s.SaveSKU(admin, &v1.SaveSKURequest{
			ProductId: created.Id, Code: "bad_cov_sku", Name: "坏封面", PointsPrice: "10", Status: 1, CoverAttachId: badCover,
		})
		wantCode(t, err, xerr.RequestParamError)
	}
	_, err = s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "越权封面商品", DeliveryType: model.DeliveryCard,
		Skus: []*v1.OneStopSKUInput{{Name: "档", PointsPrice: "10", Status: 1, CoverAttachId: "99999"}},
	})
	wantCode(t, err, xerr.CommerceFileUnavailable)
	_, err = s.SaveSKU(admin, &v1.SaveSKURequest{
		ProductId: created.Id, Code: "missing_cov_sku", Name: "越权封面", PointsPrice: "10", Status: 1, CoverAttachId: "99999",
	})
	wantCode(t, err, xerr.CommerceFileUnavailable)
	require.Equal(t, snapBeforeErr, snapshot(t, s.db))
}

// TestOrderCoverSnapshotImmutableAcrossBalanceRedeem 验证 AC-004：余额兑换下单固化封面快照（SKU 专属/SPU 回退/无图），后续换图删图不影响历史订单。
func TestOrderCoverSnapshotImmutableAcrossBalanceRedeem(t *testing.T) {
	s := service(t, sqliteDB(t))
	admin, buyer := actor(7), actor(8)
	cat, err := s.SaveCategory(admin, &v1.SaveCategoryRequest{Name: "快照类目", Status: 1})
	require.NoError(t, err)
	fund(t, s, 8, "500", "cover_snap_fund_01")

	pWithCover, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "有图商品", DeliveryType: model.DeliveryCard, CoverAttachId: "1000", Publish: true,
		Skus: []*v1.OneStopSKUInput{
			{Name: "沿用档", PointsPrice: "10", Status: 1, Sort: 1, InitialCards: []string{"snap-c-1"}},
			{Name: "专属档", PointsPrice: "20", Status: 1, Sort: 2, CoverAttachId: "2002", InitialCards: []string{"snap-c-2"}},
		},
	})
	require.NoError(t, err)
	pNoCover, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "无图商品", DeliveryType: model.DeliveryCard, Publish: true,
		Skus: []*v1.OneStopSKUInput{
			{Name: "无图档", PointsPrice: "15", Status: 1, Sort: 1, InitialCards: []string{"snap-c-3"}},
		},
	})
	require.NoError(t, err)

	d1, err := s.GetShopProduct(buyer, &v1.IDRequest{Id: pWithCover.Id})
	require.NoError(t, err)
	d2, err := s.GetShopProduct(buyer, &v1.IDRequest{Id: pNoCover.Id})
	require.NoError(t, err)

	ordInherit, err := s.Redeem(buyer, &v1.RedeemRequest{
		SkuId: d1.Skus[0].Id, Quantity: 1, SaleRevision: d1.Skus[0].SaleRevision,
		SettlementMethod: "POINTS", RequestId: "snap_redeem_inh_01",
	})
	require.NoError(t, err)
	ordSKU, err := s.Redeem(buyer, &v1.RedeemRequest{
		SkuId: d1.Skus[1].Id, Quantity: 1, SaleRevision: d1.Skus[1].SaleRevision,
		SettlementMethod: "POINTS", RequestId: "snap_redeem_sku_01",
	})
	require.NoError(t, err)
	ordEmpty, err := s.Redeem(buyer, &v1.RedeemRequest{
		SkuId: d2.Skus[0].Id, Quantity: 1, SaleRevision: d2.Skus[0].SaleRevision,
		SettlementMethod: "POINTS", RequestId: "snap_redeem_emp_01",
	})
	require.NoError(t, err)

	// 下单后更换商品主图并清空原 SKU 专属封面。
	adminD1, err := s.GetProduct(admin, &v1.IDRequest{Id: pWithCover.Id})
	require.NoError(t, err)
	_, err = s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		Id: pWithCover.Id, LockVersion: adminD1.Product.LockVersion,
		CategoryId: cat.Id, Name: "有图商品", DeliveryType: model.DeliveryCard, CoverAttachId: "3003", Publish: true,
		Skus: []*v1.OneStopSKUInput{
			{Id: adminD1.Skus[0].Id, LockVersion: adminD1.Skus[0].LockVersion, Name: "沿用档", PointsPrice: "10", Status: 1, Sort: 1},
			{Id: adminD1.Skus[1].Id, LockVersion: adminD1.Skus[1].LockVersion, Name: "专属档", PointsPrice: "20", Status: 1, Sort: 2, CoverAttachId: ""},
		},
	})
	require.NoError(t, err)

	wantURLs := map[string]string{
		ordInherit.Order.Id: "/blade-commerce/shop/cover?id=1000",
		ordSKU.Order.Id:     "/blade-commerce/shop/cover?id=2002",
		ordEmpty.Order.Id:   "",
	}
	for id, wantURL := range wantURLs {
		myDetail, err := s.GetMyOrder(buyer, &v1.IDRequest{Id: id})
		require.NoError(t, err)
		require.Equal(t, wantURL, myDetail.Item.GetCoverUrl())
		require.Equal(t, wantURL, myDetail.Order.GetCoverUrl())

		adminOrderDetail, err := s.GetOrder(admin, &v1.IDRequest{Id: id})
		require.NoError(t, err)
		require.Equal(t, wantURL, adminOrderDetail.Item.GetCoverUrl())
		require.Equal(t, wantURL, adminOrderDetail.Order.GetCoverUrl())
	}

	myList, err := s.ListMyOrders(buyer, &v1.OrderListRequest{Current: 1, Size: 20})
	require.NoError(t, err)
	for _, rec := range myList.Records {
		if want, ok := wantURLs[rec.Id]; ok {
			require.Equal(t, want, rec.GetCoverUrl())
		}
	}
	adminList, err := s.ListOrders(admin, &v1.OrderListRequest{Current: 1, Size: 20})
	require.NoError(t, err)
	for _, rec := range adminList.Records {
		if want, ok := wantURLs[rec.Id]; ok {
			require.Equal(t, want, rec.GetCoverUrl())
		}
	}
}

// TestShopUXShelfDisplayPolicyOrthogonalCASAndPermissions 验证 AC-006~AC-007：默认 flat、参数白名单、三策略正交 CAS（48205）、买家策略透出与权限隔离。
func TestShopUXShelfDisplayPolicyOrthogonalCASAndPermissions(t *testing.T) {
	s := service(t, sqliteDB(t))
	admin, buyer := actor(7), actor(8)

	// 1. 缺省策略回退（未落库）：管理端与买家端默认均为 flat。
	initAdmin, err := s.GetShopPolicy(admin, &v1.Empty{})
	require.NoError(t, err)
	require.Equal(t, "0", initAdmin.LockVersion)
	require.Equal(t, catalog.ShelfDisplayFlat, initAdmin.GetShelfDisplayMode())

	initBuyer, err := s.GetBuyerShopPolicy(buyer, &v1.Empty{})
	require.NoError(t, err)
	require.Equal(t, catalog.ShelfDisplayFlat, initBuyer.GetShelfDisplayMode())
	require.Empty(t, initBuyer.LockVersion)
	require.Empty(t, initBuyer.DefaultExchangeNotice)

	// 2. 参数白名单与首次建行版本号冲突。
	_, err = s.SaveShopShelfDisplayPolicy(admin, nil)
	wantCode(t, err, xerr.RequestParamError)
	for _, bad := range []string{"", "FLAT", "GROUPED", " flat", "grid"} {
		_, err = s.SaveShopShelfDisplayPolicy(admin, &v1.SaveShopShelfDisplayPolicyRequest{ShelfDisplayMode: bad})
		wantCode(t, err, xerr.RequestParamError)
	}
	_, err = s.SaveShopShelfDisplayPolicy(admin, &v1.SaveShopShelfDisplayPolicyRequest{
		ShelfDisplayMode: catalog.ShelfDisplayGrouped, LockVersion: "1",
	})
	wantCode(t, err, xerr.CommerceConflict)

	// 3. 权限隔离。
	origPolicy := s.policy
	s.policy = selectivePolicy{scope: database.DataScope{Type: database.DataScopeAll}, denied: map[string]bool{v1.PermissionSettingsEdit: true}}
	_, err = s.SaveShopShelfDisplayPolicy(admin, &v1.SaveShopShelfDisplayPolicyRequest{ShelfDisplayMode: catalog.ShelfDisplayGrouped})
	wantCode(t, err, xerr.Forbidden)
	s.policy = origPolicy

	// 4. 首次由 SaveShopShelfDisplayPolicy 建行：自动初始化默认须知="" / stock="exact" / low_stock=5。
	p1, err := s.SaveShopShelfDisplayPolicy(admin, &v1.SaveShopShelfDisplayPolicyRequest{
		ShelfDisplayMode: catalog.ShelfDisplayGrouped, LockVersion: "",
	})
	require.NoError(t, err)
	require.Equal(t, "1", p1.LockVersion)
	require.Equal(t, catalog.ShelfDisplayGrouped, p1.GetShelfDisplayMode())
	require.Equal(t, "", p1.DefaultExchangeNotice)
	require.Equal(t, catalog.StockDisplayExact, p1.StockDisplayMode)
	require.EqualValues(t, 5, p1.LowStockThreshold)

	var persisted model.ShopPolicy
	require.NoError(t, s.db.WithContext(admin).Where("tenant_id = ? AND is_deleted = 0", "shop").Take(&persisted).Error)
	require.Equal(t, catalog.ShelfDisplayGrouped, persisted.ShelfDisplayMode)
	require.Equal(t, catalog.StockDisplayExact, persisted.StockDisplayMode)
	require.EqualValues(t, 5, persisted.LowStockThreshold)
	require.Equal(t, "", persisted.DefaultExchangeNotice)

	// 买家策略立即透出 grouped 且不泄露管理字段。
	bp1, err := s.GetBuyerShopPolicy(buyer, &v1.Empty{})
	require.NoError(t, err)
	require.Equal(t, catalog.ShelfDisplayGrouped, bp1.GetShelfDisplayMode())
	require.Empty(t, bp1.LockVersion)
	require.Empty(t, bp1.DefaultExchangeNotice)

	// 已建行后空版本 / "0" / 过期版本均返回 48205。
	for _, stale := range []string{"", "0", "99"} {
		_, err = s.SaveShopShelfDisplayPolicy(admin, &v1.SaveShopShelfDisplayPolicyRequest{
			ShelfDisplayMode: catalog.ShelfDisplayFlat, LockVersion: stale,
		})
		wantCode(t, err, xerr.CommerceConflict)
	}

	// 5. 三策略正交更新互不覆盖。
	p2, err := s.SaveShopPolicy(admin, &v1.SaveShopPolicyRequest{
		DefaultExchangeNotice: "正交测试须知", LockVersion: p1.LockVersion,
	})
	require.NoError(t, err)
	require.Equal(t, "2", p2.LockVersion)
	require.Equal(t, catalog.ShelfDisplayGrouped, p2.GetShelfDisplayMode())

	p3, err := s.SaveShopStockDisplayPolicy(admin, &v1.SaveShopStockDisplayPolicyRequest{
		StockDisplayMode: catalog.StockDisplayLevel, LowStockThreshold: 8, LockVersion: p2.LockVersion,
	})
	require.NoError(t, err)
	require.Equal(t, "3", p3.LockVersion)
	require.Equal(t, "正交测试须知", p3.DefaultExchangeNotice)
	require.Equal(t, catalog.ShelfDisplayGrouped, p3.GetShelfDisplayMode())

	// 使用过期版本 v2 保存货架策略返回 48205。
	_, err = s.SaveShopShelfDisplayPolicy(admin, &v1.SaveShopShelfDisplayPolicyRequest{
		ShelfDisplayMode: catalog.ShelfDisplayFlat, LockVersion: p2.LockVersion,
	})
	wantCode(t, err, xerr.CommerceConflict)

	// 使用最新 v3 切回 flat，保留须知与库存策略。
	p4, err := s.SaveShopShelfDisplayPolicy(admin, &v1.SaveShopShelfDisplayPolicyRequest{
		ShelfDisplayMode: catalog.ShelfDisplayFlat, LockVersion: p3.LockVersion,
	})
	require.NoError(t, err)
	require.Equal(t, "4", p4.LockVersion)
	require.Equal(t, catalog.ShelfDisplayFlat, p4.GetShelfDisplayMode())
	require.Equal(t, "正交测试须知", p4.DefaultExchangeNotice)
	require.Equal(t, catalog.StockDisplayLevel, p4.StockDisplayMode)
	require.EqualValues(t, 8, p4.LowStockThreshold)

	bp4, err := s.GetBuyerShopPolicy(buyer, &v1.Empty{})
	require.NoError(t, err)
	require.Equal(t, catalog.ShelfDisplayFlat, bp4.GetShelfDisplayMode())

	// 6. 验证首次由 SaveShopPolicy 或 SaveShopStockDisplayPolicy 建行时，数据库均默认写入 shelf_display_mode = "flat"。
	t.Run("OtherPolicyFirstInitWritesFlat", func(t *testing.T) {
		freshNotice := service(t, sqliteDB(t))
		n1, err := freshNotice.SaveShopPolicy(admin, &v1.SaveShopPolicyRequest{DefaultExchangeNotice: "仅建须知", LockVersion: "0"})
		require.NoError(t, err)
		require.Equal(t, catalog.ShelfDisplayFlat, n1.GetShelfDisplayMode())
		var row1 model.ShopPolicy
		require.NoError(t, freshNotice.db.WithContext(admin).Where("tenant_id = ? AND is_deleted = 0", "shop").Take(&row1).Error)
		require.Equal(t, catalog.ShelfDisplayFlat, row1.ShelfDisplayMode)

		freshStock := service(t, sqliteDB(t))
		st1, err := freshStock.SaveShopStockDisplayPolicy(admin, &v1.SaveShopStockDisplayPolicyRequest{
			StockDisplayMode: catalog.StockDisplayLevel, LowStockThreshold: 3, LockVersion: "0",
		})
		require.NoError(t, err)
		require.Equal(t, catalog.ShelfDisplayFlat, st1.GetShelfDisplayMode())
		var row2 model.ShopPolicy
		require.NoError(t, freshStock.db.WithContext(admin).Where("tenant_id = ? AND is_deleted = 0", "shop").Take(&row2).Error)
		require.Equal(t, catalog.ShelfDisplayFlat, row2.ShelfDisplayMode)
	})
}
