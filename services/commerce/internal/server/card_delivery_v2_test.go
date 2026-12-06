package server

import (
	"testing"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/stretchr/testify/require"
)

func TestSKUDeliveryInheritanceCardFormatAndImmutableOrderSnapshot(t *testing.T) {
	s := service(t, sqliteDB(t))
	admin, buyer := actor(7), actor(8)

	policy, err := s.GetShopPolicy(admin, &v1.Empty{})
	require.NoError(t, err)
	_, err = s.SaveShopPolicy(admin, &v1.SaveShopPolicyRequest{
		DefaultExchangeNotice: "租户默认须知",
		LockVersion:           policy.LockVersion,
	})
	require.NoError(t, err)

	cat, err := s.SaveCategory(admin, &v1.SaveCategoryRequest{Name: "多区发卡", Status: 1})
	require.NoError(t, err)
	fund(t, s, 8, "500", "v2_snapshot_fund_01")

	spuFormat := &v1.CardFormat{
		Mode:      "structured",
		Delimiter: "----",
		Fields: []*v1.CardFormatField{
			{Label: "账号", Required: true, Sensitive: false},
			{Label: "密码", Required: true, Sensitive: true},
		},
	}
	sku1Format := &v1.CardFormat{
		Mode:      "structured",
		Delimiter: "|",
		Fields: []*v1.CardFormatField{
			{Label: "卡号", Required: true, Sensitive: false},
			{Label: "PIN", Required: true, Sensitive: true},
			{Label: "备注", Required: false, Sensitive: false},
		},
	}

	// 1. 非 CARD 商品禁止配置 card_format 或 SKU redeem_url/usage_button_text/card_format
	_, err = s.SaveProduct(admin, &v1.SaveProductRequest{
		CategoryId:   cat.Id,
		Code:         "file_bad_fmt",
		Name:         "文件商品",
		DeliveryType: model.DeliveryFile,
		CardFormat:   spuFormat,
	})
	wantCode(t, err, xerr.RequestParamError)

	fileProd, err := s.SaveProduct(admin, &v1.SaveProductRequest{
		CategoryId:   cat.Id,
		Code:         "file_ok",
		Name:         "文件商品",
		DeliveryType: model.DeliveryFile,
	})
	require.NoError(t, err)
	for _, badSKU := range []*v1.SaveSKURequest{
		{ProductId: fileProd.Id, Code: "f1", Name: "f1", PointsPrice: "10", Status: 1, RedeemUrl: "https://example.com"},
		{ProductId: fileProd.Id, Code: "f2", Name: "f2", PointsPrice: "10", Status: 1, UsageButtonText: "btn"},
		{ProductId: fileProd.Id, Code: "f3", Name: "f3", PointsPrice: "10", Status: 1, CardFormatMode: "custom", CardFormat: &v1.CardFormat{Mode: "plain"}},
	} {
		_, err = s.SaveSKU(admin, badSKU)
		wantCode(t, err, xerr.RequestParamError)
	}

	// 2. 创建 CARD 多规格商品：SKU1 独立覆写，SKU2 全继承 SPU
	created, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId:      cat.Id,
		Code:            "card_v2_multi",
		Name:            "多区充值卡",
		DeliveryType:    model.DeliveryCard,
		UsageButtonText: "去官网",
		RedeemUrl:       "https://spu.example.com/a",
		UsageGuide:      "商品步骤A",
		NoticeMode:      "prepend",
		ExchangeNotice:  "商品须知A",
		Refundable:      true,
		CardFormat:      spuFormat,
		Publish:         true,
		Skus: []*v1.OneStopSKUInput{
			{
				Code:            "sku_custom",
				Name:            "美区独立",
				PointsPrice:     "20",
				Status:          1,
				Sort:            1,
				UsageButtonText: "前往美区官网",
				RedeemUrl:       "https://us.example.com/redeem",
				UsageGuideMode:  "custom",
				UsageGuide:      "美区步骤1\n美区步骤2",
				NoticeMode:      "prepend",
				ExchangeNotice:  "仅限美区账号",
				CardFormatMode:  "custom",
				CardFormat:      sku1Format,
				InitialCards:    []string{"US001|PIN001|note1"},
			},
			{
				Code:           "sku_inherit",
				Name:           "港区继承",
				PointsPrice:    "15",
				Status:         1,
				Sort:           2,
				UsageGuideMode: "inherit",
				NoticeMode:     "inherit",
				CardFormatMode: "inherit",
				InitialCards:   []string{"hkacc----hkpass"},
			},
		},
	})
	require.NoError(t, err)

	// 校验非法 SKU URL / Format 拒绝
	_, err = s.SaveSKU(admin, &v1.SaveSKURequest{
		ProductId:   created.Id,
		Code:        "bad_sku_url",
		Name:        "坏地址",
		PointsPrice: "10",
		Status:      1,
		RedeemUrl:   "javascript:alert(1)",
	})
	wantCode(t, err, xerr.RequestParamError)

	// 3. 验证 GetProduct / GetShopProduct / ListShopProducts / ListSKUs 均正确计算 effective_*
	buyerDetail, err := s.GetShopProduct(buyer, &v1.IDRequest{Id: created.Id})
	require.NoError(t, err)
	require.Equal(t, "structured", buyerDetail.Product.CardFormat.GetMode())
	require.Len(t, buyerDetail.Skus, 2)

	skuCustom := buyerDetail.Skus[0]
	skuInherit := buyerDetail.Skus[1]
	require.Equal(t, "前往美区官网", skuCustom.EffectiveUsageButtonText)
	require.Equal(t, "https://us.example.com/redeem", skuCustom.EffectiveRedeemUrl)
	require.Equal(t, "美区步骤1\n美区步骤2", skuCustom.EffectiveUsageGuide)
	require.Equal(t, "仅限美区账号\n商品须知A\n\n租户默认须知", skuCustom.EffectiveExchangeNotice)
	require.Equal(t, "|", skuCustom.EffectiveCardFormat.GetDelimiter())
	require.Len(t, skuCustom.EffectiveCardFormat.GetFields(), 3)

	require.Equal(t, "去官网", skuInherit.EffectiveUsageButtonText)
	require.Equal(t, "https://spu.example.com/a", skuInherit.EffectiveRedeemUrl)
	require.Equal(t, "商品步骤A", skuInherit.EffectiveUsageGuide)
	require.Equal(t, "商品须知A\n\n租户默认须知", skuInherit.EffectiveExchangeNotice)
	require.Equal(t, "----", skuInherit.EffectiveCardFormat.GetDelimiter())
	require.Len(t, skuInherit.EffectiveCardFormat.GetFields(), 2)

	shopList, err := s.ListShopProducts(buyer, &v1.ProductListRequest{Current: 1, Size: 20})
	require.NoError(t, err)
	require.Len(t, shopList.Records, 1)
	require.Equal(t, "https://us.example.com/redeem", shopList.Records[0].Skus[0].EffectiveRedeemUrl)
	require.Equal(t, "https://spu.example.com/a", shopList.Records[0].Skus[1].EffectiveRedeemUrl)

	adminSKUs, err := s.ListSKUs(admin, &v1.IDRequest{Id: created.Id})
	require.NoError(t, err)
	require.Len(t, adminSKUs.Records, 2)
	require.Equal(t, "前往美区官网", adminSKUs.Records[0].EffectiveUsageButtonText)

	// 4. 修改商品默认地址为 A2：SKU2 立即变为 A2，SKU1 保持独立值
	_, err = s.SaveProduct(admin, &v1.SaveProductRequest{
		Id:              created.Id,
		LockVersion:     created.LockVersion,
		CategoryId:      cat.Id,
		Code:            "card_v2_multi",
		Name:            "多区充值卡",
		DeliveryType:    model.DeliveryCard,
		UsageButtonText: "去官网",
		RedeemUrl:       "https://spu.example.com/a2",
		UsageGuide:      "商品步骤A",
		NoticeMode:      "prepend",
		ExchangeNotice:  "商品须知A",
		Refundable:      true,
		CardFormat:      spuFormat,
	})
	require.NoError(t, err)

	afterProdEdit, err := s.GetShopProduct(buyer, &v1.IDRequest{Id: created.Id})
	require.NoError(t, err)
	require.Equal(t, "https://us.example.com/redeem", afterProdEdit.Skus[0].EffectiveRedeemUrl)
	require.Equal(t, "https://spu.example.com/a2", afterProdEdit.Skus[1].EffectiveRedeemUrl)

	// 5. DuplicateProduct 完整复制商品格式与各 SKU 一对一交付配置
	dupRes, err := s.DuplicateProduct(admin, &v1.DuplicateProductRequest{
		Id:          created.Id,
		LockVersion: afterProdEdit.Product.LockVersion,
	})
	require.NoError(t, err)
	dupDetail, err := s.GetProduct(admin, &v1.IDRequest{Id: dupRes.Id})
	require.NoError(t, err)
	require.True(t, dupDetail.Product.Refundable)
	require.Equal(t, "----", dupDetail.Product.CardFormat.GetDelimiter())
	require.Len(t, dupDetail.Skus, 2)
	require.Equal(t, "前往美区官网", dupDetail.Skus[0].UsageButtonText)
	require.Equal(t, "https://us.example.com/redeem", dupDetail.Skus[0].RedeemUrl)
	require.Equal(t, "custom", dupDetail.Skus[0].UsageGuideMode)
	require.Equal(t, "美区步骤1\n美区步骤2", dupDetail.Skus[0].UsageGuide)
	require.Equal(t, "prepend", dupDetail.Skus[0].NoticeMode)
	require.Equal(t, "仅限美区账号", dupDetail.Skus[0].ExchangeNotice)
	require.Equal(t, "custom", dupDetail.Skus[0].CardFormatMode)
	require.Equal(t, "|", dupDetail.Skus[0].CardFormat.GetDelimiter())
	require.Equal(t, "inherit", dupDetail.Skus[1].CardFormatMode)
	require.Equal(t, "----", dupDetail.Skus[1].EffectiveCardFormat.GetDelimiter())

	// 6. 下单成交快照固化 + 后续修改 SPU/SKU 不影响历史订单与取货
	ord, err := s.Redeem(buyer, &v1.RedeemRequest{
		SkuId:            afterProdEdit.Skus[0].Id,
		Quantity:         1,
		SaleRevision:     afterProdEdit.Skus[0].SaleRevision,
		SettlementMethod: model.AssetPoints,
		RequestId:        "redeem_v2_snapshot_01",
	})
	require.NoError(t, err)
	require.Equal(t, "前往美区官网", ord.Item.UsageButtonText)
	require.Equal(t, "https://us.example.com/redeem", ord.Item.RedeemUrl)
	require.Equal(t, "美区步骤1\n美区步骤2", ord.Item.UsageGuide)
	require.Equal(t, "仅限美区账号\n商品须知A\n\n租户默认须知", ord.Item.ExchangeNotice)
	require.True(t, ord.Item.Refundable)
	require.Equal(t, "structured", ord.Item.CardFormat.GetMode())
	require.Equal(t, "|", ord.Item.CardFormat.GetDelimiter())
	require.Len(t, ord.Item.CardFormat.GetFields(), 3)

	// 修改 SKU1 与 SPU 配置（切换为 plain + 新 URL + 新须知 + refundable=false）
	_, err = s.SaveSKU(admin, &v1.SaveSKURequest{
		Id:              afterProdEdit.Skus[0].Id,
		ProductId:       created.Id,
		Code:            afterProdEdit.Skus[0].Code,
		Name:            afterProdEdit.Skus[0].Name,
		PointsPrice:     "99",
		Status:          1,
		Sort:            1,
		LockVersion:     afterProdEdit.Skus[0].LockVersion,
		UsageButtonText: "新按钮",
		RedeemUrl:       "https://changed.example.com",
		UsageGuideMode:  "custom",
		UsageGuide:      "新步骤",
		NoticeMode:      "override",
		ExchangeNotice:  "新须知",
		CardFormatMode:  "custom",
		CardFormat:      &v1.CardFormat{Mode: "plain"},
	})
	require.NoError(t, err)
	_, err = s.SaveProduct(admin, &v1.SaveProductRequest{
		Id:           created.Id,
		LockVersion:  afterProdEdit.Product.LockVersion,
		CategoryId:   cat.Id,
		Code:         "card_v2_multi",
		Name:         "已改名商品",
		DeliveryType: model.DeliveryCard,
		Refundable:   false,
		CardFormat:   &v1.CardFormat{Mode: "plain"},
	})
	require.NoError(t, err)

	// 重查历史订单与取货，必须严格保留下单瞬间快照
	myOrd, err := s.GetMyOrder(buyer, &v1.IDRequest{Id: ord.Order.Id})
	require.NoError(t, err)
	require.Equal(t, "多区充值卡", myOrd.Item.ProductName)
	require.Equal(t, "前往美区官网", myOrd.Item.UsageButtonText)
	require.Equal(t, "https://us.example.com/redeem", myOrd.Item.RedeemUrl)
	require.Equal(t, "美区步骤1\n美区步骤2", myOrd.Item.UsageGuide)
	require.Equal(t, "仅限美区账号\n商品须知A\n\n租户默认须知", myOrd.Item.ExchangeNotice)
	require.True(t, myOrd.Item.Refundable)
	require.Equal(t, "structured", myOrd.Item.CardFormat.GetMode())
	require.Equal(t, "|", myOrd.Item.CardFormat.GetDelimiter())
	require.Len(t, myOrd.Item.CardFormat.GetFields(), 3)

	delivery, err := s.GetMyDelivery(buyer, &v1.IDRequest{Id: ord.Order.Id})
	require.NoError(t, err)
	require.Len(t, delivery.Records, 1)
	require.Equal(t, "US001|PIN001|note1", delivery.Records[0].CardContent)
}
