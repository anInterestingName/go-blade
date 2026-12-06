package catalog

import (
	"strings"
	"testing"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/stretchr/testify/require"
)

func TestCardFormatSpecValidationAndJSON(t *testing.T) {
	// 1. plain 模式校验与序列化
	for _, spec := range []CardFormatSpec{
		{},
		{Mode: model.CardFormatPlain},
	} {
		norm, err := spec.NormalizeAndValidate()
		require.NoError(t, err)
		require.Equal(t, model.CardFormatPlain, norm.Mode)
		raw, err := MarshalCardFormatJSON(norm)
		require.NoError(t, err)
		require.Empty(t, raw)
		parsed, err := ParseCardFormatJSON(raw)
		require.NoError(t, err)
		require.Equal(t, model.CardFormatPlain, parsed.Mode)
		require.Equal(t, model.CardFormatPlain, parsed.ToProto().GetMode())
	}

	parsedExplicitPlain, err := ParseCardFormatJSON(`{"mode":"plain"}`)
	require.NoError(t, err)
	require.Equal(t, model.CardFormatPlain, parsedExplicitPlain.Mode)

	// 2. structured 模式合法round-trip（含裁剪标签、边界2~8字段、1~16字节分隔符）
	spec := CardFormatSpec{
		Mode:      model.CardFormatStructured,
		Delimiter: "----",
		Fields: []CardFormatFieldSpec{
			{Label: " 账号 ", Required: true, Sensitive: false},
			{Label: "密码", Required: true, Sensitive: true},
			{Label: "2FA密钥", Required: false, Sensitive: true},
		},
	}
	raw, err := MarshalCardFormatJSON(spec)
	require.NoError(t, err)
	require.NotEmpty(t, raw)

	parsed, err := ParseCardFormatJSON(raw)
	require.NoError(t, err)
	require.Equal(t, model.CardFormatStructured, parsed.Mode)
	require.Equal(t, "----", parsed.Delimiter)
	require.Len(t, parsed.Fields, 3)
	require.Equal(t, "账号", parsed.Fields[0].Label)
	require.True(t, parsed.Fields[1].Sensitive)
	require.False(t, parsed.Fields[2].Required)

	// 最大 8 字段与 16 字节分隔符边界
	eightFields := make([]CardFormatFieldSpec, 8)
	for i := range eightFields {
		eightFields[i] = CardFormatFieldSpec{Label: strings.Repeat("字", 31) + string(rune('A'+i)), Required: i == 0}
	}
	require.NoError(t, (CardFormatSpec{
		Mode:      model.CardFormatStructured,
		Delimiter: strings.Repeat("|", 16),
		Fields:    eightFields,
	}).Validate())

	// 3. 非法配置拒绝
	invalidCases := []CardFormatSpec{
		{Mode: "csv"},
		{Mode: model.CardFormatPlain, Delimiter: "----"},
		{Mode: model.CardFormatPlain, Fields: []CardFormatFieldSpec{{Label: "A", Required: true}}},
		{Mode: model.CardFormatStructured, Delimiter: "", Fields: []CardFormatFieldSpec{{Label: "A", Required: true}, {Label: "B", Required: true}}},
		{Mode: model.CardFormatStructured, Delimiter: "   ", Fields: []CardFormatFieldSpec{{Label: "A", Required: true}, {Label: "B", Required: true}}},
		{Mode: model.CardFormatStructured, Delimiter: "-\n-", Fields: []CardFormatFieldSpec{{Label: "A", Required: true}, {Label: "B", Required: true}}},
		{Mode: model.CardFormatStructured, Delimiter: strings.Repeat("-", 17), Fields: []CardFormatFieldSpec{{Label: "A", Required: true}, {Label: "B", Required: true}}},
		{Mode: model.CardFormatStructured, Delimiter: "--", Fields: []CardFormatFieldSpec{{Label: "A", Required: true}}},
		{Mode: model.CardFormatStructured, Delimiter: "--", Fields: append(eightFields, CardFormatFieldSpec{Label: "第9", Required: false})},
		{Mode: model.CardFormatStructured, Delimiter: "--", Fields: []CardFormatFieldSpec{{Label: " ", Required: true}, {Label: "B", Required: true}}},
		{Mode: model.CardFormatStructured, Delimiter: "--", Fields: []CardFormatFieldSpec{{Label: "A\tB", Required: true}, {Label: "B", Required: true}}},
		{Mode: model.CardFormatStructured, Delimiter: "--", Fields: []CardFormatFieldSpec{{Label: strings.Repeat("长", 33), Required: true}, {Label: "B", Required: true}}},
		{Mode: model.CardFormatStructured, Delimiter: "--", Fields: []CardFormatFieldSpec{{Label: "账号", Required: true}, {Label: " 账号 ", Required: false}}},
		{Mode: model.CardFormatStructured, Delimiter: "--", Fields: []CardFormatFieldSpec{{Label: "账号", Required: false}, {Label: "密码", Required: false}}},
	}
	for i, bad := range invalidCases {
		require.Error(t, bad.Validate(), "case %d should be invalid", i)
	}
	_, err = ParseCardFormatJSON("{bad-json")
	require.Error(t, err)
	_, err = CardFormatFromProto(&v1.CardFormat{Mode: model.CardFormatStructured, Fields: []*v1.CardFormatField{nil, {Label: "A", Required: true}}})
	require.Error(t, err)

	// 4. 分段行校验
	ok, reason := ValidateCardLine("user1----pass1----totp", parsed)
	require.True(t, ok)
	require.Empty(t, reason)

	ok, reason = ValidateCardLine("user1----pass1", parsed)
	require.True(t, ok)
	require.Empty(t, reason)

	for _, badLine := range []string{
		"only-one-part",
		"user1----   ----totp",
		"a----b----c----d",
	} {
		ok, reason = ValidateCardLine(badLine, parsed)
		require.False(t, ok, badLine)
		require.Equal(t, "FORMAT_MISMATCH", reason)
	}
}

func TestResolveSKUDelivery(t *testing.T) {
	spuFormatJSON, err := MarshalCardFormatJSON(CardFormatSpec{
		Mode:      model.CardFormatStructured,
		Delimiter: "----",
		Fields: []CardFormatFieldSpec{
			{Label: "账号", Required: true},
			{Label: "密码", Required: true, Sensitive: true},
		},
	})
	require.NoError(t, err)
	skuFormatJSON, err := MarshalCardFormatJSON(CardFormatSpec{
		Mode:      model.CardFormatStructured,
		Delimiter: "|",
		Fields: []CardFormatFieldSpec{
			{Label: "卡号", Required: true},
			{Label: "PIN", Required: true, Sensitive: true},
		},
	})
	require.NoError(t, err)

	product := model.Product{
		DeliveryType:    model.DeliveryCard,
		UsageButtonText: " 商品默认按钮 ",
		RedeemURL:       " https://spu.example.com/redeem ",
		UsageGuide:      "商品步骤1\r\n商品步骤2",
		NoticeMode:      "prepend",
		ExchangeNotice:  "商品提示",
		Refundable:      true,
		CardFormatJSON:  spuFormatJSON,
	}

	// 1. 全继承 SKU
	inheritSKU := model.SKU{
		UsageGuideMode: model.SKUUsageGuideInherit,
		NoticeMode:     model.SKUNoticeInherit,
		CardFormatMode: model.SKUCardFormatInherit,
	}
	resInherit, err := ResolveSKUDelivery(product, inheritSKU, "租户默认须知")
	require.NoError(t, err)
	require.Equal(t, "商品默认按钮", resInherit.UsageButtonText)
	require.Equal(t, "https://spu.example.com/redeem", resInherit.RedeemURL)
	require.Equal(t, "商品步骤1\n商品步骤2", resInherit.UsageGuide)
	require.Equal(t, "商品提示\n\n租户默认须知", resInherit.ExchangeNotice)
	require.Equal(t, spuFormatJSON, resInherit.CardFormatJSON)
	require.Equal(t, "----", resInherit.CardFormat.Delimiter)
	require.True(t, resInherit.Refundable)

	// 2. SKU 覆盖 + prepend 须知 + 独立格式
	customSKU := model.SKU{
		UsageButtonText: " 规格按钮 ",
		RedeemURL:       " https://sku.example.com/{code} ",
		UsageGuideMode:  model.SKUUsageGuideCustom,
		UsageGuide:      "规格步骤A\r\n规格步骤B",
		NoticeMode:      model.SKUNoticePrepend,
		ExchangeNotice:  "规格前置提示",
		CardFormatMode:  model.SKUCardFormatCustom,
		CardFormatJSON:  skuFormatJSON,
	}
	resCustom, err := ResolveSKUDelivery(product, customSKU, "租户默认须知")
	require.NoError(t, err)
	require.Equal(t, "规格按钮", resCustom.UsageButtonText)
	require.Equal(t, "https://sku.example.com/{code}", resCustom.RedeemURL)
	require.Equal(t, "规格步骤A\n规格步骤B", resCustom.UsageGuide)
	require.Equal(t, "规格前置提示\n商品提示\n\n租户默认须知", resCustom.ExchangeNotice)
	require.Equal(t, skuFormatJSON, resCustom.CardFormatJSON)
	require.Equal(t, "|", resCustom.CardFormat.Delimiter)
	require.True(t, resCustom.Refundable)

	// 3. SKU override 须知 + custom plain 覆盖 SPU structured
	overridePlainSKU := model.SKU{
		NoticeMode:     model.SKUNoticeOverride,
		ExchangeNotice: "仅规格须知",
		CardFormatMode: model.SKUCardFormatCustom,
		CardFormatJSON: "",
	}
	resOverride, err := ResolveSKUDelivery(product, overridePlainSKU, "租户默认须知")
	require.NoError(t, err)
	require.Equal(t, "仅规格须知", resOverride.ExchangeNotice)
	require.Equal(t, model.CardFormatPlain, resOverride.CardFormat.Mode)
	require.Empty(t, resOverride.CardFormatJSON)

	// 4. 非 CARD 商品不透出按钮、兑换地址和格式模板，但保留使用说明、须知及 refundable
	fileProduct := model.Product{
		DeliveryType: model.DeliveryFile,
		UsageGuide:   "下载说明",
		NoticeMode:   "default",
		Refundable:   false,
	}
	resFile, err := ResolveSKUDelivery(fileProduct, customSKU, "租户默认须知")
	require.NoError(t, err)
	require.Empty(t, resFile.UsageButtonText)
	require.Empty(t, resFile.RedeemURL)
	require.Equal(t, "规格步骤A\n规格步骤B", resFile.UsageGuide)
	require.Equal(t, "规格前置提示\n租户默认须知", resFile.ExchangeNotice)
	require.Equal(t, model.CardFormatPlain, resFile.CardFormat.Mode)
	require.Empty(t, resFile.CardFormatJSON)
	require.False(t, resFile.Refundable)
}
