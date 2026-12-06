// Package catalog 实现卡密格式模板校验、序列化及 SPU/SKU 一对一交付继承合并。
package catalog

import (
	"context"
	"encoding/json"
	"strings"
	"unicode"
	"unicode/utf8"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
)

const (
	// MaxCardFormatDelimiterBytes 是结构化卡密分隔符的最大 UTF-8 字节长度。
	MaxCardFormatDelimiterBytes = 16
	// MinCardFormatFields 是结构化卡密的最少字段数。
	MinCardFormatFields = 2
	// MaxCardFormatFields 是结构化卡密的最多字段数。
	MaxCardFormatFields = 8
	// MaxCardFormatLabelRunes 是结构化卡密字段标签的最大字符数。
	MaxCardFormatLabelRunes = 32
)

// CardFormatFieldSpec 定义结构化卡密的单个分段字段。
type CardFormatFieldSpec struct {
	Label     string `json:"label"`
	Required  bool   `json:"required"`
	Sensitive bool   `json:"sensitive"`
}

// CardFormatSpec 定义卡密交付格式模板。
type CardFormatSpec struct {
	Mode      string                `json:"mode"`
	Delimiter string                `json:"delimiter,omitempty"`
	Fields    []CardFormatFieldSpec `json:"fields,omitempty"`
}

// ResolvedSKUDelivery 表示 SKU 经商品默认值与租户策略合并后的最终生效交付配置。
type ResolvedSKUDelivery struct {
	UsageButtonText string
	RedeemURL       string
	UsageGuide      string
	ExchangeNotice  string
	CardFormat      CardFormatSpec
	CardFormatJSON  string
	Refundable      bool
}

// NormalizeAndValidate 规范化并校验 CardFormatSpec；plain 模式返回无分隔符与字段的标准对象。
func (s CardFormatSpec) NormalizeAndValidate() (CardFormatSpec, error) {
	switch s.Mode {
	case "", model.CardFormatPlain:
		if s.Delimiter != "" || len(s.Fields) > 0 {
			return CardFormatSpec{}, domain.Invalid()
		}
		return CardFormatSpec{Mode: model.CardFormatPlain}, nil
	case model.CardFormatStructured:
		if !utf8.ValidString(s.Delimiter) ||
			strings.IndexFunc(s.Delimiter, unicode.IsControl) >= 0 ||
			strings.TrimSpace(s.Delimiter) == "" ||
			len(s.Delimiter) < 1 ||
			len(s.Delimiter) > MaxCardFormatDelimiterBytes {
			return CardFormatSpec{}, domain.Invalid()
		}
		if len(s.Fields) < MinCardFormatFields || len(s.Fields) > MaxCardFormatFields {
			return CardFormatSpec{}, domain.Invalid()
		}
		seen := make(map[string]bool, len(s.Fields))
		fields := make([]CardFormatFieldSpec, 0, len(s.Fields))
		hasRequired := false
		for _, f := range s.Fields {
			if !utf8.ValidString(f.Label) || strings.IndexFunc(f.Label, unicode.IsControl) >= 0 {
				return CardFormatSpec{}, domain.Invalid()
			}
			label := strings.TrimSpace(f.Label)
			if label == "" || utf8.RuneCountInString(label) > MaxCardFormatLabelRunes || seen[label] {
				return CardFormatSpec{}, domain.Invalid()
			}
			seen[label] = true
			if f.Required {
				hasRequired = true
			}
			fields = append(fields, CardFormatFieldSpec{
				Label:     label,
				Required:  f.Required,
				Sensitive: f.Sensitive,
			})
		}
		if !hasRequired {
			return CardFormatSpec{}, domain.Invalid()
		}
		return CardFormatSpec{
			Mode:      model.CardFormatStructured,
			Delimiter: s.Delimiter,
			Fields:    fields,
		}, nil
	default:
		return CardFormatSpec{}, domain.Invalid()
	}
}

// Validate 校验 CardFormatSpec 契约合法性。
func (s CardFormatSpec) Validate() error {
	_, err := s.NormalizeAndValidate()
	return err
}

// ToProto 将内部 CardFormatSpec 转换为 Protobuf CardFormat 消息。
func (s CardFormatSpec) ToProto() *v1.CardFormat {
	if s.Mode != model.CardFormatStructured {
		return &v1.CardFormat{Mode: model.CardFormatPlain}
	}
	fields := make([]*v1.CardFormatField, 0, len(s.Fields))
	for _, f := range s.Fields {
		fields = append(fields, &v1.CardFormatField{
			Label:     f.Label,
			Required:  f.Required,
			Sensitive: f.Sensitive,
		})
	}
	return &v1.CardFormat{
		Mode:      model.CardFormatStructured,
		Delimiter: s.Delimiter,
		Fields:    fields,
	}
}

// CardFormatFromProto 将 Protobuf CardFormat 转换并校验为内部 CardFormatSpec。
func CardFormatFromProto(p *v1.CardFormat) (CardFormatSpec, error) {
	if p == nil {
		return CardFormatSpec{Mode: model.CardFormatPlain}, nil
	}
	fields := make([]CardFormatFieldSpec, 0, len(p.Fields))
	for _, f := range p.Fields {
		if f == nil {
			return CardFormatSpec{}, domain.Invalid()
		}
		fields = append(fields, CardFormatFieldSpec{
			Label:     f.Label,
			Required:  f.Required,
			Sensitive: f.Sensitive,
		})
	}
	return (CardFormatSpec{
		Mode:      p.Mode,
		Delimiter: p.Delimiter,
		Fields:    fields,
	}).NormalizeAndValidate()
}

// ParseCardFormatJSON 解析持久化 JSON；空串按单行原样 plain 返回。
func ParseCardFormatJSON(raw string) (CardFormatSpec, error) {
	if strings.TrimSpace(raw) == "" {
		return CardFormatSpec{Mode: model.CardFormatPlain}, nil
	}
	var spec CardFormatSpec
	if err := json.Unmarshal([]byte(raw), &spec); err != nil {
		return CardFormatSpec{}, domain.Invalid()
	}
	return spec.NormalizeAndValidate()
}

// MarshalCardFormatJSON 校验并序列化 CardFormatSpec；plain 模式规范序列化为空串。
func MarshalCardFormatJSON(spec CardFormatSpec) (string, error) {
	normalized, err := spec.NormalizeAndValidate()
	if err != nil {
		return "", err
	}
	if normalized.Mode == model.CardFormatPlain {
		return "", nil
	}
	data, err := json.Marshal(normalized)
	if err != nil {
		return "", err
	}
	return string(data), nil
}

// ValidateCardLine 按模板校验单条卡密文本是否符合结构化分段及必填字段要求。
func ValidateCardLine(line string, spec CardFormatSpec) (bool, string) {
	if spec.Mode != model.CardFormatStructured {
		return true, ""
	}
	normalized := strings.TrimRight(line, "\r\n")
	parts := strings.Split(normalized, spec.Delimiter)
	if len(parts) < MinCardFormatFields || len(parts) > len(spec.Fields) {
		return false, "FORMAT_MISMATCH"
	}
	for i, field := range spec.Fields {
		if field.Required && (i >= len(parts) || strings.TrimSpace(parts[i]) == "") {
			return false, "FORMAT_MISMATCH"
		}
	}
	return true, ""
}

func normalizeGuideText(raw string) string {
	return strings.TrimSpace(strings.NewReplacer("\r\n", "\n", "\r", "\n").Replace(raw))
}

func mergeSKUNotice(prodNotice, skuMode, skuNotice string) string {
	trimmedProd := strings.TrimSpace(prodNotice)
	trimmedSKU := strings.TrimSpace(strings.NewReplacer("\r\n", "\n", "\r", "\n").Replace(skuNotice))
	switch skuMode {
	case model.SKUNoticeOverride:
		return trimmedSKU
	case model.SKUNoticePrepend:
		if trimmedSKU == "" {
			return trimmedProd
		}
		if trimmedProd == "" {
			return trimmedSKU
		}
		return trimmedSKU + "\n" + trimmedProd
	default:
		return trimmedProd
	}
}

// ResolveSKUDelivery 计算单个 SKU 在商品默认配置及租户默认须知下的生效交付配置。
func ResolveSKUDelivery(product model.Product, sku model.SKU, tenantDefaultNotice string) (ResolvedSKUDelivery, error) {
	guide := normalizeGuideText(product.UsageGuide)
	if sku.UsageGuideMode == model.SKUUsageGuideCustom {
		guide = normalizeGuideText(sku.UsageGuide)
	}
	prodNotice := mergeNotice(tenantDefaultNotice, product.NoticeMode, product.ExchangeNotice)
	notice := mergeSKUNotice(prodNotice, sku.NoticeMode, sku.ExchangeNotice)

	out := ResolvedSKUDelivery{
		UsageGuide:     guide,
		ExchangeNotice: notice,
		CardFormat:     CardFormatSpec{Mode: model.CardFormatPlain},
		Refundable:     product.Refundable,
	}
	if product.DeliveryType != model.DeliveryCard {
		return out, nil
	}

	btn := strings.TrimSpace(sku.UsageButtonText)
	if btn == "" {
		btn = strings.TrimSpace(product.UsageButtonText)
	}
	redeemURL := strings.TrimSpace(sku.RedeemURL)
	if redeemURL == "" {
		redeemURL = strings.TrimSpace(product.RedeemURL)
	}
	rawFormat := product.CardFormatJSON
	if sku.CardFormatMode == model.SKUCardFormatCustom {
		rawFormat = sku.CardFormatJSON
	}
	spec, err := ParseCardFormatJSON(rawFormat)
	if err != nil {
		return ResolvedSKUDelivery{}, err
	}
	canonicalJSON, err := MarshalCardFormatJSON(spec)
	if err != nil {
		return ResolvedSKUDelivery{}, err
	}
	out.UsageButtonText = btn
	out.RedeemURL = redeemURL
	out.CardFormat = spec
	out.CardFormatJSON = canonicalJSON
	return out, nil
}

func hasNonEmptyCardFormatProto(cf *v1.CardFormat) bool {
	return cf != nil && (cf.Mode != "" || cf.Delimiter != "" || len(cf.Fields) > 0)
}

type skuDeliveryInput struct {
	usageButtonText string
	redeemURL       string
	usageGuideMode  string
	usageGuide      string
	noticeMode      string
	exchangeNotice  string
	cardFormatMode  string
	cardFormat      *v1.CardFormat
}

type validatedSKUDelivery struct {
	usageButtonText string
	redeemURL       string
	usageGuideMode  string
	usageGuide      string
	noticeMode      string
	exchangeNotice  string
	cardFormatMode  string
	cardFormatJSON  string
}

func validateSKUDeliveryFields(deliveryType string, in skuDeliveryInput) (validatedSKUDelivery, error) {
	btn, rawURL, guide, err := validateCardUsage(deliveryType, in.usageButtonText, in.redeemURL, in.usageGuide)
	if err != nil {
		return validatedSKUDelivery{}, err
	}
	out := validatedSKUDelivery{
		usageButtonText: btn,
		redeemURL:       rawURL,
	}

	switch in.usageGuideMode {
	case "", model.SKUUsageGuideInherit:
		out.usageGuideMode = model.SKUUsageGuideInherit
		out.usageGuide = ""
	case model.SKUUsageGuideCustom:
		out.usageGuideMode = model.SKUUsageGuideCustom
		out.usageGuide = guide
	default:
		return validatedSKUDelivery{}, domain.Invalid()
	}

	notice, err := noticeText(in.exchangeNotice)
	if err != nil {
		return validatedSKUDelivery{}, err
	}
	switch in.noticeMode {
	case "", model.SKUNoticeInherit:
		out.noticeMode = model.SKUNoticeInherit
		out.exchangeNotice = ""
	case model.SKUNoticePrepend, model.SKUNoticeOverride:
		out.noticeMode = in.noticeMode
		out.exchangeNotice = notice
	default:
		return validatedSKUDelivery{}, domain.Invalid()
	}

	if deliveryType != model.DeliveryCard {
		if (in.cardFormatMode != "" && in.cardFormatMode != model.SKUCardFormatInherit) ||
			hasNonEmptyCardFormatProto(in.cardFormat) {
			return validatedSKUDelivery{}, domain.Invalid()
		}
		out.cardFormatMode = model.SKUCardFormatInherit
		out.cardFormatJSON = ""
		return out, nil
	}

	switch in.cardFormatMode {
	case "", model.SKUCardFormatInherit:
		out.cardFormatMode = model.SKUCardFormatInherit
		out.cardFormatJSON = ""
	case model.SKUCardFormatCustom:
		spec, err := CardFormatFromProto(in.cardFormat)
		if err != nil {
			return validatedSKUDelivery{}, err
		}
		rawJSON, err := MarshalCardFormatJSON(spec)
		if err != nil {
			return validatedSKUDelivery{}, err
		}
		out.cardFormatMode = model.SKUCardFormatCustom
		out.cardFormatJSON = rawJSON
	default:
		return validatedSKUDelivery{}, domain.Invalid()
	}
	return out, nil
}

// ResolveSKUDeliveryWithSession 在商城会话内读取租户默认策略并解析 SKU 生效交付配置。
func ResolveSKUDeliveryWithSession(ctx context.Context, s *domain.Session, product model.Product, sku model.SKU) (ResolvedSKUDelivery, error) {
	tenantNotice := ""
	if sku.NoticeMode != model.SKUNoticeOverride && product.NoticeMode != "override" {
		policy, err := readShopPolicy(ctx, s)
		if err != nil {
			return ResolvedSKUDelivery{}, err
		}
		tenantNotice = policy.GetEffectiveExchangeNotice()
	}
	return ResolveSKUDelivery(product, sku, tenantNotice)
}
