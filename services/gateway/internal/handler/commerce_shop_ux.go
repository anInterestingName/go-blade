// Package handler 桥接商城上货和兑换须知接口。
package handler

import (
	"context"
	"net/http"
	"strings"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/services/gateway/internal/svc"
	"google.golang.org/grpc"
)

type commerceOneStopSKURequest struct {
	ID                   commerceID                 `json:"id"`
	LockVersion          string                     `json:"lock_version"`
	Code                 string                     `json:"code"`
	Name                 string                     `json:"name"`
	PointsPrice          string                     `json:"points_price"`
	Status               int32                      `json:"status"`
	Sort                 int32                      `json:"sort"`
	ProviderCode         string                     `json:"provider_code"`
	EntitlementVersionID string                     `json:"entitlement_version_id"`
	AttachID             commerceID                 `json:"attach_id"`
	InitialCards         []string                   `json:"initial_cards"`
	UsageButtonText      string                     `json:"usage_button_text"`
	RedeemURL            string                     `json:"redeem_url"`
	UsageGuideMode       string                     `json:"usage_guide_mode"`
	UsageGuide           string                     `json:"usage_guide"`
	NoticeMode           string                     `json:"notice_mode"`
	ExchangeNotice       string                     `json:"exchange_notice"`
	CardFormatMode       string                     `json:"card_format_mode"`
	CardFormat           *commerceCardFormatRequest `json:"card_format"`
	CoverAttachID        string                     `json:"cover_attach_id"`
}

// UnmarshalJSON 对一站式多规格元素执行严格 JSON 校验。
func (r *commerceOneStopSKURequest) UnmarshalJSON(raw []byte) error {
	type alias commerceOneStopSKURequest
	return unmarshalStrictStruct(raw, (*alias)(r))
}

type commerceSaveOneStopRequest struct {
	commerceSaveProductRequest
	PointsPrice          string                      `json:"points_price"`           // PointsPrice 是单规格模式下的正整数积分字符串。
	ProviderCode         string                      `json:"provider_code"`          // ProviderCode 是服务交付方标识。
	EntitlementVersionID string                      `json:"entitlement_version_id"` // EntitlementVersionID 是提供方权益版本。
	AttachID             commerceID                  `json:"attach_id"`              // AttachID 是待托管的私有资料附件 ID。
	InitialCards         []string                    `json:"initial_cards"`          // InitialCards 是敏感的首批卡密。
	Publish              bool                        `json:"publish"`                // Publish 控制是否直接上架。
	SKUs                 []commerceOneStopSKURequest `json:"skus"`                   // SKUs 是多规格模式下的规格列表。
	SKUName              string                      `json:"sku_name"`               // SKUName 是单规格兼容模式下可选的默认规格名称。
	RemovedSKUs          []commerceDeleteRequest     `json:"removed_skus"`           // RemovedSKUs 是多规格模式下待逻辑删除的规格列表。
}

func commerceOneStopRPC(ctx context.Context, r *commerceSaveOneStopRequest) (*v1.SaveProductOneStopRequest, error) {
	p, err := r.commerceSaveProductRequest.rpc(ctx)
	if err != nil {
		return nil, err
	}
	out := &v1.SaveProductOneStopRequest{
		Id: p.Id, CategoryId: p.CategoryId, Code: p.Code, Name: p.Name, DeliveryType: p.DeliveryType, Description: p.Description,
		CoverAttachId: p.CoverAttachId, Sort: p.Sort, LockVersion: p.LockVersion, UsageButtonText: p.UsageButtonText,
		RedeemUrl: p.RedeemUrl, UsageGuide: p.UsageGuide, Highlights: p.Highlights, NoticeMode: p.NoticeMode, ExchangeNotice: p.ExchangeNotice, Refundable: p.Refundable, CardFormat: p.CardFormat,
		PointsPrice: r.PointsPrice, ProviderCode: r.ProviderCode, EntitlementVersionId: r.EntitlementVersionID,
		AttachId: r.AttachID.raw(), InitialCards: r.InitialCards, Publish: r.Publish, SkuName: r.SKUName,
	}
	if len(r.SKUs) == 0 && len(r.RemovedSKUs) == 0 {
		if !isPositiveDecimalInt(r.PointsPrice) {
			return nil, commerceInvalid()
		}
		return out, nil
	}
	if len(r.SKUs) == 0 || len(r.SKUs) > 100 {
		return nil, commerceInvalid()
	}
	if r.PointsPrice != "" || r.ProviderCode != "" || r.EntitlementVersionID != "" || r.AttachID != 0 || len(r.InitialCards) != 0 || r.SKUName != "" {
		return nil, commerceInvalid()
	}
	out.Skus = make([]*v1.OneStopSKUInput, 0, len(r.SKUs))
	for _, item := range r.SKUs {
		if strings.TrimSpace(item.Name) == "" || !isPositiveDecimalInt(item.PointsPrice) || item.Sort < 0 {
			return nil, commerceInvalid()
		}
		if item.ID != 0 && !isPositiveDecimalInt(item.LockVersion) {
			return nil, commerceInvalid()
		}
		if item.ID == 0 && item.LockVersion != "" {
			return nil, commerceInvalid()
		}
		if item.CoverAttachID != "" && !isPositiveDecimalInt(item.CoverAttachID) {
			return nil, commerceInvalid()
		}
		out.Skus = append(out.Skus, &v1.OneStopSKUInput{
			Id:                   item.ID.raw(),
			LockVersion:          item.LockVersion,
			Code:                 item.Code,
			Name:                 item.Name,
			PointsPrice:          item.PointsPrice,
			Status:               item.Status,
			Sort:                 item.Sort,
			ProviderCode:         item.ProviderCode,
			EntitlementVersionId: item.EntitlementVersionID,
			AttachId:             item.AttachID.raw(),
			InitialCards:         item.InitialCards,
			UsageButtonText:      item.UsageButtonText,
			RedeemUrl:            item.RedeemURL,
			UsageGuideMode:       item.UsageGuideMode,
			UsageGuide:           item.UsageGuide,
			NoticeMode:           item.NoticeMode,
			ExchangeNotice:       item.ExchangeNotice,
			CardFormatMode:       item.CardFormatMode,
			CardFormat:           item.CardFormat.rpc(),
			CoverAttachId:        item.CoverAttachID,
		})
	}
	out.RemovedSkus = make([]*v1.DeleteRequest, 0, len(r.RemovedSKUs))
	for _, rem := range r.RemovedSKUs {
		if rem.ID <= 0 || !isPositiveDecimalInt(rem.LockVersion) {
			return nil, commerceInvalid()
		}
		out.RemovedSkus = append(out.RemovedSkus, &v1.DeleteRequest{
			Id:          rem.ID.raw(),
			LockVersion: rem.LockVersion,
		})
	}
	return out, nil
}

type commercePolicyVO struct {
	DefaultExchangeNotice string `json:"default_exchange_notice"`   // DefaultExchangeNotice 是租户配置的正文。
	LockVersion           string `json:"lock_version"`              // LockVersion 是租户配置版本。
	EffectiveNotice       string `json:"effective_exchange_notice"` // EffectiveNotice 是买家可见正文。
	StockDisplayMode      string `json:"stock_display_mode"`        // StockDisplayMode 是买家端卡密库存展示模式。
	LowStockThreshold     int32  `json:"low_stock_threshold"`       // LowStockThreshold 是买家端卡密低库存阈值。
	ShelfDisplayMode      string `json:"shelf_display_mode"`        // ShelfDisplayMode 是买家端货架展示模式。
}

func commercePolicyView(r *v1.ShopPolicy) any {
	return commercePolicyVO{
		DefaultExchangeNotice: r.GetDefaultExchangeNotice(),
		LockVersion:           r.GetLockVersion(),
		EffectiveNotice:       r.GetEffectiveExchangeNotice(),
		StockDisplayMode:      r.GetStockDisplayMode(),
		LowStockThreshold:     r.GetLowStockThreshold(),
		ShelfDisplayMode:      r.GetShelfDisplayMode(),
	}
}

func commerceBuyerPolicyView(r *v1.ShopPolicy) any {
	return map[string]any{
		"effective_exchange_notice": r.GetEffectiveExchangeNotice(),
		"stock_display_mode":        r.GetStockDisplayMode(),
		"low_stock_threshold":       r.GetLowStockThreshold(),
		"shelf_display_mode":        r.GetShelfDisplayMode(),
	}
}

func handleSaveProductOneStop(s *svc.ServiceContext) http.HandlerFunc {
	return HandleJSONToGRPC(func() any { return s.CommerceClient }, "商城服务暂不可用", commerceOneStopRPC, commerceCall(func(ctx context.Context, r *v1.SaveProductOneStopRequest, _ ...grpc.CallOption) (*v1.MutationResult, error) {
		return s.CommerceClient.SaveProductOneStop(ctx, r, rpc.WithoutRetry())
	}), commerceMutationResultView)
}
