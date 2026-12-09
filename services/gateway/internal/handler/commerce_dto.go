// Package handler 定义Commerce显式白名单请求与安全视图，不直接序列化Proto。
package handler

import (
	"context"
	"net/http"
	"strings"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/translation"
	"github.com/go-blade/services/gateway/internal/svc"
	"google.golang.org/grpc"
)

type commerceDeleteRequest struct {
	commerceStrictRequest
	// ID 对应契约字段id。
	ID commerceID `json:"id"`
	// LockVersion 对应契约字段lock_version。
	LockVersion string `json:"lock_version"`
}

// UnmarshalJSON 对删除请求及嵌套 removed_skus 元素执行严格 JSON 校验。
func (r *commerceDeleteRequest) UnmarshalJSON(raw []byte) error {
	type alias commerceDeleteRequest
	return unmarshalStrictStruct(raw, (*alias)(r))
}

func (r *commerceDeleteRequest) rpc(ctx context.Context) (*v1.DeleteRequest, error) {
	auditlog.SetOperationMetadata(ctx, r.ID.raw(), "")
	return &v1.DeleteRequest{Id: r.ID.raw(), LockVersion: r.LockVersion}, nil
}

type commerceCardFormatFieldRequest struct {
	// Label 是结构化卡密字段显示名称。
	Label string `json:"label"`
	// Required 表示该分段是否必填。
	Required bool `json:"required"`
	// Sensitive 表示买家防肩窥遮罩时是否隐藏该段。
	Sensitive bool `json:"sensitive"`
}

// UnmarshalJSON 对卡密格式字段元素执行严格 JSON 校验。
func (r *commerceCardFormatFieldRequest) UnmarshalJSON(raw []byte) error {
	type alias commerceCardFormatFieldRequest
	return unmarshalStrictStruct(raw, (*alias)(r))
}

type commerceCardFormatRequest struct {
	// Mode 表示卡密格式模式（plain 或 structured）。
	Mode string `json:"mode"`
	// Delimiter 表示结构化卡密分隔符。
	Delimiter string `json:"delimiter"`
	// Fields 表示结构化卡密分段定义列表。
	Fields []commerceCardFormatFieldRequest `json:"fields"`
}

// UnmarshalJSON 对卡密格式模板执行严格 JSON 校验。
func (r *commerceCardFormatRequest) UnmarshalJSON(raw []byte) error {
	type alias commerceCardFormatRequest
	return unmarshalStrictStruct(raw, (*alias)(r))
}

func (r *commerceCardFormatRequest) rpc() *v1.CardFormat {
	if r == nil {
		return nil
	}
	fields := make([]*v1.CardFormatField, 0, len(r.Fields))
	for _, f := range r.Fields {
		fields = append(fields, &v1.CardFormatField{
			Label:     f.Label,
			Required:  f.Required,
			Sensitive: f.Sensitive,
		})
	}
	return &v1.CardFormat{
		Mode:      r.Mode,
		Delimiter: r.Delimiter,
		Fields:    fields,
	}
}

type commerceCardFormatFieldVO struct {
	// Label 是结构化卡密字段显示名称。
	Label string `json:"label"`
	// Required 表示该分段是否必填。
	Required bool `json:"required"`
	// Sensitive 表示买家防肩窥遮罩时是否隐藏该段。
	Sensitive bool `json:"sensitive"`
}

type commerceCardFormatVO struct {
	// Mode 表示卡密格式模式（plain 或 structured）。
	Mode string `json:"mode"`
	// Delimiter 表示结构化卡密分隔符。
	Delimiter string `json:"delimiter,omitempty"`
	// Fields 表示结构化卡密分段定义列表。
	Fields []commerceCardFormatFieldVO `json:"fields,omitempty"`
}

func commerceCardFormatView(r *v1.CardFormat) *commerceCardFormatVO {
	if r == nil {
		return nil
	}
	out := &commerceCardFormatVO{
		Mode:      r.GetMode(),
		Delimiter: r.GetDelimiter(),
	}
	if len(r.GetFields()) > 0 {
		out.Fields = make([]commerceCardFormatFieldVO, 0, len(r.GetFields()))
		for _, f := range r.GetFields() {
			out.Fields = append(out.Fields, commerceCardFormatFieldVO{
				Label:     f.GetLabel(),
				Required:  f.GetRequired(),
				Sensitive: f.GetSensitive(),
			})
		}
	}
	return out
}

type commerceSaveProductRequest struct {
	commerceStrictRequest
	// ID 对应契约字段id。
	ID commerceID `json:"id"`
	// CategoryID 对应契约字段category_id。
	CategoryID commerceID `json:"category_id"`
	// Code 对应契约字段code。
	Code string `json:"code"`
	// Name 对应契约字段name。
	Name string `json:"name"`
	// DeliveryType 对应契约字段delivery_type。
	DeliveryType string `json:"delivery_type"`
	// Description 对应契约字段description。
	Description string `json:"description"`
	// CoverAttachID 对应契约字段cover_attach_id。
	CoverAttachID commerceID `json:"cover_attach_id"`
	// Sort 对应契约字段sort。
	Sort int32 `json:"sort"`
	// UsageButtonText 对应契约字段usage_button_text。
	UsageButtonText string `json:"usage_button_text"`
	// RedeemURL 对应契约字段redeem_url。
	RedeemURL string `json:"redeem_url"`
	// UsageGuide 对应契约字段usage_guide。
	UsageGuide string `json:"usage_guide"`
	// LockVersion 对应契约字段lock_version。
	LockVersion string `json:"lock_version"`
	// Highlights 对应商品卖点标签。
	Highlights []string `json:"highlights"`
	// NoticeMode 对应兑换须知合并方式。
	NoticeMode string `json:"notice_mode"`
	// ExchangeNotice 对应商品自定义兑换须知。
	ExchangeNotice string `json:"exchange_notice"`
	// Refundable 对应是否支持退换。
	Refundable bool `json:"refundable"`
	// CardFormat 对应商品默认卡密格式模板。
	CardFormat *commerceCardFormatRequest `json:"card_format"`
}

func (r *commerceSaveProductRequest) rpc(ctx context.Context) (*v1.SaveProductRequest, error) {
	auditlog.SetOperationMetadata(ctx, r.ID.raw(), "")
	return &v1.SaveProductRequest{Id: r.ID.raw(), CategoryId: r.CategoryID.raw(), Code: r.Code, Name: r.Name, DeliveryType: r.DeliveryType, Description: r.Description, CoverAttachId: r.CoverAttachID.raw(), Sort: r.Sort, LockVersion: r.LockVersion, UsageButtonText: r.UsageButtonText, RedeemUrl: r.RedeemURL, UsageGuide: r.UsageGuide, Highlights: r.Highlights, NoticeMode: r.NoticeMode, ExchangeNotice: r.ExchangeNotice, Refundable: r.Refundable, CardFormat: r.CardFormat.rpc()}, nil
}

type commerceImportCardsRequest struct {
	commerceStrictRequest
	// SKUID 对应契约字段sku_id。
	SKUID commerceID `json:"sku_id"`
	// Contents 对应契约字段contents。
	Contents []string `json:"contents"`
	// SourceName 对应契约字段source_name。
	SourceName string `json:"source_name"`
	// PreviewDigest 对应契约字段preview_digest。
	PreviewDigest string `json:"preview_digest"`
	// RequestID 对应契约字段request_id。
	RequestID string `json:"request_id"`
	// SkipDuplicates 对应契约字段skip_duplicates。
	SkipDuplicates bool `json:"skip_duplicates"`
	// StrictFormat 对应契约字段strict_format。
	StrictFormat *bool `json:"strict_format"`
}

func (r *commerceImportCardsRequest) rpc(ctx context.Context) (*v1.ImportCardsRequest, error) {
	key, err := commerceRequestID(ctx, r.RequestID)
	if err != nil {
		return nil, err
	}
	auditlog.SetOperationMetadata(ctx, r.SKUID.raw(), key)
	return &v1.ImportCardsRequest{SkuId: r.SKUID.raw(), Contents: r.Contents, SourceName: r.SourceName, PreviewDigest: r.PreviewDigest, RequestId: key, SkipDuplicates: r.SkipDuplicates, StrictFormat: r.StrictFormat}, nil
}

type commerceAdjustPointsRequest struct {
	commerceStrictRequest
	// OwnerID 对应契约字段owner_id。
	OwnerID commerceID `json:"owner_id"`
	// AssetType 对应契约字段asset_type。
	AssetType string `json:"asset_type"`
	// Delta 对应契约字段delta。
	Delta string `json:"delta"`
	// Reason 对应契约字段reason。
	Reason string `json:"reason"`
	// RequestID 对应契约字段request_id。
	RequestID string `json:"request_id"`
}

func (r *commerceAdjustPointsRequest) rpc(ctx context.Context) (*v1.AdjustPointsRequest, error) {
	key, err := commerceRequestID(ctx, r.RequestID)
	if err != nil {
		return nil, err
	}
	auditlog.SetOperationMetadata(ctx, r.OwnerID.raw(), key)
	return &v1.AdjustPointsRequest{OwnerId: r.OwnerID.raw(), AssetType: r.AssetType, Delta: r.Delta, Reason: r.Reason, RequestId: key}, nil
}

type commerceReverseEntryRequest struct {
	commerceStrictRequest
	// EntryID 对应契约字段entry_id。
	EntryID commerceID `json:"entry_id"`
	// Reason 对应契约字段reason。
	Reason string `json:"reason"`
	// RequestID 对应契约字段request_id。
	RequestID string `json:"request_id"`
}

func (r *commerceReverseEntryRequest) rpc(ctx context.Context) (*v1.ReverseEntryRequest, error) {
	key, err := commerceRequestID(ctx, r.RequestID)
	if err != nil {
		return nil, err
	}
	auditlog.SetOperationMetadata(ctx, r.EntryID.raw(), key)
	return &v1.ReverseEntryRequest{EntryId: r.EntryID.raw(), Reason: r.Reason, RequestId: key}, nil
}

type commerceRedeemRequest struct {
	commerceStrictRequest
	// SKUID 对应契约字段sku_id。
	SKUID commerceID `json:"sku_id"`
	// Quantity 对应契约字段quantity。
	Quantity int32 `json:"quantity"`
	// SaleRevision 对应契约字段sale_revision。
	SaleRevision string `json:"sale_revision"`
	// SettlementMethod 对应契约字段settlement_method。
	SettlementMethod string `json:"settlement_method"`
	// RequestID 对应契约字段request_id。
	RequestID string `json:"request_id"`
	// Confirmation 是 VPN 成交预览返回的可选确认标识。
	Confirmation string `json:"confirmation"`
}

func (r *commerceRedeemRequest) rpc(ctx context.Context) (*v1.RedeemRequest, error) {
	key, err := commerceRequestID(ctx, r.RequestID)
	if err != nil {
		return nil, err
	}
	auditlog.SetOperationMetadata(ctx, r.SKUID.raw(), key)
	return &v1.RedeemRequest{
		SkuId: r.SKUID.raw(), Quantity: r.Quantity, SaleRevision: r.SaleRevision,
		SettlementMethod: r.SettlementMethod, RequestId: key, Confirmation: r.Confirmation,
	}, nil
}

type commerceUpgradeCreditBreakdownVO struct {
	SourceOrderID        commerceID `json:"source_order_id,omitempty"`
	SourceSubscriptionID commerceID `json:"source_subscription_id,omitempty"`
	SourcePaidPoints     string     `json:"source_paid_points,omitempty"`
	SourceStartsAt       int64      `json:"source_starts_at,omitempty"`
	SourceExpiresAt      int64      `json:"source_expires_at,omitempty"`
	RemainingSeconds     int64      `json:"remaining_seconds,omitempty"`
	TotalSeconds         int64      `json:"total_seconds,omitempty"`
	SourceQuotaBytes     string     `json:"source_quota_bytes,omitempty"`
	SourceUsedBytes      string     `json:"source_used_bytes,omitempty"`
	RemainingBytes       string     `json:"remaining_bytes,omitempty"`
	TimeRatioBps         int32      `json:"time_ratio_bps,omitempty"`
	TrafficRatioBps      int32      `json:"traffic_ratio_bps,omitempty"`
	LimitingFactor       string     `json:"limiting_factor,omitempty"`
	RawCreditPoints      string     `json:"raw_credit_points,omitempty"`
	CreditPoints         string     `json:"credit_points,omitempty"`
	OriginalPoints       string     `json:"original_points,omitempty"`
	PayablePoints        string     `json:"payable_points,omitempty"`
	QuotedAt             int64      `json:"quoted_at,omitempty"`
	QuoteExpiresAt       int64      `json:"quote_expires_at,omitempty"`
}

func commerceUpgradeCreditBreakdownView(r *v1.UpgradeCreditBreakdown) *commerceUpgradeCreditBreakdownVO {
	if r == nil {
		return nil
	}
	return &commerceUpgradeCreditBreakdownVO{
		SourceOrderID:        commerceViewID(r.GetSourceOrderId()),
		SourceSubscriptionID: commerceViewID(r.GetSourceSubscriptionId()),
		SourcePaidPoints:     r.GetSourcePaidPoints(),
		SourceStartsAt:       r.GetSourceStartsAt(),
		SourceExpiresAt:      r.GetSourceExpiresAt(),
		RemainingSeconds:     r.GetRemainingSeconds(),
		TotalSeconds:         r.GetTotalSeconds(),
		SourceQuotaBytes:     r.GetSourceQuotaBytes(),
		SourceUsedBytes:      r.GetSourceUsedBytes(),
		RemainingBytes:       r.GetRemainingBytes(),
		TimeRatioBps:         r.GetTimeRatioBps(),
		TrafficRatioBps:      r.GetTrafficRatioBps(),
		LimitingFactor:       r.GetLimitingFactor(),
		RawCreditPoints:      r.GetRawCreditPoints(),
		CreditPoints:         r.GetCreditPoints(),
		OriginalPoints:       r.GetOriginalPoints(),
		PayablePoints:        r.GetPayablePoints(),
		QuotedAt:             r.GetQuotedAt(),
		QuoteExpiresAt:       r.GetQuoteExpiresAt(),
	}
}

type commercePurchasePreviewVO struct {
	// PointsPrice 是本次购买一期所需积分。
	PointsPrice string `json:"points_price"`
	// SaleRevision 是当前销售修订。
	SaleRevision string `json:"sale_revision"`
	// VersionID 是不可变的成交版本标识。
	VersionID string `json:"version_id"`
	// VersionTitle 是成交版本的展示名称。
	VersionTitle string `json:"version_title,omitempty"`
	// Action 是允许购买时的开通或续期动作。
	Action string `json:"action,omitempty"`
	// Reason 是禁止购买时的稳定原因。
	Reason string `json:"reason,omitempty"`
	// StartsAt 是能确认的下一周期开始时刻。
	StartsAt int64 `json:"starts_at,omitempty"`
	// ExpiresAt 是能确认的下一周期到期时刻。
	ExpiresAt int64 `json:"expires_at,omitempty"`
	// PreviousExpiresAt 是直接续期前的服务到期。
	PreviousExpiresAt int64 `json:"previous_expires_at,omitempty"`
	// RenewedExpiresAt 是直接续期后的目标服务到期。
	RenewedExpiresAt int64 `json:"renewed_expires_at,omitempty"`
	// CommittedUntil 是买家现有已购周期的最晚到期。
	CommittedUntil int64 `json:"committed_until,omitempty"`
	// DurationDays 是成交版本的周期天数。
	DurationDays int32 `json:"duration_days,omitempty"`
	// QuotaBytes 是成交版本的流量字节数，零为不限。
	QuotaBytes string `json:"quota_bytes,omitempty"`
	// Confirmation 是可购买时提供给兑换请求的确认标识。
	Confirmation             string                            `json:"confirmation,omitempty"`
	UpgradeCredit            *commerceUpgradeCreditBreakdownVO `json:"upgrade_credit,omitempty"`
	CurrentTier              int32                             `json:"current_tier,omitempty"`
	TargetTier               int32                             `json:"target_tier,omitempty"`
	CurrentPlanName          string                            `json:"current_plan_name,omitempty"`
	DowngradeEffectiveAt     int64                             `json:"downgrade_effective_at,omitempty"`
	PendingRenewalOrderIDs   []string                          `json:"pending_renewal_order_ids,omitempty"`
	PendingDowngradeOrderID  string                            `json:"pending_downgrade_order_id,omitempty"`
	PendingDowngradeStartsAt int64                             `json:"pending_downgrade_starts_at,omitempty"`
	PayablePoints            string                            `json:"payable_points,omitempty"`
	QuoteExpiresAt           int64                             `json:"quote_expires_at,omitempty"`
}

func commercePurchasePreviewView(r *v1.ShopPurchasePreview) commercePurchasePreviewVO {
	return commercePurchasePreviewVO{
		PointsPrice: r.GetPointsPrice(), SaleRevision: r.GetSaleRevision(), VersionID: r.GetVersionId(), VersionTitle: r.GetVersionTitle(),
		Action: r.GetAction(), Reason: r.GetReason(), StartsAt: r.GetStartsAt(), ExpiresAt: r.GetExpiresAt(),
		PreviousExpiresAt: r.GetPreviousExpiresAt(), RenewedExpiresAt: r.GetRenewedExpiresAt(),
		CommittedUntil: r.GetCommittedUntil(), DurationDays: r.GetDurationDays(), QuotaBytes: r.GetQuotaBytes(),
		Confirmation: r.GetConfirmation(), UpgradeCredit: commerceUpgradeCreditBreakdownView(r.GetUpgradeCredit()),
		CurrentTier: r.GetCurrentTier(), TargetTier: r.GetTargetTier(), CurrentPlanName: r.GetCurrentPlanName(),
		DowngradeEffectiveAt: r.GetDowngradeEffectiveAt(), PendingRenewalOrderIDs: r.GetPendingRenewalOrderIds(),
		PendingDowngradeOrderID: r.GetPendingDowngradeOrderId(), PendingDowngradeStartsAt: r.GetPendingDowngradeStartsAt(),
		PayablePoints: r.GetPayablePoints(), QuoteExpiresAt: r.GetQuoteExpiresAt(),
	}
}

type commerceMutationResultVO struct {
	// ID 对应安全字段id。
	ID commerceID `json:"id"`
	// LockVersion 对应安全字段lock_version。
	LockVersion string `json:"lock_version"`
	// SaleRevision 对应安全字段sale_revision。
	SaleRevision string `json:"sale_revision"`
	// StateRevision 对应安全字段state_revision。
	StateRevision string `json:"state_revision"`
}

func commerceMutationResultView(r *v1.MutationResult) commerceMutationResultVO {
	return commerceMutationResultVO{ID: commerceViewID(r.GetId()), LockVersion: r.GetLockVersion(), SaleRevision: r.GetSaleRevision(), StateRevision: r.GetStateRevision()}
}

type commerceCategoryVO struct {
	// ID 对应安全字段id。
	ID commerceID `json:"id"`
	// ParentID 对应安全字段parent_id。
	ParentID commerceID `json:"parent_id"`
	// Name 对应安全字段name。
	Name string `json:"name"`
	// Sort 对应安全字段sort。
	Sort int32 `json:"sort"`
	// Status 对应安全字段status。
	Status int32 `json:"status"`
	// LockVersion 对应安全字段lock_version。
	LockVersion string `json:"lock_version"`
	// ProductCount 对应安全字段product_count。
	ProductCount int32 `json:"product_count"`
}

func commerceCategoryView(r *v1.Category) commerceCategoryVO {
	return commerceCategoryVO{ID: commerceViewID(r.GetId()), ParentID: commerceViewID(r.GetParentId()), Name: r.GetName(), Sort: r.GetSort(), Status: r.GetStatus(), LockVersion: r.GetLockVersion(), ProductCount: r.GetProductCount()}
}

type commerceCategoryListVO struct {
	// Records 对应安全字段records。
	Records []commerceCategoryVO `json:"records"`
}

func commerceCategoryListView(r *v1.CategoryList) commerceCategoryListVO {
	records := make([]commerceCategoryVO, 0, len(r.GetRecords()))
	for _, v := range r.GetRecords() {
		records = append(records, commerceCategoryView(v))
	}
	return commerceCategoryListVO{Records: records}
}

type commerceProductVO struct {
	// ID 对应安全字段id。
	ID commerceID `json:"id"`
	// CategoryID 对应安全字段category_id。
	CategoryID commerceID `json:"category_id"`
	// Code 对应安全字段code。
	Code string `json:"code"`
	// Name 对应安全字段name。
	Name string `json:"name"`
	// DeliveryType 对应安全字段delivery_type。
	DeliveryType string `json:"delivery_type"`
	// Description 对应安全字段description。
	Description string `json:"description"`
	// CoverAttachID 对应安全字段cover_attach_id。
	CoverAttachID commerceID `json:"cover_attach_id"`
	// Sort 对应安全字段sort。
	Sort int32 `json:"sort"`
	// Status 对应安全字段status。
	Status int32 `json:"status"`
	// LockVersion 对应安全字段lock_version。
	LockVersion string `json:"lock_version"`
	// ServiceSKUs 提供积分商城展示的业务服务规格。
	ServiceSKUs []commerceSKUVO `json:"service_skus,omitempty"`
	// SKUs 提供积分商城展示的全部可售规格（覆盖 CARD、FILE 与 SERVICE）。
	SKUs []commerceSKUVO `json:"skus,omitempty"`
	// SKUCount 表示商品下有效规格数量。
	SKUCount int32 `json:"sku_count,omitempty"`
	// MinPointsPrice 表示商品最低积分单价。
	MinPointsPrice string `json:"min_points_price,omitempty"`
	// MaxPointsPrice 表示商品最高积分单价。
	MaxPointsPrice string `json:"max_points_price,omitempty"`
	// UsageButtonText 表示卡密使用按钮文案。
	UsageButtonText string `json:"usage_button_text,omitempty"`
	// RedeemURL 表示卡密外部兑换链接模板。
	RedeemURL string `json:"redeem_url,omitempty"`
	// UsageGuide 表示全品类使用指引说明。
	UsageGuide string `json:"usage_guide,omitempty"`
	// CoverURL 是登录后可请求的封面路径。
	CoverURL string `json:"cover_url"`
	// Highlights 是商品卖点。
	Highlights []string `json:"highlights"`
	// NoticeMode 是兑换须知合并方式。
	NoticeMode string `json:"notice_mode"`
	// ExchangeNotice 是商品自定义兑换须知。
	ExchangeNotice string `json:"exchange_notice"`
	// EffectiveExchangeNotice 是买家看到的生效须知。
	EffectiveExchangeNotice string `json:"effective_exchange_notice"`
	// ActiveSKUCount 表示管理端商品下的启用规格数量。
	ActiveSKUCount *int32 `json:"active_sku_count,omitempty"`
	// AvailableStockTotal 表示管理端卡密商品启用规格可用库存总计。
	AvailableStockTotal *string `json:"available_stock_total,omitempty"`
	// ZeroStockSKUCount 表示管理端缺货启用规格数量。
	ZeroStockSKUCount *int32 `json:"zero_stock_sku_count,omitempty"`
	// LowStockSKUCount 表示管理端低库存启用规格数量。
	LowStockSKUCount *int32 `json:"low_stock_sku_count,omitempty"`
	// UnboundSKUCount 表示管理端未绑定履约资源或服务商停售的启用规格数量。
	UnboundSKUCount *int32 `json:"unbound_sku_count,omitempty"`
	// HealthLevel 表示管理端履约健康度级别（OK/WARNING/ERROR）。
	HealthLevel string `json:"health_level,omitempty"`
	// BoundSummary 表示管理端简短只读履约摘要。
	BoundSummary string `json:"bound_summary,omitempty"`
	// Refundable 表示商品是否支持退换。
	Refundable bool `json:"refundable"`
	// CardFormat 表示商品默认卡密格式模板（仅 CARD 有效）。
	CardFormat *commerceCardFormatVO `json:"card_format,omitempty"`
}

type commerceProductStatusCountsVO struct {
	// All 表示筛选范围内的全部有效商品数。
	All int64 `json:"all"`
	// Published 表示筛选范围内的出售中商品数。
	Published int64 `json:"published"`
	// Draft 表示筛选范围内的草稿商品数。
	Draft int64 `json:"draft"`
	// Unpublished 表示筛选范围内的已下架商品数。
	Unpublished int64 `json:"unpublished"`
	// Alert 表示筛选范围内的待处理预警商品数。
	Alert int64 `json:"alert"`
	// TotalSKUs 表示筛选范围内的未删除规格总数。
	TotalSKUs int64 `json:"total_skus"`
}

type commerceProductPageVO struct {
	// Records 是当前页商品列表。
	Records []commerceProductVO `json:"records"`
	// Total 是总条数。
	Total int64 `json:"total"`
	// Size 是页容量。
	Size int64 `json:"size"`
	// Current 是当前页码。
	Current int64 `json:"current"`
	// Pages 是总页数。
	Pages int64 `json:"pages"`
	// StatusCounts 是管理端各状态与预警分布计数（买家端省略）。
	StatusCounts *commerceProductStatusCountsVO `json:"status_counts,omitempty"`
}

func commerceProductViewWithHealth(r *v1.Product, includeHealth bool) commerceProductVO {
	out := commerceProductVO{ID: commerceViewID(r.GetId()), CategoryID: commerceViewID(r.GetCategoryId()), Code: r.GetCode(), Name: r.GetName(), DeliveryType: r.GetDeliveryType(), Description: r.GetDescription(), CoverAttachID: commerceViewID(r.GetCoverAttachId()), Sort: r.GetSort(), Status: r.GetStatus(), LockVersion: r.GetLockVersion(), SKUCount: r.GetSkuCount(), MinPointsPrice: r.GetMinPointsPrice(), MaxPointsPrice: r.GetMaxPointsPrice(), UsageButtonText: r.GetUsageButtonText(), RedeemURL: r.GetRedeemUrl(), UsageGuide: r.GetUsageGuide(), Refundable: r.GetRefundable()}
	out.CoverURL, out.Highlights, out.NoticeMode = r.GetCoverUrl(), append([]string{}, r.GetHighlights()...), r.GetNoticeMode()
	out.ExchangeNotice, out.EffectiveExchangeNotice = r.GetExchangeNotice(), r.GetEffectiveExchangeNotice()
	out.CardFormat = commerceCardFormatView(r.GetCardFormat())
	for _, sku := range r.GetServiceSkus() {
		out.ServiceSKUs = append(out.ServiceSKUs, commerceSKUView(sku))
	}
	for _, sku := range r.GetSkus() {
		out.SKUs = append(out.SKUs, commerceSKUView(sku))
	}
	if includeHealth {
		active := r.GetActiveSkuCount()
		zero := r.GetZeroStockSkuCount()
		low := r.GetLowStockSkuCount()
		unbound := r.GetUnboundSkuCount()
		out.ActiveSKUCount = &active
		out.ZeroStockSKUCount = &zero
		out.LowStockSKUCount = &low
		out.UnboundSKUCount = &unbound
		out.HealthLevel = r.GetHealthLevel()
		out.BoundSummary = r.GetBoundSummary()
		if stock := r.GetAvailableStockTotal(); stock != "" {
			out.AvailableStockTotal = &stock
		} else if r.GetDeliveryType() == "CARD" {
			zeroStock := "0"
			out.AvailableStockTotal = &zeroStock
		}
	}
	return out
}

func commerceProductView(r *v1.Product) commerceProductVO {
	return commerceProductViewWithHealth(r, r.GetHealthLevel() != "")
}

func buildCommerceProductPage(r *v1.ProductList, includeHealth bool, includeStatusCounts bool) *commerceProductPageVO {
	records := make([]commerceProductVO, 0, len(r.GetRecords()))
	for _, v := range r.GetRecords() {
		records = append(records, commerceProductViewWithHealth(v, includeHealth))
	}
	size := int64(r.GetSize())
	total := r.GetTotal()
	var pages int64
	if size > 0 {
		pages = (total + size - 1) / size
	}
	out := &commerceProductPageVO{
		Records: records,
		Total:   total,
		Size:    size,
		Current: int64(r.GetCurrent()),
		Pages:   pages,
	}
	if includeStatusCounts {
		if sc := r.GetStatusCounts(); sc != nil {
			out.StatusCounts = &commerceProductStatusCountsVO{
				All:         sc.GetAll(),
				Published:   sc.GetPublished(),
				Draft:       sc.GetDraft(),
				Unpublished: sc.GetUnpublished(),
				Alert:       sc.GetAlert(),
				TotalSKUs:   sc.GetTotalSkus(),
			}
		}
	}
	return out
}

func commerceProductListView(r *v1.ProductList) *commerceProductPageVO {
	return buildCommerceProductPage(r, true, true)
}

func commerceShopProductListView(r *v1.ProductList) *commerceProductPageVO {
	return buildCommerceProductPage(r, false, false)
}

type commerceSKUVO struct {
	// ID 对应安全字段id。
	ID commerceID `json:"id"`
	// ProductID 对应安全字段product_id。
	ProductID commerceID `json:"product_id"`
	// Code 对应安全字段code。
	Code string `json:"code"`
	// Name 对应安全字段name。
	Name string `json:"name"`
	// PointsPrice 对应安全字段points_price。
	PointsPrice string `json:"points_price"`
	// SaleRevision 对应安全字段sale_revision。
	SaleRevision string `json:"sale_revision"`
	// LockVersion 对应安全字段lock_version。
	LockVersion string `json:"lock_version"`
	// Status 对应安全字段status。
	Status int32 `json:"status"`
	// Sort 对应安全字段sort。
	Sort int32 `json:"sort"`
	// ProductAssetID 对应安全字段product_asset_id。
	ProductAssetID commerceID `json:"product_asset_id"`
	// ProductAssetName 表示 FILE 规格绑定资料显示名（仅管理端返回）。
	ProductAssetName string `json:"product_asset_name,omitempty"`
	// AvailableStock 对应安全字段available_stock；买家端状态提示模式或非卡密为空时省略。
	AvailableStock string `json:"available_stock,omitempty"`
	// StockStatus 表示卡密库存状态档位（SUFFICIENT/LOW/OUT_OF_STOCK）。
	StockStatus string `json:"stock_status,omitempty"`
	// StockDisplayMode 表示买家端生效的库存展示模式（exact/level）。
	StockDisplayMode string `json:"stock_display_mode,omitempty"`
	// ProviderCode 是管理端可见的交付方标识。
	ProviderCode string `json:"provider_code,omitempty"`
	// VPNPurchasePreview 表示买家可预览 VPN SKU 的购买条件。
	VPNPurchasePreview bool `json:"vpn_purchase_preview,omitempty"`
	// EntitlementVersion 是业务服务权益摘要。
	EntitlementVersion *commerceEntitlementVO `json:"entitlement_version,omitempty"`
	// Redeemable 表示业务服务 SKU 当前是否允许销售。
	Redeemable *bool `json:"redeemable,omitempty"`
	// UsageButtonText 表示规格专属卡密使用按钮文案（留空继承商品默认）。
	UsageButtonText string `json:"usage_button_text,omitempty"`
	// RedeemURL 表示规格专属卡密外部兑换链接模板（留空继承商品默认）。
	RedeemURL string `json:"redeem_url,omitempty"`
	// UsageGuideMode 表示规格使用说明模式（inherit 或 custom）。
	UsageGuideMode string `json:"usage_guide_mode,omitempty"`
	// UsageGuide 表示规格独立使用说明。
	UsageGuide string `json:"usage_guide,omitempty"`
	// NoticeMode 表示规格兑换须知模式（inherit、prepend 或 override）。
	NoticeMode string `json:"notice_mode,omitempty"`
	// ExchangeNotice 表示规格独立或前置追加兑换须知。
	ExchangeNotice string `json:"exchange_notice,omitempty"`
	// CardFormatMode 表示规格卡密格式模式（inherit 或 custom）。
	CardFormatMode string `json:"card_format_mode,omitempty"`
	// CardFormat 表示规格独立卡密格式模板。
	CardFormat *commerceCardFormatVO `json:"card_format,omitempty"`
	// EffectiveUsageButtonText 表示生效的卡密使用按钮文案。
	EffectiveUsageButtonText string `json:"effective_usage_button_text,omitempty"`
	// EffectiveRedeemURL 表示生效的卡密外部兑换链接模板。
	EffectiveRedeemURL string `json:"effective_redeem_url,omitempty"`
	// EffectiveUsageGuide 表示生效的全品类使用指引说明。
	EffectiveUsageGuide string `json:"effective_usage_guide,omitempty"`
	// EffectiveExchangeNotice 表示生效的兑换须知（已按商品与规格规则合并）。
	EffectiveExchangeNotice string `json:"effective_exchange_notice,omitempty"`
	// EffectiveCardFormat 表示生效的卡密格式模板。
	EffectiveCardFormat *commerceCardFormatVO `json:"effective_card_format,omitempty"`
	// CoverAttachID 表示规格专属封面附件ID（未独立设置时省略）。
	CoverAttachID commerceID `json:"cover_attach_id,omitempty"`
	// CoverURL 表示规格专属封面访问路径（未独立设置时省略）。
	CoverURL string `json:"cover_url,omitempty"`
	// EffectiveCoverURL 表示生效封面访问路径（SKU 专属优先，否则回退所属商品主图）。
	EffectiveCoverURL string `json:"effective_cover_url,omitempty"`
}

func commerceSKUView(r *v1.SKU) commerceSKUVO {
	out := commerceSKUVO{
		ID:                       commerceViewID(r.GetId()),
		ProductID:                commerceViewID(r.GetProductId()),
		Code:                     r.GetCode(),
		Name:                     r.GetName(),
		PointsPrice:              r.GetPointsPrice(),
		SaleRevision:             r.GetSaleRevision(),
		LockVersion:              r.GetLockVersion(),
		Status:                   r.GetStatus(),
		Sort:                     r.GetSort(),
		ProductAssetID:           commerceViewID(r.GetProductAssetId()),
		ProductAssetName:         r.GetProductAssetName(),
		AvailableStock:           r.GetAvailableStock(),
		StockStatus:              r.GetStockStatus(),
		StockDisplayMode:         r.GetStockDisplayMode(),
		ProviderCode:             r.GetProviderCode(),
		VPNPurchasePreview:       r.GetVpnPurchasePreview(),
		UsageButtonText:          r.GetUsageButtonText(),
		RedeemURL:                r.GetRedeemUrl(),
		UsageGuideMode:           r.GetUsageGuideMode(),
		UsageGuide:               r.GetUsageGuide(),
		NoticeMode:               r.GetNoticeMode(),
		ExchangeNotice:           r.GetExchangeNotice(),
		CardFormatMode:           r.GetCardFormatMode(),
		CardFormat:               commerceCardFormatView(r.GetCardFormat()),
		EffectiveUsageButtonText: r.GetEffectiveUsageButtonText(),
		EffectiveRedeemURL:       r.GetEffectiveRedeemUrl(),
		EffectiveUsageGuide:      r.GetEffectiveUsageGuide(),
		EffectiveExchangeNotice:  r.GetEffectiveExchangeNotice(),
		EffectiveCardFormat:      commerceCardFormatView(r.GetEffectiveCardFormat()),
		CoverAttachID:            commerceViewID(r.GetCoverAttachId()),
		CoverURL:                 r.GetCoverUrl(),
		EffectiveCoverURL:        r.GetEffectiveCoverUrl(),
	}
	if version := r.GetEntitlementVersion(); version != nil {
		view := commerceEntitlementView(version)
		redeemable := r.GetRedeemable()
		out.EntitlementVersion, out.Redeemable = &view, &redeemable
	}
	return out
}

type commerceSKUListVO struct {
	// Records 对应安全字段records。
	Records []commerceSKUVO `json:"records"`
}

func commerceSKUListView(r *v1.SKUList) commerceSKUListVO {
	records := make([]commerceSKUVO, 0, len(r.GetRecords()))
	for _, v := range r.GetRecords() {
		records = append(records, commerceSKUView(v))
	}
	return commerceSKUListVO{Records: records}
}

type commerceProductDetailVO struct {
	// Product 对应安全字段product。
	Product commerceProductVO `json:"product"`
	// Skus 对应安全字段skus。
	Skus []commerceSKUVO `json:"skus"`
}

func commerceProductDetailView(r *v1.ProductDetail) commerceProductDetailVO {
	skus := make([]commerceSKUVO, 0, len(r.GetSkus()))
	for _, v := range r.GetSkus() {
		skus = append(skus, commerceSKUView(v))
	}
	return commerceProductDetailVO{Product: commerceProductView(r.GetProduct()), Skus: skus}
}

type commerceFileBindingVO struct {
	// ID 对应安全字段id。
	ID commerceID `json:"id"`
	// SKUID 对应安全字段sku_id。
	SKUID commerceID `json:"sku_id"`
	// Version 对应安全字段version。
	Version string `json:"version"`
	// DisplayName 对应安全字段display_name。
	DisplayName string `json:"display_name"`
	// SaleRevision 对应安全字段sale_revision。
	SaleRevision string `json:"sale_revision"`
	// LockVersion 对应安全字段lock_version。
	LockVersion string `json:"lock_version"`
}

func commerceFileBindingView(r *v1.FileBinding) commerceFileBindingVO {
	return commerceFileBindingVO{ID: commerceViewID(r.GetId()), SKUID: commerceViewID(r.GetSkuId()), Version: r.GetVersion(), DisplayName: r.GetDisplayName(), SaleRevision: r.GetSaleRevision(), LockVersion: r.GetLockVersion()}
}

type commerceCardSummaryVO struct {
	// ID 对应安全字段id。
	ID commerceID `json:"id"`
	// SKUID 对应安全字段sku_id。
	SKUID commerceID `json:"sku_id"`
	// BatchID 对应安全字段batch_id。
	BatchID commerceID `json:"batch_id"`
	// MaskedContent 对应安全字段masked_content。
	MaskedContent string `json:"masked_content"`
	// Status 对应安全字段status。
	Status int32 `json:"status"`
	// OrderItemID 对应安全字段order_item_id。
	OrderItemID commerceID `json:"order_item_id"`
	// ProductID 对应安全字段product_id。
	ProductID commerceID `json:"product_id"`
	// ProductName 对应安全字段product_name。
	ProductName string `json:"product_name"`
	// SKUName 对应安全字段sku_name。
	SKUName string `json:"sku_name"`
	// SKUCode 对应安全字段sku_code。
	SKUCode string `json:"sku_code"`
	// BatchSourceName 对应安全字段batch_source_name。
	BatchSourceName string `json:"batch_source_name"`
	// OrderID 对应安全字段order_id。
	OrderID commerceID `json:"order_id"`
	// OrderNo 对应安全字段order_no。
	OrderNo string `json:"order_no"`
	// CreateTime 对应安全字段create_time。
	CreateTime string `json:"create_time"`
	// SoldTime 对应安全字段sold_time。
	SoldTime string `json:"sold_time"`
}

func commerceCardSummaryView(r *v1.CardSummary) commerceCardSummaryVO {
	return commerceCardSummaryVO{
		ID:              commerceViewID(r.GetId()),
		SKUID:           commerceViewID(r.GetSkuId()),
		BatchID:         commerceViewID(r.GetBatchId()),
		MaskedContent:   r.GetMaskedContent(),
		Status:          r.GetStatus(),
		OrderItemID:     commerceViewID(r.GetOrderItemId()),
		ProductID:       commerceViewID(r.GetProductId()),
		ProductName:     r.GetProductName(),
		SKUName:         r.GetSkuName(),
		SKUCode:         r.GetSkuCode(),
		BatchSourceName: r.GetBatchSourceName(),
		OrderID:         commerceViewID(r.GetOrderId()),
		OrderNo:         r.GetOrderNo(),
		CreateTime:      r.GetCreateTime(),
		SoldTime:        r.GetSoldTime(),
	}
}

type commerceCardStatusCountsVO struct {
	// All 表示当前筛选范围内的全部未删除卡密数。
	All int64 `json:"all"`
	// Available 表示可售卡密数（status=1）。
	Available int64 `json:"available"`
	// Sold 表示已售卡密数（status=2）。
	Sold int64 `json:"sold"`
	// Disabled 表示已停用卡密数（status=3）。
	Disabled int64 `json:"disabled"`
}

type commerceCardPageVO struct {
	// Records 是当前页卡密列表。
	Records []commerceCardSummaryVO `json:"records"`
	// Total 是总条数。
	Total int64 `json:"total"`
	// Size 是页容量。
	Size int64 `json:"size"`
	// Current 是当前页码。
	Current int64 `json:"current"`
	// Pages 是总页数。
	Pages int64 `json:"pages"`
	// StatusCounts 是各状态分布计数。
	StatusCounts *commerceCardStatusCountsVO `json:"status_counts,omitempty"`
}

func commerceCardListView(r *v1.CardList) *commerceCardPageVO {
	records := make([]commerceCardSummaryVO, 0, len(r.GetRecords()))
	for _, v := range r.GetRecords() {
		records = append(records, commerceCardSummaryView(v))
	}
	size := int64(r.GetSize())
	total := r.GetTotal()
	var pages int64
	if size > 0 {
		pages = (total + size - 1) / size
	}
	out := &commerceCardPageVO{
		Records: records,
		Total:   total,
		Size:    size,
		Current: int64(r.GetCurrent()),
		Pages:   pages,
	}
	if sc := r.GetStatusCounts(); sc != nil {
		out.StatusCounts = &commerceCardStatusCountsVO{
			All:       sc.GetAll(),
			Available: sc.GetAvailable(),
			Sold:      sc.GetSold(),
			Disabled:  sc.GetDisabled(),
		}
	}
	return out
}

type commerceBatchSummaryVO struct {
	// ID 对应安全字段id。
	ID commerceID `json:"id"`
	// SKUID 对应安全字段sku_id。
	SKUID commerceID `json:"sku_id"`
	// SourceName 对应安全字段source_name。
	SourceName string `json:"source_name"`
	// CardCount 对应安全字段card_count。
	CardCount int32 `json:"card_count"`
	// CreateTime 对应安全字段create_time。
	CreateTime string `json:"create_time"`
	// ProductID 对应安全字段product_id。
	ProductID commerceID `json:"product_id"`
	// ProductName 对应安全字段product_name。
	ProductName string `json:"product_name"`
	// SKUName 对应安全字段sku_name。
	SKUName string `json:"sku_name"`
	// SKUCode 对应安全字段sku_code。
	SKUCode string `json:"sku_code"`
	// AvailableCount 对应安全字段available_count。
	AvailableCount int64 `json:"available_count"`
	// SoldCount 对应安全字段sold_count。
	SoldCount int64 `json:"sold_count"`
	// DisabledCount 对应安全字段disabled_count。
	DisabledCount int64 `json:"disabled_count"`
}

func commerceBatchSummaryView(r *v1.BatchSummary) commerceBatchSummaryVO {
	return commerceBatchSummaryVO{
		ID:             commerceViewID(r.GetId()),
		SKUID:          commerceViewID(r.GetSkuId()),
		SourceName:     r.GetSourceName(),
		CardCount:      r.GetCardCount(),
		CreateTime:     r.GetCreateTime(),
		ProductID:      commerceViewID(r.GetProductId()),
		ProductName:    r.GetProductName(),
		SKUName:        r.GetSkuName(),
		SKUCode:        r.GetSkuCode(),
		AvailableCount: r.GetAvailableCount(),
		SoldCount:      r.GetSoldCount(),
		DisabledCount:  r.GetDisabledCount(),
	}
}
func commerceBatchListView(r *v1.BatchList) *response.IPage[commerceBatchSummaryVO] {
	records := make([]commerceBatchSummaryVO, 0, len(r.GetRecords()))
	for _, v := range r.GetRecords() {
		records = append(records, commerceBatchSummaryView(v))
	}
	return response.NewIPage(records, r.GetTotal(), int64(r.GetCurrent()), int64(r.GetSize()))
}

type commerceImportIssueVO struct {
	// Row 对应安全字段row。
	Row int32 `json:"row"`
	// Code 对应安全字段code。
	Code string `json:"code"`
	// Message 对应安全字段message。
	Message string `json:"message"`
}

func commerceImportIssueView(r *v1.ImportIssue) commerceImportIssueVO {
	return commerceImportIssueVO{Row: r.GetRow(), Code: r.GetCode(), Message: r.GetMessage()}
}

type commerceCardPreviewVO struct {
	// Valid 对应安全字段valid。
	Valid bool `json:"valid"`
	// Count 对应安全字段count。
	Count int32 `json:"count"`
	// PreviewDigest 对应安全字段preview_digest。
	PreviewDigest string `json:"preview_digest"`
	// Errors 对应安全字段errors。
	Errors []commerceImportIssueVO `json:"errors"`
	// ErrorCount 对应安全字段error_count。
	ErrorCount int32 `json:"error_count"`
	// AcceptedCount 对应安全字段accepted_count。
	AcceptedCount int32 `json:"accepted_count"`
	// SkippedDuplicateCount 对应安全字段skipped_duplicate_count。
	SkippedDuplicateCount int32 `json:"skipped_duplicate_count"`
	// SkippedExistsCount 对应安全字段skipped_exists_count。
	SkippedExistsCount int32 `json:"skipped_exists_count"`
	// RelaxedFallbackCount 对应安全字段relaxed_fallback_count。
	RelaxedFallbackCount int32 `json:"relaxed_fallback_count"`
}

func commerceCardPreviewView(r *v1.CardPreview) commerceCardPreviewVO {
	errors := make([]commerceImportIssueVO, 0, len(r.GetErrors()))
	for _, v := range r.GetErrors() {
		errors = append(errors, commerceImportIssueView(v))
	}
	return commerceCardPreviewVO{
		Valid:                 r.GetValid(),
		Count:                 r.GetCount(),
		PreviewDigest:         r.GetPreviewDigest(),
		Errors:                errors,
		ErrorCount:            r.GetErrorCount(),
		AcceptedCount:         r.GetAcceptedCount(),
		SkippedDuplicateCount: r.GetSkippedDuplicateCount(),
		SkippedExistsCount:    r.GetSkippedExistsCount(),
		RelaxedFallbackCount:  r.GetRelaxedFallbackCount(),
	}
}

type commerceInventorySKUOptionVO struct {
	// ProductID 对应安全字段product_id。
	ProductID commerceID `json:"product_id"`
	// ProductCode 对应安全字段product_code。
	ProductCode string `json:"product_code"`
	// ProductName 对应安全字段product_name。
	ProductName string `json:"product_name"`
	// ProductStatus 对应安全字段product_status。
	ProductStatus int32 `json:"product_status"`
	// SKUID 对应安全字段sku_id。
	SKUID commerceID `json:"sku_id"`
	// SKUCode 对应安全字段sku_code。
	SKUCode string `json:"sku_code"`
	// SKUName 对应安全字段sku_name。
	SKUName string `json:"sku_name"`
	// SKUStatus 对应安全字段sku_status。
	SKUStatus int32 `json:"sku_status"`
	// PointsPrice 对应安全字段points_price。
	PointsPrice string `json:"points_price"`
	// EffectiveRedeemURL 对应安全字段effective_redeem_url。
	EffectiveRedeemURL string `json:"effective_redeem_url"`
	// EffectiveUsageButtonText 对应安全字段effective_usage_button_text。
	EffectiveUsageButtonText string `json:"effective_usage_button_text"`
	// EffectiveCardFormat 对应安全字段effective_card_format。
	EffectiveCardFormat *commerceCardFormatVO `json:"effective_card_format,omitempty"`
	// AvailableCount 对应安全字段available_count。
	AvailableCount int64 `json:"available_count"`
	// SoldCount 对应安全字段sold_count。
	SoldCount int64 `json:"sold_count"`
	// DisabledCount 对应安全字段disabled_count。
	DisabledCount int64 `json:"disabled_count"`
	// StockStatus 对应安全字段stock_status。
	StockStatus string `json:"stock_status"`
	// HasCustomDelivery 对应安全字段has_custom_delivery。
	HasCustomDelivery bool `json:"has_custom_delivery"`
	// HasCustomFormat 对应安全字段has_custom_format。
	HasCustomFormat bool `json:"has_custom_format"`
}

type commerceInventorySKUOptionsVO struct {
	// Records 对应安全字段records。
	Records []commerceInventorySKUOptionVO `json:"records"`
	// TotalAvailable 对应安全字段total_available。
	TotalAvailable int64 `json:"total_available"`
	// TotalSold 对应安全字段total_sold。
	TotalSold int64 `json:"total_sold"`
	// TotalDisabled 对应安全字段total_disabled。
	TotalDisabled int64 `json:"total_disabled"`
	// AlertSKUCount 对应安全字段alert_sku_count。
	AlertSKUCount int64 `json:"alert_sku_count"`
	// TotalSKUs 对应安全字段total_skus。
	TotalSKUs int64 `json:"total_skus"`
	// LowStockThreshold 对应安全字段low_stock_threshold。
	LowStockThreshold int32 `json:"low_stock_threshold"`
	// ZeroStockSKUs 对应安全字段zero_stock_skus。
	ZeroStockSKUs int64 `json:"zero_stock_skus"`
	// LowStockSKUs 对应安全字段low_stock_skus。
	LowStockSKUs int64 `json:"low_stock_skus"`
}

func commerceInventorySKUOptionsView(r *v1.InventorySKUOptions) commerceInventorySKUOptionsVO {
	records := make([]commerceInventorySKUOptionVO, 0, len(r.GetRecords()))
	for _, v := range r.GetRecords() {
		records = append(records, commerceInventorySKUOptionVO{
			ProductID:                commerceViewID(v.GetProductId()),
			ProductCode:              v.GetProductCode(),
			ProductName:              v.GetProductName(),
			ProductStatus:            v.GetProductStatus(),
			SKUID:                    commerceViewID(v.GetSkuId()),
			SKUCode:                  v.GetSkuCode(),
			SKUName:                  v.GetSkuName(),
			SKUStatus:                v.GetSkuStatus(),
			PointsPrice:              v.GetPointsPrice(),
			EffectiveRedeemURL:       v.GetEffectiveRedeemUrl(),
			EffectiveUsageButtonText: v.GetEffectiveUsageButtonText(),
			EffectiveCardFormat:      commerceCardFormatView(v.GetEffectiveCardFormat()),
			AvailableCount:           v.GetAvailableCount(),
			SoldCount:                v.GetSoldCount(),
			DisabledCount:            v.GetDisabledCount(),
			StockStatus:              v.GetStockStatus(),
			HasCustomDelivery:        v.GetHasCustomDelivery(),
			HasCustomFormat:          v.GetHasCustomFormat(),
		})
	}
	return commerceInventorySKUOptionsVO{
		Records:           records,
		TotalAvailable:    r.GetTotalAvailable(),
		TotalSold:         r.GetTotalSold(),
		TotalDisabled:     r.GetTotalDisabled(),
		AlertSKUCount:     r.GetAlertSkuCount(),
		TotalSKUs:         r.GetTotalSkus(),
		LowStockThreshold: r.GetLowStockThreshold(),
		ZeroStockSKUs:     r.GetZeroStockSkus(),
		LowStockSKUs:      r.GetLowStockSkus(),
	}
}

type commerceLookupCardResultVO struct {
	// Records 对应安全字段records。
	Records []commerceCardSummaryVO `json:"records"`
}

func commerceLookupCardResultView(r *v1.LookupCardResult) commerceLookupCardResultVO {
	records := make([]commerceCardSummaryVO, 0, len(r.GetRecords()))
	for _, v := range r.GetRecords() {
		records = append(records, commerceCardSummaryView(v))
	}
	return commerceLookupCardResultVO{Records: records}
}

type commerceBatchCardFailureVO struct {
	// ID 对应卡密雪花 ID。
	ID commerceID `json:"id"`
	// Code 对应安全原因编码。
	Code string `json:"code"`
	// Message 对应脱敏失败说明。
	Message string `json:"message"`
}

type commerceBatchCardOperationResultVO struct {
	// SucceededCount 表示实际变更成功条数。
	SucceededCount int32 `json:"succeeded_count"`
	// SkippedCount 表示跳过条数。
	SkippedCount int32 `json:"skipped_count"`
	// SkippedSoldCount 表示因已售保护而跳过的条数。
	SkippedSoldCount int32 `json:"skipped_sold_count"`
	// FailedCount 表示失败或拒绝条数。
	FailedCount int32 `json:"failed_count"`
	// SucceededIDs 表示成功处理的卡密 ID 列表。
	SucceededIDs []commerceID `json:"succeeded_ids"`
	// SkippedIDs 表示跳过的卡密 ID 列表。
	SkippedIDs []commerceID `json:"skipped_ids"`
	// TransferBatchID 表示跨规格转移生成的新审计批次 ID。
	TransferBatchID commerceID `json:"transfer_batch_id,omitempty"`
	// TargetSKUID 表示跨规格转移的目标规格 ID。
	TargetSKUID commerceID `json:"target_sku_id,omitempty"`
	// SourceName 表示跨规格转移批次来源备注。
	SourceName string `json:"source_name,omitempty"`
	// Failures 表示跳过或失败明细（不含卡密明文）。
	Failures []commerceBatchCardFailureVO `json:"failures"`
}

func commerceBatchCardOperationResultView(r *v1.BatchCardOperationResult) commerceBatchCardOperationResultVO {
	succeededIDs := make([]commerceID, 0, len(r.GetSucceededIds()))
	for _, id := range r.GetSucceededIds() {
		succeededIDs = append(succeededIDs, commerceViewID(id))
	}
	skippedIDs := make([]commerceID, 0, len(r.GetSkippedIds()))
	for _, id := range r.GetSkippedIds() {
		skippedIDs = append(skippedIDs, commerceViewID(id))
	}
	failures := make([]commerceBatchCardFailureVO, 0, len(r.GetFailures()))
	for _, f := range r.GetFailures() {
		failures = append(failures, commerceBatchCardFailureVO{
			ID:      commerceViewID(f.GetId()),
			Code:    f.GetCode(),
			Message: f.GetMessage(),
		})
	}
	return commerceBatchCardOperationResultVO{
		SucceededCount:   r.GetSucceededCount(),
		SkippedCount:     r.GetSkippedCount(),
		SkippedSoldCount: r.GetSkippedSoldCount(),
		FailedCount:      r.GetFailedCount(),
		SucceededIDs:     succeededIDs,
		SkippedIDs:       skippedIDs,
		TransferBatchID:  commerceViewID(r.GetTransferBatchId()),
		TargetSKUID:      commerceViewID(r.GetTargetSkuId()),
		SourceName:       r.GetSourceName(),
		Failures:         failures,
	}
}

type commerceAccountVO struct {
	OwnerAccount string `json:"owner_account,omitempty"`
	OwnerName    string `json:"owner_name,omitempty"`
	OwnerStatus  int32  `json:"owner_status,omitempty"`
	// ID 对应安全字段id。
	ID commerceID `json:"id"`
	// OwnerID 对应安全字段owner_id。
	OwnerID commerceID `json:"owner_id"`
	// AssetType 对应安全字段asset_type。
	AssetType string `json:"asset_type"`
	// Available 对应安全字段available。
	Available string `json:"available"`
	// LockVersion 对应安全字段lock_version。
	LockVersion string `json:"lock_version"`
	// Status 对应安全字段status。
	Status int32 `json:"status"`
	// StateRevision 对应安全字段state_revision。
	StateRevision string `json:"state_revision"`
}

func commerceAccountView(r *v1.Account) commerceAccountVO {
	return commerceAccountVO{ID: commerceViewID(r.GetId()), OwnerID: commerceViewID(r.GetOwnerId()), AssetType: r.GetAssetType(), Available: r.GetAvailable(), LockVersion: r.GetLockVersion(), Status: r.GetStatus(), StateRevision: r.GetStateRevision(), OwnerAccount: r.GetOwnerAccount(), OwnerName: r.GetOwnerName(), OwnerStatus: r.GetOwnerStatus()}
}
func commerceAccountListView(r *v1.AccountList) *response.IPage[commerceAccountVO] {
	records := make([]commerceAccountVO, 0, len(r.GetRecords()))
	for _, v := range r.GetRecords() {
		records = append(records, commerceAccountView(v))
	}
	return response.NewIPage(records, r.GetTotal(), int64(r.GetCurrent()), int64(r.GetSize()))
}

type commerceEntryVO struct {
	// ID 对应安全字段id。
	ID commerceID `json:"id"`
	// AccountID 对应安全字段account_id。
	AccountID commerceID `json:"account_id"`
	// AccountRevision 对应安全字段account_revision。
	AccountRevision string `json:"account_revision"`
	// Delta 对应安全字段delta。
	Delta string `json:"delta"`
	// BeforeValue 对应安全字段before_value。
	BeforeValue string `json:"before_value"`
	// AfterValue 对应安全字段after_value。
	AfterValue string `json:"after_value"`
	// SourceType 对应安全字段source_type。
	SourceType string `json:"source_type"`
	// SourceID 对应安全字段source_id。
	SourceID commerceID `json:"source_id"`
	// Reason 对应安全字段reason。
	Reason string `json:"reason"`
	// ReversalOfID 对应安全字段reversal_of_id。
	ReversalOfID commerceID `json:"reversal_of_id"`
	// CreateUser 对应安全字段create_user。
	CreateUser string `json:"create_user"`
	// CreateTime 对应安全字段create_time。
	CreateTime string `json:"create_time"`
	// OrderID 对应关联商品订单ID（直付购买或余额购买场景）。
	OrderID commerceID `json:"order_id"`
}

func commerceEntryView(r *v1.Entry) commerceEntryVO {
	return commerceEntryVO{ID: commerceViewID(r.GetId()), AccountID: commerceViewID(r.GetAccountId()), AccountRevision: r.GetAccountRevision(), Delta: r.GetDelta(), BeforeValue: r.GetBeforeValue(), AfterValue: r.GetAfterValue(), SourceType: r.GetSourceType(), SourceID: commerceViewID(r.GetSourceId()), Reason: r.GetReason(), ReversalOfID: commerceViewID(r.GetReversalOfId()), CreateUser: r.GetCreateUser(), CreateTime: r.GetCreateTime(), OrderID: commerceViewID(r.GetOrderId())}
}
func commerceEntryListView(r *v1.EntryList) *response.IPage[commerceEntryVO] {
	records := make([]commerceEntryVO, 0, len(r.GetRecords()))
	for _, v := range r.GetRecords() {
		records = append(records, commerceEntryView(v))
	}
	return response.NewIPage(records, r.GetTotal(), int64(r.GetCurrent()), int64(r.GetSize()))
}

type commerceOrderVO struct {
	// ID 对应安全字段id。
	ID commerceID `json:"id"`
	// OrderNo 对应安全字段order_no。
	OrderNo string `json:"order_no"`
	// BuyerID 对应安全字段buyer_id。
	BuyerID commerceID `json:"buyer_id"`
	// TotalPoints 对应安全字段total_points。
	TotalPoints string `json:"total_points"`
	// SettlementMethod 对应安全字段settlement_method。
	SettlementMethod string `json:"settlement_method"`
	// Unit 对应安全字段unit。
	Unit string `json:"unit"`
	// Status 对应安全字段status。
	Status int32 `json:"status"`
	// CompletedTime 对应安全字段completed_time。
	CompletedTime string `json:"completed_time"`
	// SettlementStatus 表示积分结算状态。
	SettlementStatus string `json:"settlement_status,omitempty"`
	// FulfillmentStatus 表示订单交付状态。
	FulfillmentStatus string `json:"fulfillment_status,omitempty"`
	// RenewalStatus 表示本人订单的 VPN 续期进度。
	RenewalStatus string `json:"renewal_status,omitempty"`
	// RenewedExpiresAt 是面板确认的实际续期目标。
	RenewedExpiresAt int64 `json:"renewed_expires_at,omitempty"`
	// Reservation 表示 VPN 已确认的预约时段。
	Reservation *commerceReservationVO `json:"reservation,omitempty"`
	// ProductID 表示成交商品ID摘要。
	ProductID commerceID `json:"product_id,omitempty"`
	// SKUID 表示成交规格ID摘要。
	SKUID commerceID `json:"sku_id,omitempty"`
	// ProductName 表示成交商品名摘要。
	ProductName string `json:"product_name,omitempty"`
	// SKUName 表示成交规格名摘要。
	SKUName string `json:"sku_name,omitempty"`
	// Quantity 表示成交份数摘要。
	Quantity int32 `json:"quantity,omitempty"`
	// DeliveryType 表示交付方式摘要。
	DeliveryType string `json:"delivery_type,omitempty"`
	// BuyerAccount 表示买家账号摘要（仅管理端返回）。
	BuyerAccount string `json:"buyer_account,omitempty"`
	// BuyerName 表示买家显示名称（仅管理端返回）。
	BuyerName string `json:"buyer_name,omitempty"`
	// Translations 保存已授权订单引用的名称。
	Translations map[string]translation.Field `json:"translations,omitempty"`
	// FailureCode 表示异常履约故障码摘要（仅管理端返回）。
	FailureCode string `json:"failure_code,omitempty"`
	// CardUsedCount 表示 CARD 订单已标记使用的卡密份数。
	CardUsedCount int32 `json:"card_used_count,omitempty"`
	// Refundable 表示成交时的商品是否支持退换快照。
	Refundable bool `json:"refundable"`
	// BalancePoints 表示订单中实际由余额支付/抵扣的积分。
	BalancePoints string `json:"balance_points,omitempty"`
	// CashPoints 表示订单中由直付现金折算的余额。
	CashPoints string `json:"cash_points,omitempty"`
	// CashAmountFen 表示订单中通过渠道实付的人民币分。
	CashAmountFen string `json:"cash_amount_fen,omitempty"`
	// CashMethod 表示渠道支付方式（ALIPAY、WECHAT 或空串）。
	CashMethod string `json:"cash_method,omitempty"`
	// DirectPurchaseID 表示关联商品直付意图ID。
	DirectPurchaseID commerceID `json:"direct_purchase_id,omitempty"`
	// RechargeID 表示关联收款单ID。
	RechargeID commerceID `json:"recharge_id,omitempty"`
	// CoverURL 表示订单成交时的冻结封面访问路径（历史旧单或无图省略）。
	CoverURL            string                            `json:"cover_url,omitempty"`
	OriginalPoints      string                            `json:"original_points,omitempty"`
	CreditPoints        string                            `json:"credit_points,omitempty"`
	CreditSourceOrderID commerceID                        `json:"credit_source_order_id,omitempty"`
	VPNChangeAction     string                            `json:"vpn_change_action,omitempty"`
	UpgradeCreditLocked bool                              `json:"upgrade_credit_locked,omitempty"`
	Cancelable          bool                              `json:"cancelable,omitempty"`
	CancelAction        string                            `json:"cancel_action,omitempty"`
	CancelBlockedReason string                            `json:"cancel_blocked_reason,omitempty"`
	UpgradeCredit       *commerceUpgradeCreditBreakdownVO `json:"upgrade_credit,omitempty"`
}

type commerceCancelMyVPNOrderResultVO struct {
	OrderID          commerceID `json:"order_id"`
	CancelStatus     string     `json:"cancel_status"`
	SettlementStatus string     `json:"settlement_status"`
	RefundPoints     string     `json:"refund_points"`
	FailureCode      string     `json:"failure_code,omitempty"`
}

func commerceCancelMyVPNOrderResultView(r *v1.CancelMyVPNOrderResult) any {
	return commerceCancelMyVPNOrderResultVO{
		OrderID:          commerceViewID(r.GetOrderId()),
		CancelStatus:     r.GetCancelStatus(),
		SettlementStatus: r.GetSettlementStatus(),
		RefundPoints:     r.GetRefundPoints(),
		FailureCode:      r.GetFailureCode(),
	}
}

type commerceReservationVO struct {
	StartsAt  int64 `json:"starts_at"`
	ExpiresAt int64 `json:"expires_at"`
}

func commerceOrderView(r *v1.Order) commerceOrderVO {
	out := commerceOrderVO{ID: commerceViewID(r.GetId()), OrderNo: r.GetOrderNo(), BuyerID: commerceViewID(r.GetBuyerId()), TotalPoints: r.GetTotalPoints(), SettlementMethod: r.GetSettlementMethod(), Unit: r.GetUnit(), Status: r.GetStatus(), CompletedTime: r.GetCompletedTime(), SettlementStatus: r.GetSettlementStatus(), FulfillmentStatus: r.GetFulfillmentStatus(), RenewalStatus: r.GetRenewalStatus(), ProductID: commerceViewID(r.GetProductId()), SKUID: commerceViewID(r.GetSkuId()), ProductName: r.GetProductName(), SKUName: r.GetSkuName(), Quantity: r.GetQuantity(), DeliveryType: r.GetDeliveryType(), BuyerAccount: r.GetBuyerAccount(), BuyerName: r.GetBuyerName(), FailureCode: r.GetFailureCode(), Translations: translationFieldsView(r.GetTranslations()), CardUsedCount: r.GetCardUsedCount(), Refundable: r.GetRefundable(), BalancePoints: r.GetBalancePoints(), CashPoints: r.GetCashPoints(), CashAmountFen: r.GetCashAmountFen(), CashMethod: r.GetCashMethod(), DirectPurchaseID: commerceViewID(r.GetDirectPurchaseId()), RechargeID: commerceViewID(r.GetRechargeId()), CoverURL: r.GetCoverUrl(), OriginalPoints: r.GetOriginalPoints(), CreditPoints: r.GetCreditPoints(), CreditSourceOrderID: commerceViewID(r.GetCreditSourceOrderId()), VPNChangeAction: r.GetVpnChangeAction(), UpgradeCreditLocked: r.GetUpgradeCreditLocked(), Cancelable: r.GetCancelable(), CancelAction: r.GetCancelAction(), CancelBlockedReason: r.GetCancelBlockedReason(), UpgradeCredit: commerceUpgradeCreditBreakdownView(r.GetUpgradeCredit())}
	if period := r.GetReservation(); period != nil {
		out.Reservation = &commerceReservationVO{StartsAt: period.GetStartsAt(), ExpiresAt: period.GetExpiresAt()}
	}
	out.RenewedExpiresAt = r.GetRenewedExpiresAt()
	return out
}

type commerceOrderBuyerOptionsVO struct {
	// Records 保存字符串 ID 和名称。
	Records []translation.Item `json:"records"`
}

func commerceOrderBuyerOptionsView(r *v1.OrderBuyerOptions) commerceOrderBuyerOptionsVO {
	out := commerceOrderBuyerOptionsVO{Records: make([]translation.Item, 0, len(r.GetRecords()))}
	for _, record := range r.GetRecords() {
		out.Records = append(out.Records, translation.Item{Value: record.GetValue(), Label: record.GetLabel()})
	}
	return out
}

type commerceOrderItemVO struct {
	// ID 对应安全字段id。
	ID commerceID `json:"id"`
	// ProductName 对应安全字段product_name。
	ProductName string `json:"product_name"`
	// SKUName 对应安全字段sku_name。
	SKUName string `json:"sku_name"`
	// SKUCode 对应安全字段sku_code。
	SKUCode string `json:"sku_code"`
	// PointsPrice 对应安全字段points_price。
	PointsPrice string `json:"points_price"`
	// Quantity 对应安全字段quantity。
	Quantity int32 `json:"quantity"`
	// DeliveryType 对应安全字段delivery_type。
	DeliveryType string `json:"delivery_type"`
	// ProductAssetID 对应安全字段product_asset_id。
	ProductAssetID commerceID `json:"product_asset_id"`
	// AssetDisplayName 对应安全字段asset_display_name。
	AssetDisplayName string `json:"asset_display_name"`
	// UsageButtonText 对应安全字段usage_button_text。
	UsageButtonText string `json:"usage_button_text,omitempty"`
	// RedeemURL 对应安全字段redeem_url。
	RedeemURL string `json:"redeem_url,omitempty"`
	// UsageGuide 对应安全字段usage_guide。
	UsageGuide string `json:"usage_guide,omitempty"`
	// ExchangeNotice 是下单时的生效须知快照。
	ExchangeNotice string `json:"exchange_notice"`
	// Refundable 表示成交时的商品是否支持退换快照。
	Refundable bool `json:"refundable"`
	// CardFormat 是下单时生效的卡密格式模板快照。
	CardFormat *commerceCardFormatVO `json:"card_format,omitempty"`
	// CoverURL 是下单时生效的规格或商品封面访问路径快照。
	CoverURL string `json:"cover_url,omitempty"`
}

func commerceOrderItemView(r *v1.OrderItem) commerceOrderItemVO {
	return commerceOrderItemVO{ID: commerceViewID(r.GetId()), ProductName: r.GetProductName(), SKUName: r.GetSkuName(), SKUCode: r.GetSkuCode(), PointsPrice: r.GetPointsPrice(), Quantity: r.GetQuantity(), DeliveryType: r.GetDeliveryType(), ProductAssetID: commerceViewID(r.GetProductAssetId()), AssetDisplayName: r.GetAssetDisplayName(), UsageButtonText: r.GetUsageButtonText(), RedeemURL: r.GetRedeemUrl(), UsageGuide: r.GetUsageGuide(), ExchangeNotice: r.GetExchangeNotice(), Refundable: r.GetRefundable(), CardFormat: commerceCardFormatView(r.GetCardFormat()), CoverURL: r.GetCoverUrl()}
}

type commerceOrderDetailVO struct {
	// Order 对应安全字段order。
	Order commerceOrderVO `json:"order"`
	// Item 对应安全字段item。
	Item commerceOrderItemVO `json:"item"`
	// SettlementID 对应安全字段settlement_id。
	SettlementID commerceID `json:"settlement_id"`
	// AssetEntryID 对应安全字段asset_entry_id。
	AssetEntryID commerceID `json:"asset_entry_id"`
	// Fulfillment 表示业务服务的安全履约状态。
	Fulfillment *commerceFulfillmentVO `json:"fulfillment,omitempty"`
	// AccountID 表示买家积分账户ID（仅管理端返回）。
	AccountID commerceID `json:"account_id,omitempty"`
	// FirstViewedAt 表示卡密首次查看时间摘要（UTC RFC3339Nano）。
	FirstViewedAt string `json:"first_viewed_at"`
	// FirstDownloadedAt 表示资料首次下载时间（UTC RFC3339Nano）。
	FirstDownloadedAt string `json:"first_downloaded_at"`
	// DownloadCount 表示资料累计下载次数。
	DownloadCount int32 `json:"download_count"`
}

type commerceFulfillmentVO struct {
	ID                 commerceID            `json:"id"`
	Status             string                `json:"status"`
	EntitlementVersion commerceEntitlementVO `json:"entitlement_version"`
	FailureCode        string                `json:"failure_code,omitempty"`
}

func commerceOrderDetailView(r *v1.OrderDetail) commerceOrderDetailVO {
	out := commerceOrderDetailVO{Order: commerceOrderView(r.GetOrder()), Item: commerceOrderItemView(r.GetItem()), SettlementID: commerceViewID(r.GetSettlementId()), AssetEntryID: commerceViewID(r.GetAssetEntryId()), AccountID: commerceViewID(r.GetAccountId()), FirstViewedAt: r.GetFirstViewedAt(), FirstDownloadedAt: r.GetFirstDownloadedAt(), DownloadCount: r.GetDownloadCount()}
	if task := r.GetFulfillment(); task != nil {
		out.Fulfillment = &commerceFulfillmentVO{
			ID: commerceViewID(task.GetId()), Status: task.GetStatus(),
			EntitlementVersion: commerceEntitlementView(task.GetEntitlementVersion()), FailureCode: task.GetFailureCode(),
		}
	}
	return out
}

type commerceOrderStatusCountsVO struct {
	All             int64 `json:"all"`
	Delivered       int64 `json:"delivered"`
	Processing      int64 `json:"processing"`
	DispatchPending int64 `json:"dispatch_pending"`
	Uncertain       int64 `json:"uncertain"`
	NotDelivered    int64 `json:"not_delivered"`
}

type commerceOrderPageVO struct {
	Records      []commerceOrderVO            `json:"records"`
	Total        int64                        `json:"total"`
	Size         int64                        `json:"size"`
	Current      int64                        `json:"current"`
	Pages        int64                        `json:"pages"`
	StatusCounts *commerceOrderStatusCountsVO `json:"status_counts,omitempty"`
}

func commerceOrderListView(r *v1.OrderList) *commerceOrderPageVO {
	records := make([]commerceOrderVO, 0, len(r.GetRecords()))
	for _, v := range r.GetRecords() {
		records = append(records, commerceOrderView(v))
	}
	size := int64(r.GetSize())
	total := r.GetTotal()
	var pages int64
	if size > 0 {
		pages = (total + size - 1) / size
	}
	out := &commerceOrderPageVO{
		Records: records,
		Total:   total,
		Size:    size,
		Current: int64(r.GetCurrent()),
		Pages:   pages,
	}
	if sc := r.GetStatusCounts(); sc != nil {
		out.StatusCounts = &commerceOrderStatusCountsVO{
			All:             sc.GetAll(),
			Delivered:       sc.GetDelivered(),
			Processing:      sc.GetProcessing(),
			DispatchPending: sc.GetDispatchPending(),
			Uncertain:       sc.GetUncertain(),
			NotDelivered:    sc.GetNotDelivered(),
		}
	}
	return out
}

type commerceDeliveryUnitVO struct {
	// UnitNo 对应安全字段unit_no。
	UnitNo int32 `json:"unit_no"`
	// DeliveryType 对应安全字段delivery_type。
	DeliveryType string `json:"delivery_type"`
	// CardContent 对应安全字段card_content。
	CardContent string `json:"card_content"`
	// EntitlementID 对应安全字段entitlement_id。
	EntitlementID commerceID `json:"entitlement_id"`
	// BuyerUsedTime 对应安全字段buyer_used_time。
	BuyerUsedTime string `json:"buyer_used_time,omitempty"`
	// FirstViewedAt 表示首次查看/解密卡密时间（UTC RFC3339Nano）。
	FirstViewedAt string `json:"first_viewed_at"`
}

func commerceDeliveryUnitView(r *v1.DeliveryUnit) commerceDeliveryUnitVO {
	return commerceDeliveryUnitVO{UnitNo: r.GetUnitNo(), DeliveryType: r.GetDeliveryType(), CardContent: r.GetCardContent(), EntitlementID: commerceViewID(r.GetEntitlementId()), BuyerUsedTime: r.GetBuyerUsedTime(), FirstViewedAt: r.GetFirstViewedAt()}
}

type commerceDeliveryUsageResultVO struct {
	// OrderID 对应安全字段order_id。
	OrderID commerceID `json:"order_id"`
	// UnitNo 对应安全字段unit_no。
	UnitNo int32 `json:"unit_no"`
	// BuyerUsedTime 对应安全字段buyer_used_time。
	BuyerUsedTime string `json:"buyer_used_time,omitempty"`
	// CardUsedCount 对应安全字段card_used_count。
	CardUsedCount int32 `json:"card_used_count"`
}

func commerceDeliveryUsageResultView(r *v1.DeliveryUsageResult) commerceDeliveryUsageResultVO {
	return commerceDeliveryUsageResultVO{OrderID: commerceViewID(r.GetOrderId()), UnitNo: r.GetUnitNo(), BuyerUsedTime: r.GetBuyerUsedTime(), CardUsedCount: r.GetCardUsedCount()}
}

type commerceMyDeliveryVO struct {
	// OrderID 对应安全字段order_id。
	OrderID commerceID `json:"order_id"`
	// Records 对应安全字段records。
	Records []commerceDeliveryUnitVO `json:"records"`
}

func commerceMyDeliveryView(r *v1.MyDelivery) commerceMyDeliveryVO {
	records := make([]commerceDeliveryUnitVO, 0, len(r.GetRecords()))
	for _, v := range r.GetRecords() {
		records = append(records, commerceDeliveryUnitView(v))
	}
	return commerceMyDeliveryVO{OrderID: commerceViewID(r.GetOrderId()), Records: records}
}

type commerceDownloadResultVO struct {
	// URL 对应安全字段url。
	URL string `json:"url"`
	// ExpiresIn 对应安全字段expires_in。
	ExpiresIn int32 `json:"expires_in"`
	// DisplayName 对应安全字段display_name。
	DisplayName string `json:"display_name"`
}

func commerceDownloadResultView(r *v1.DownloadResult) commerceDownloadResultVO {
	return commerceDownloadResultVO{URL: r.GetUrl(), ExpiresIn: r.GetExpiresIn(), DisplayName: r.GetDisplayName()}
}

type commerceReconcileFindingVO struct {
	// Kind 对应安全字段kind。
	Kind string `json:"kind"`
	// SubjectID 对应安全字段subject_id。
	SubjectID commerceID `json:"subject_id"`
	// Message 对应安全字段message。
	Message string `json:"message"`
}

func commerceReconcileFindingView(r *v1.ReconcileFinding) commerceReconcileFindingVO {
	return commerceReconcileFindingVO{Kind: r.GetKind(), SubjectID: commerceViewID(r.GetSubjectId()), Message: r.GetMessage()}
}

type commerceReconcileResultVO struct {
	// Records 对应安全字段records。
	Records []commerceReconcileFindingVO `json:"records"`
	// Truncated 对应安全字段truncated。
	Truncated bool `json:"truncated"`
	// CheckedAt 对应安全字段checked_at。
	CheckedAt string `json:"checked_at"`
	// NextCursor 对应安全字段next_cursor。
	NextCursor string `json:"next_cursor"`
	// ScannedRoots 对应安全字段scanned_roots。
	ScannedRoots int32 `json:"scanned_roots"`
}

func commerceReconcileResultView(r *v1.ReconcileResult) commerceReconcileResultVO {
	records := make([]commerceReconcileFindingVO, 0, len(r.GetRecords()))
	for _, v := range r.GetRecords() {
		records = append(records, commerceReconcileFindingView(v))
	}
	return commerceReconcileResultVO{Records: records, Truncated: r.GetTruncated(), CheckedAt: r.GetCheckedAt(), NextCursor: r.GetNextCursor(), ScannedRoots: r.GetScannedRoots()}
}

type commerceBatchVersionedItem struct {
	// ID 对应商品主键雪花 ID。
	ID commerceID `json:"id"`
	// LockVersion 对应预期编辑并发版本。
	LockVersion string `json:"lock_version"`
}

// UnmarshalJSON 对批量商品子项执行严格 JSON 校验。
func (r *commerceBatchVersionedItem) UnmarshalJSON(raw []byte) error {
	type alias commerceBatchVersionedItem
	return unmarshalStrictStruct(raw, (*alias)(r))
}

func commerceBatchItemsRPC(items []commerceBatchVersionedItem) ([]*v1.BatchVersionedItem, []string, error) {
	if len(items) < 1 || len(items) > 50 {
		return nil, nil, commerceInvalid()
	}
	out := make([]*v1.BatchVersionedItem, 0, len(items))
	ids := make([]string, 0, len(items))
	seen := make(map[commerceID]bool, len(items))
	for _, item := range items {
		if item.ID <= 0 || !isPositiveDecimalInt(item.LockVersion) || seen[item.ID] {
			return nil, nil, commerceInvalid()
		}
		seen[item.ID] = true
		rawID := item.ID.raw()
		ids = append(ids, rawID)
		out = append(out, &v1.BatchVersionedItem{
			Id:          rawID,
			LockVersion: item.LockVersion,
		})
	}
	return out, ids, nil
}

type commerceBatchSetProductStatusRequest struct {
	commerceStrictRequest
	// Status 对应目标上架状态（2上架或3下架）。
	Status int32 `json:"status"`
	// Items 对应目标商品版本列表。
	Items []commerceBatchVersionedItem `json:"items"`
}

func (r *commerceBatchSetProductStatusRequest) rpc(ctx context.Context) (*v1.BatchSetProductStatusRequest, error) {
	if r.Status != 2 && r.Status != 3 {
		return nil, commerceInvalid()
	}
	items, ids, err := commerceBatchItemsRPC(r.Items)
	if err != nil {
		return nil, err
	}
	auditlog.SetOperationMetadata(ctx, strings.Join(ids, ","), "")
	return &v1.BatchSetProductStatusRequest{Status: r.Status, Items: items}, nil
}

type commerceBatchMoveProductCategoryRequest struct {
	commerceStrictRequest
	// CategoryID 对应目标类目雪花 ID。
	CategoryID commerceID `json:"category_id"`
	// Items 对应目标商品版本列表。
	Items []commerceBatchVersionedItem `json:"items"`
}

func (r *commerceBatchMoveProductCategoryRequest) rpc(ctx context.Context) (*v1.BatchMoveProductCategoryRequest, error) {
	if r.CategoryID <= 0 {
		return nil, commerceInvalid()
	}
	items, ids, err := commerceBatchItemsRPC(r.Items)
	if err != nil {
		return nil, err
	}
	auditlog.SetOperationMetadata(ctx, strings.Join(ids, ","), "")
	return &v1.BatchMoveProductCategoryRequest{CategoryId: r.CategoryID.raw(), Items: items}, nil
}

type commerceBatchDeleteProductsRequest struct {
	commerceStrictRequest
	// Items 对应目标商品版本列表。
	Items []commerceBatchVersionedItem `json:"items"`
}

func (r *commerceBatchDeleteProductsRequest) rpc(ctx context.Context) (*v1.BatchDeleteProductsRequest, error) {
	items, ids, err := commerceBatchItemsRPC(r.Items)
	if err != nil {
		return nil, err
	}
	auditlog.SetOperationMetadata(ctx, strings.Join(ids, ","), "")
	return &v1.BatchDeleteProductsRequest{Items: items}, nil
}

type commerceBatchProductFailureVO struct {
	// ID 对应失败商品雪花 ID。
	ID commerceID `json:"id"`
	// Code 对应安全业务错误码。
	Code int32 `json:"code"`
	// Message 对应脱敏失败说明。
	Message string `json:"message"`
}

type commerceBatchProductMutationResultVO struct {
	// SucceededCount 表示成功条数。
	SucceededCount int32 `json:"succeeded_count"`
	// FailedCount 表示失败条数。
	FailedCount int32 `json:"failed_count"`
	// SucceededIDs 表示成功商品 ID 列表。
	SucceededIDs []commerceID `json:"succeeded_ids"`
	// Failures 表示逐条失败明细列表。
	Failures []commerceBatchProductFailureVO `json:"failures"`
}

func commerceBatchProductMutationResultView(r *v1.BatchProductMutationResult) commerceBatchProductMutationResultVO {
	succeededIDs := make([]commerceID, 0, len(r.GetSucceededIds()))
	for _, id := range r.GetSucceededIds() {
		succeededIDs = append(succeededIDs, commerceViewID(id))
	}
	failures := make([]commerceBatchProductFailureVO, 0, len(r.GetFailures()))
	for _, f := range r.GetFailures() {
		failures = append(failures, commerceBatchProductFailureVO{
			ID:      commerceViewID(f.GetId()),
			Code:    f.GetCode(),
			Message: f.GetMessage(),
		})
	}
	return commerceBatchProductMutationResultVO{
		SucceededCount: r.GetSucceededCount(),
		FailedCount:    r.GetFailedCount(),
		SucceededIDs:   succeededIDs,
		Failures:       failures,
	}
}

func handleListCardBatches(s *svc.ServiceContext) http.HandlerFunc {
	return HandleQueryToGRPC(func() any { return s.CommerceClient }, "商城服务暂不可用", func(r *http.Request) (*v1.InventoryListRequest, error) {
		if err := commerceQuery(r, "current", "size", "product_id", "sku_id"); err != nil {
			return nil, err
		}
		objID := commerceSafeObject(r.URL.Query().Get("sku_id"))
		if objID == "" {
			objID = commerceSafeObject(r.URL.Query().Get("product_id"))
		}
		auditlog.SetOperationMetadata(r.Context(), objID, "")
		current, err := commerceQueryInt(r, "current", 1)
		if err != nil {
			return nil, err
		}
		size, err := commerceQueryInt(r, "size", 20)
		if err != nil {
			return nil, err
		}
		return &v1.InventoryListRequest{Current: current, Size: size, ProductId: r.URL.Query().Get("product_id"), SkuId: r.URL.Query().Get("sku_id")}, nil
	}, commerceCall(func(ctx context.Context, r *v1.InventoryListRequest, opts ...grpc.CallOption) (*v1.BatchList, error) {
		return s.CommerceClient.ListCardBatches(ctx, r, opts...)
	}), commerceBatchListView)
}

func handleImportCards(s *svc.ServiceContext) http.HandlerFunc {
	return withCommerceIdempotencyHeader(HandleJSONToGRPC(func() any { return s.CommerceClient }, "商城服务暂不可用", func(ctx context.Context, r *commerceImportCardsRequest) (*v1.ImportCardsRequest, error) {
		return r.rpc(ctx)
	}, commerceCall(func(ctx context.Context, r *v1.ImportCardsRequest, _ ...grpc.CallOption) (*v1.BatchSummary, error) {
		return s.CommerceClient.ImportCards(ctx, r, rpc.WithoutRetry())
	}), commerceBatchSummaryView))
}

func handleAdjustPoints(s *svc.ServiceContext) http.HandlerFunc {
	return withCommerceIdempotencyHeader(HandleJSONToGRPC(func() any { return s.CommerceClient }, "商城服务暂不可用", func(ctx context.Context, r *commerceAdjustPointsRequest) (*v1.AdjustPointsRequest, error) {
		return r.rpc(ctx)
	}, commerceCall(func(ctx context.Context, r *v1.AdjustPointsRequest, _ ...grpc.CallOption) (*v1.Entry, error) {
		return s.CommerceClient.AdjustPoints(ctx, r, rpc.WithoutRetry())
	}), commerceEntryView))
}

func handleReverseEntry(s *svc.ServiceContext) http.HandlerFunc {
	return withCommerceIdempotencyHeader(HandleJSONToGRPC(func() any { return s.CommerceClient }, "商城服务暂不可用", func(ctx context.Context, r *commerceReverseEntryRequest) (*v1.ReverseEntryRequest, error) {
		return r.rpc(ctx)
	}, commerceCall(func(ctx context.Context, r *v1.ReverseEntryRequest, _ ...grpc.CallOption) (*v1.Entry, error) {
		return s.CommerceClient.ReverseEntry(ctx, r, rpc.WithoutRetry())
	}), commerceEntryView))
}

func handleListShopProducts(s *svc.ServiceContext) http.HandlerFunc {
	return HandleQueryToGRPC(func() any { return s.CommerceClient }, "商城服务暂不可用", func(r *http.Request) (*v1.ProductListRequest, error) {
		if err := commerceQuery(r, "current", "size", "category_id", "keyword", "delivery_type", "sort_by", "only_redeemable"); err != nil {
			return nil, err
		}
		auditlog.SetOperationMetadata(r.Context(), commerceSafeObject(r.URL.Query().Get("category_id")), "")
		current, err := commerceQueryInt(r, "current", 1)
		if err != nil {
			return nil, err
		}
		size, err := commerceQueryInt(r, "size", 20)
		if err != nil {
			return nil, err
		}
		onlyRedeemable, err := commerceQueryBool(r, "only_redeemable")
		if err != nil {
			return nil, err
		}
		return &v1.ProductListRequest{
			Current:        current,
			Size:           size,
			CategoryId:     r.URL.Query().Get("category_id"),
			Keyword:        r.URL.Query().Get("keyword"),
			DeliveryType:   r.URL.Query().Get("delivery_type"),
			SortBy:         r.URL.Query().Get("sort_by"),
			OnlyRedeemable: onlyRedeemable,
		}, nil
	}, commerceCall(func(ctx context.Context, r *v1.ProductListRequest, opts ...grpc.CallOption) (*v1.ProductList, error) {
		return s.CommerceClient.ListShopProducts(ctx, r, opts...)
	}), commerceShopProductListView)
}

func handleListMyEntries(s *svc.ServiceContext) http.HandlerFunc {
	return HandleQueryToGRPC(func() any { return s.CommerceClient }, "商城服务暂不可用", func(r *http.Request) (*v1.EntryListRequest, error) {
		if err := commerceQuery(r, "current", "size", "source_type", "include_direct_pass_through", "direction"); err != nil {
			return nil, err
		}
		current, err := commerceQueryInt(r, "current", 1)
		if err != nil {
			return nil, err
		}
		size, err := commerceQueryInt(r, "size", 20)
		if err != nil {
			return nil, err
		}
		includeDirectPassThrough, err := commerceQueryBool(r, "include_direct_pass_through")
		if err != nil {
			return nil, err
		}
		return &v1.EntryListRequest{Current: current, Size: size, SourceType: r.URL.Query().Get("source_type"), IncludeDirectPassThrough: includeDirectPassThrough, Direction: r.URL.Query().Get("direction")}, nil
	}, commerceCall(func(ctx context.Context, r *v1.EntryListRequest, opts ...grpc.CallOption) (*v1.EntryList, error) {
		return s.CommerceClient.ListMyEntries(ctx, r, opts...)
	}), commerceEntryListView)
}

func handleRedeem(s *svc.ServiceContext) http.HandlerFunc {
	return withCommerceIdempotencyHeader(HandleJSONToGRPC(func() any { return s.CommerceClient }, "商城服务暂不可用", func(ctx context.Context, r *commerceRedeemRequest) (*v1.RedeemRequest, error) {
		return r.rpc(ctx)
	}, commerceCall(func(ctx context.Context, r *v1.RedeemRequest, _ ...grpc.CallOption) (*v1.OrderDetail, error) {
		return s.CommerceClient.Redeem(ctx, r, rpc.WithoutRetry())
	}), commerceOrderDetailView))
}

func handlePreviewShopPurchase(s *svc.ServiceContext) http.HandlerFunc {
	return HandleQueryToGRPC(func() any { return s.CommerceClient }, "商城服务暂不可用", func(r *http.Request) (*v1.ShopPurchasePreviewRequest, error) {
		if err := commerceQuery(r, "sku_id", "preview_only"); err != nil {
			return nil, err
		}
		id := commerceSafeObject(r.URL.Query().Get("sku_id"))
		if id == "" {
			return nil, commerceInvalid()
		}
		previewOnly, err := commerceQueryBool(r, "preview_only")
		if err != nil {
			return nil, err
		}
		auditlog.SetOperationMetadata(r.Context(), id, "")
		return &v1.ShopPurchasePreviewRequest{SkuId: id, PreviewOnly: previewOnly}, nil
	}, commerceCall(func(ctx context.Context, r *v1.ShopPurchasePreviewRequest, opts ...grpc.CallOption) (*v1.ShopPurchasePreview, error) {
		return s.CommerceClient.PreviewShopPurchase(ctx, r, opts...)
	}), commercePurchasePreviewView)
}

func handleListMyOrders(s *svc.ServiceContext) http.HandlerFunc {
	return HandleQueryToGRPC(func() any { return s.CommerceClient }, "商城服务暂不可用", func(r *http.Request) (*v1.OrderListRequest, error) {
		if err := commerceQuery(r, "current", "size", "order_no", "from_time", "to_time", "fulfillment_status", "settlement_method"); err != nil {
			return nil, err
		}
		current, err := commerceQueryInt(r, "current", 1)
		if err != nil {
			return nil, err
		}
		size, err := commerceQueryInt(r, "size", 20)
		if err != nil {
			return nil, err
		}
		return &v1.OrderListRequest{Current: current, Size: size, OrderNo: r.URL.Query().Get("order_no"), FromTime: r.URL.Query().Get("from_time"), ToTime: r.URL.Query().Get("to_time"), FulfillmentStatus: r.URL.Query().Get("fulfillment_status"), SettlementMethod: r.URL.Query().Get("settlement_method")}, nil
	}, commerceCall(func(ctx context.Context, r *v1.OrderListRequest, opts ...grpc.CallOption) (*v1.OrderList, error) {
		return s.CommerceClient.ListMyOrders(ctx, r, opts...)
	}), commerceOrderListView)
}

func handleBatchSetProductStatus(s *svc.ServiceContext) http.HandlerFunc {
	return HandleJSONToGRPC(func() any { return s.CommerceClient }, "商城服务暂不可用", func(ctx context.Context, r *commerceBatchSetProductStatusRequest) (*v1.BatchSetProductStatusRequest, error) {
		return r.rpc(ctx)
	}, commerceCall(func(ctx context.Context, r *v1.BatchSetProductStatusRequest, _ ...grpc.CallOption) (*v1.BatchProductMutationResult, error) {
		return s.CommerceClient.BatchSetProductStatus(ctx, r, rpc.WithoutRetry())
	}), commerceBatchProductMutationResultView)
}

func handleBatchMoveProductCategory(s *svc.ServiceContext) http.HandlerFunc {
	return HandleJSONToGRPC(func() any { return s.CommerceClient }, "商城服务暂不可用", func(ctx context.Context, r *commerceBatchMoveProductCategoryRequest) (*v1.BatchMoveProductCategoryRequest, error) {
		return r.rpc(ctx)
	}, commerceCall(func(ctx context.Context, r *v1.BatchMoveProductCategoryRequest, _ ...grpc.CallOption) (*v1.BatchProductMutationResult, error) {
		return s.CommerceClient.BatchMoveProductCategory(ctx, r, rpc.WithoutRetry())
	}), commerceBatchProductMutationResultView)
}

func handleBatchDeleteProducts(s *svc.ServiceContext) http.HandlerFunc {
	return HandleJSONToGRPC(func() any { return s.CommerceClient }, "商城服务暂不可用", func(ctx context.Context, r *commerceBatchDeleteProductsRequest) (*v1.BatchDeleteProductsRequest, error) {
		return r.rpc(ctx)
	}, commerceCall(func(ctx context.Context, r *v1.BatchDeleteProductsRequest, _ ...grpc.CallOption) (*v1.BatchProductMutationResult, error) {
		return s.CommerceClient.BatchDeleteProducts(ctx, r, rpc.WithoutRetry())
	}), commerceBatchProductMutationResultView)
}
