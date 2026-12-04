// Package fulfillment 提供通用内网履约客户端及交付方接入能力。
package fulfillment

import v1 "github.com/go-blade/api/proto/fulfillment/v1"

// SettledPurchase 是商城运维导出的一条已扣款且未冲正的成交凭据。
type SettledPurchase struct {
	// TenantID 限定成交归属租户。
	TenantID string `json:"tenant_id"`
	// FulfillmentID 是原始履约任务 ID。
	FulfillmentID string `json:"fulfillment_id"`
	// OrderID 是关联订单 ID。
	OrderID string `json:"order_id"`
	// BuyerID 是原始买家 ID。
	BuyerID string `json:"buyer_id"`
	// ProductID 来自不可变成交订单项。
	ProductID string `json:"product_id"`
	// VersionID 来自原始履约快照。
	VersionID string `json:"version_id"`
	// ResourceID 是已交付订单返回的原始订阅 ID。
	ResourceID string `json:"resource_id,omitempty"`
	// Reservation 保存交付方曾确认的待生效时段。
	Reservation *v1.Reservation `json:"reservation,omitempty"`
}
