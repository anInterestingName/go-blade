// Package servicefulfillment 管理业务服务的持久任务、重投与结果核对。
package servicefulfillment

import (
	"context"
	"time"

	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/services/commerce/internal/config"
	"github.com/go-blade/services/commerce/internal/model"
	"gorm.io/gorm"
)

// SettledVPNPurchases 读取指定买家的 VPN 原始成交、交付和未冲正扣款。
func SettledVPNPurchases(ctx context.Context, db *gorm.DB, tenantID string, buyerID int64) ([]fulfillment.SettledPurchase, error) {
	var rows []struct {
		model.FulfillmentTask
		ProductID string
	}
	err := db.WithContext(database.WithSensitiveSQL(ctx)).Table("blade_commerce_fulfillment_task AS f").
		Select("f.*, i.product_id").
		Joins("JOIN blade_commerce_order AS o ON o.id = f.order_id AND o.tenant_id = f.tenant_id AND o.buyer_id = f.buyer_id AND o.is_deleted = 0").
		Joins("JOIN blade_commerce_order_item AS i ON i.order_id = o.id AND i.tenant_id = o.tenant_id AND i.delivery_type = 'SERVICE' AND i.quantity = f.quantity AND (i.total_points = o.original_points OR (o.original_points = 0 AND i.total_points = o.total_points))").
		Joins("JOIN blade_commerce_settlement AS s ON s.order_id = o.id AND s.tenant_id = o.tenant_id AND s.amount = o.total_points AND s.method = 'POINTS' AND s.unit = 'POINT'").
		Joins("LEFT JOIN blade_commerce_asset_entry AS e ON e.id = s.asset_entry_id AND e.tenant_id = s.tenant_id AND e.source_type = 'REDEMPTION' AND e.source_id = o.id AND e.delta = -s.amount").
		Joins("LEFT JOIN blade_commerce_asset_account AS a ON a.id = e.account_id AND a.tenant_id = e.tenant_id AND a.owner_id = f.buyer_id AND a.asset_type = 'POINTS' AND a.is_deleted = 0").
		Where("f.tenant_id = ? AND f.buyer_id = ? AND f.provider_code = ? AND f.quantity = 1 AND f.state IN ?",
			tenantID, buyerID, config.VPNProviderCode, []int32{int32(fulfillment.Delivered), int32(fulfillment.Processing)}).
		Where("((s.amount > 0 AND s.asset_entry_id IS NOT NULL AND e.id IS NOT NULL AND a.id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM blade_commerce_asset_entry AS r WHERE r.tenant_id = e.tenant_id AND r.reversal_of_id = e.id)) OR (s.amount = 0 AND s.asset_entry_id IS NULL AND o.vpn_change_action = 'upgrade' AND o.credit_points = o.original_points AND o.original_points > 0))").
		Order("f.id").Scan(&rows).Error
	if err != nil {
		return nil, err
	}
	out := make([]fulfillment.SettledPurchase, 0, len(rows))
	for _, row := range rows {
		proof := fulfillment.SettledPurchase{TenantID: tenantID, BuyerID: row.BuyerID.String(), OrderID: row.OrderID.String(),
			FulfillmentID: row.ID.String(), ProductID: row.ProductID, VersionID: row.VersionID}
		if row.State == int32(fulfillment.Delivered) {
			proof.ResourceID = row.ResourceID
		} else {
			var period *fv1.Reservation
			if err := readTaskSnapshotField(row.DisplayJSON, reservationField, &period); err != nil {
				return nil, err
			}
			if period == nil {
				continue
			}
			proof.Reservation = period
		}
		out = append(out, proof)
	}
	return out, nil
}

// WakeVPNPurchasePoll 提前回查一条既有预约，不修改商城结算或交付结果。
func WakeVPNPurchasePoll(ctx context.Context, db *gorm.DB, tenantID string, buyerID, fulfillmentID int64) error {
	now := time.Now().UTC()
	return db.WithContext(database.WithSensitiveSQL(ctx)).Model(&model.FulfillmentTask{}).
		Where("tenant_id = ? AND buyer_id = ? AND id = ? AND provider_code = ? AND state = ? AND next_attempt > ?",
			tenantID, buyerID, fulfillmentID, config.VPNProviderCode, int32(fulfillment.Processing), now).
		Updates(map[string]any{"next_attempt": now, "update_time": now}).Error
}
