// Package persistence 提供批量交付事实的显式受控写入，消除逐行子事务与 N+1 引用校验。
package persistence

import (
	"context"
	"time"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/services/commerce/internal/model"
	"gorm.io/gorm"
)

const deliveryBatchChunkSize = 500

// CreateDeliveries 在调用者已开启的事务内完成单次父级订单项/订单与卡密/权益引用校验及批量写入，不开启嵌套子事务。
func (s *Store) CreateDeliveries(ctx context.Context, deliveries []model.Delivery) error {
	ctx = database.WithSensitiveSQL(ctx)
	actor, err := s.actor(ctx)
	if err != nil {
		return err
	}
	if len(deliveries) < 1 || len(deliveries) > 5000 {
		return ErrInvalidWrite
	}

	first := deliveries[0]
	if first.OrderItemID <= 0 || (first.DeliveryType != model.DeliveryCard && first.DeliveryType != model.DeliveryFile) {
		return ErrInvalidWrite
	}

	var item model.OrderItem
	if err := s.reference(ctx, first.OrderItemID, &item); err != nil {
		return err
	}
	if item.DeliveryType != first.DeliveryType {
		return ErrReference
	}
	var order model.Order
	if err := s.reference(ctx, item.OrderID, &order); err != nil {
		return err
	}

	cardIDs := make([]snowflake.ID, 0, len(deliveries))
	entitlementIDs := make([]snowflake.ID, 0, len(deliveries))
	seenCards := make(map[snowflake.ID]struct{}, len(deliveries))
	seenEntitlements := make(map[snowflake.ID]struct{}, len(deliveries))
	allNilTimes := true
	now := time.Now().UTC().Truncate(time.Millisecond)

	for j := range deliveries {
		d := &deliveries[j]
		if d.OrderItemID != first.OrderItemID ||
			d.DeliveryType != first.DeliveryType ||
			d.UnitNo <= 0 ||
			(d.TenantID != "" && d.TenantID != actor.TenantID) {
			return ErrInvalidWrite
		}
		switch d.DeliveryType {
		case model.DeliveryCard:
			if d.CardID == nil || *d.CardID <= 0 || d.EntitlementID != nil {
				return ErrInvalidWrite
			}
			if _, dup := seenCards[*d.CardID]; dup {
				return ErrInvalidWrite
			}
			seenCards[*d.CardID] = struct{}{}
			cardIDs = append(cardIDs, *d.CardID)
		case model.DeliveryFile:
			if d.EntitlementID == nil || *d.EntitlementID <= 0 || d.CardID != nil {
				return ErrInvalidWrite
			}
			if _, dup := seenEntitlements[*d.EntitlementID]; dup {
				return ErrInvalidWrite
			}
			seenEntitlements[*d.EntitlementID] = struct{}{}
			entitlementIDs = append(entitlementIDs, *d.EntitlementID)
		}
		if d.BuyerUsedTime != nil || d.FirstViewedAt != nil {
			allNilTimes = false
		}
		if d.ID == 0 {
			d.ID = snowflake.NextID()
		}
		if d.ID <= 0 {
			return ErrInvalidWrite
		}
		d.TenantID = actor.TenantID
		d.CreateUser = snowflake.ID(actor.UserID)
		d.CreateDept = snowflake.ID(actor.DeptID)
		d.CreateTime = now
	}

	lock := ""
	if s.db.Dialector.Name() == database.DriverPostgres {
		lock = " FOR SHARE"
	}

	for start := 0; start < len(cardIDs); start += deliveryBatchChunkSize {
		end := min(start+deliveryBatchChunkSize, len(cardIDs))
		chunk := cardIDs[start:end]
		var cards []model.Card
		if err := s.db.WithContext(ctx).Raw(
			"SELECT id, sku_id, status, order_item_id FROM blade_commerce_card WHERE tenant_id = ? AND is_deleted = 0 AND id IN ?"+lock,
			s.operatingTenant, chunk,
		).Scan(&cards).Error; err != nil {
			return err
		}
		if len(cards) != len(chunk) {
			return ErrReference
		}
		for _, card := range cards {
			if card.OrderItemID == nil || *card.OrderItemID != first.OrderItemID || card.Status != model.CardSold || card.SKUID != item.SKUID {
				return ErrReference
			}
		}
	}

	for start := 0; start < len(entitlementIDs); start += deliveryBatchChunkSize {
		end := min(start+deliveryBatchChunkSize, len(entitlementIDs))
		chunk := entitlementIDs[start:end]
		var entitlements []model.Entitlement
		if err := s.db.WithContext(ctx).Raw(
			"SELECT id, order_item_id FROM blade_commerce_entitlement WHERE tenant_id = ? AND is_deleted = 0 AND id IN ?"+lock,
			s.operatingTenant, chunk,
		).Scan(&entitlements).Error; err != nil {
			return err
		}
		if len(entitlements) != len(chunk) {
			return ErrReference
		}
		for _, entitlement := range entitlements {
			if entitlement.OrderItemID != first.OrderItemID {
				return ErrReference
			}
		}
	}

	db := s.db.WithContext(ctx).Session(&gorm.Session{SkipDefaultTransaction: true})
	if s.db.Dialector.Name() == database.DriverPostgres && allNilTimes {
		db = db.Omit("buyer_used_time", "first_viewed_at")
	}
	return db.CreateInBatches(&deliveries, 250).Error
}
