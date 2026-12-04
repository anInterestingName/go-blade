// Package persistence 提供整批卡密的显式受控写入，避免5000行重复锁父对象。
package persistence

import (
	"context"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/services/commerce/internal/model"
	"time"
)

// CreateCards 在调用者已锁商品与SKU、已创建批次的事务内一次写入完整批次。
// 所有卡必须引用同一批次与SKU；ID、租户和审计元数据由服务端重新确定。
func (s *Store) CreateCards(ctx context.Context, cards []model.Card) error {
	actor, err := s.actor(ctx)
	if err != nil {
		return err
	}
	if len(cards) < 1 || len(cards) > 5000 {
		return ErrInvalidWrite
	}
	if err := s.checkReferences(ctx, &cards[0]); err != nil {
		return err
	}
	first := cards[0]
	now := time.Now().UTC().Truncate(time.Millisecond)
	for j := range cards {
		c := &cards[j]
		if c.SKUID != first.SKUID || c.BatchID != first.BatchID || c.OrderItemID != nil || c.SoldTime != nil || len(c.Ciphertext) < 28 || c.KeyVersion == "" || len(c.ContentHash) != 64 || (c.TenantID != "" && c.TenantID != actor.TenantID) {
			return ErrInvalidWrite
		}
		c.ID = snowflake.NextID()
		c.TenantID = actor.TenantID
		c.CreateUser = snowflake.ID(actor.UserID)
		c.CreateDept = snowflake.ID(actor.DeptID)
		c.UpdateUser = snowflake.ID(actor.UserID)
		c.CreateTime = now
		c.UpdateTime = now
		c.Status = model.CardAvailable
		c.IsDeleted = 0
	}
	return s.db.WithContext(database.WithSensitiveSQL(ctx)).CreateInBatches(&cards, 250).Error
}
