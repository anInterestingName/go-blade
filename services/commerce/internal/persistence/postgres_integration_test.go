//go:build integration

// Package persistence 验证 PostgreSQL 目录写入、关联行锁与租户隔离。
package persistence

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-blade/pkg/migration/testkit"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm/clause"
)

// TestPostgreSQLCommercePersistence 验证目录写入契约和并发删除。
func TestPostgreSQLCommercePersistence(t *testing.T) {
	dir := filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	t.Run("隔离与关联", func(t *testing.T) {
		db := testkit.PostgreSQLDatabase(t, dir)
		exerciseWriteContract(t, db)
		exerciseFacts(t, db)
	})
	t.Run("版本竞争与删除", func(t *testing.T) {
		exerciseConcurrentCASAndDeletedParent(t, testkit.PostgreSQLDatabase(t, dir))
	})
	t.Run("新增SKU等待父商品行锁", func(t *testing.T) {
		db := testkit.PostgreSQLDatabase(t, dir)
		ctx := actorContext("shop", 7, 81)
		store := New(db, "shop")
		category := model.Category{Name: "锁测试"}
		require.NoError(t, store.Create(ctx, &category))
		product := model.Product{CategoryID: category.ID, Code: "locked", Name: "待删除商品", DeliveryType: model.DeliveryCard}
		require.NoError(t, store.Create(ctx, &product))

		blocker := db.WithContext(ctx).Begin()
		require.NoError(t, blocker.Error)
		defer blocker.Rollback()
		var locked model.Product
		// 外键检查的 KEY SHARE 与 NO KEY UPDATE 兼容。这里仅关联检查的 UPDATE 锁会等待。
		require.NoError(t, blocker.Clauses(clause.Locking{Strength: "NO KEY UPDATE"}).
			Where("tenant_id = ? AND id = ?", "shop", product.ID).Take(&locked).Error)
		waitCtx, cancel := context.WithTimeout(ctx, 400*time.Millisecond)
		defer cancel()
		sku := model.SKU{ProductID: product.ID, Code: "new", Name: "SKU", PointsPrice: 1}
		require.ErrorIs(t, store.Create(waitCtx, &sku), context.DeadlineExceeded)
		require.NoError(t, New(blocker, "shop").DeleteCatalog(ctx, &locked))
		require.NoError(t, blocker.Commit().Error)
		require.ErrorIs(t, store.Create(ctx, &sku), ErrReference)
	})
}
