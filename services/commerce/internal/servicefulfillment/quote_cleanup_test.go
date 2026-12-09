package servicefulfillment

import (
	"context"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/pkg/database"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

// TestCleanupExpiredUpgradeQuotes 验证仅清理本租户过期超过 24 小时且未消费的升档报价单。
func TestCleanupExpiredUpgradeQuotes(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{
		Logger: database.NewGormLogger(0, gormlogger.Error),
	})
	require.NoError(t, err)
	pool, err := db.DB()
	require.NoError(t, err)
	pool.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = pool.Close() })

	ddl := `CREATE TABLE blade_commerce_upgrade_quote (
		id INTEGER PRIMARY KEY,
		quote_token TEXT NOT NULL,
		buyer_id INTEGER NOT NULL,
		product_id INTEGER NOT NULL,
		sku_id INTEGER NOT NULL,
		sale_revision INTEGER NOT NULL,
		version_id TEXT NOT NULL,
		source_subscription_id INTEGER NOT NULL,
		source_order_id INTEGER NOT NULL DEFAULT 0,
		source_tier INTEGER NOT NULL,
		target_tier INTEGER NOT NULL,
		source_starts_at INTEGER NOT NULL,
		source_expires_at INTEGER NOT NULL,
		source_quota_bytes INTEGER NOT NULL,
		source_used_bytes INTEGER NOT NULL,
		original_points INTEGER NOT NULL,
		credit_points INTEGER NOT NULL,
		payable_points INTEGER NOT NULL,
		detail_json TEXT NOT NULL DEFAULT '',
		quoted_at DATETIME NOT NULL,
		expires_at DATETIME NOT NULL,
		consumed_order_id INTEGER,
		tenant_id TEXT NOT NULL,
		create_user INTEGER NOT NULL DEFAULT 0,
		create_dept INTEGER NOT NULL DEFAULT 0,
		create_time DATETIME NOT NULL,
		update_user INTEGER NOT NULL DEFAULT 0,
		update_time DATETIME NOT NULL,
		status INTEGER NOT NULL DEFAULT 1,
		is_deleted INTEGER NOT NULL DEFAULT 0
	)`
	require.NoError(t, db.Exec(ddl).Error)

	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	insertQuote := func(id int64, tenantID string, expiresAt time.Time, consumed *int64) {
		require.NoError(t, db.Exec(`INSERT INTO blade_commerce_upgrade_quote (
			id, quote_token, buyer_id, product_id, sku_id, sale_revision, version_id,
			source_subscription_id, source_order_id, source_tier, target_tier,
			source_starts_at, source_expires_at, source_quota_bytes, source_used_bytes,
			original_points, credit_points, payable_points, detail_json,
			quoted_at, expires_at, consumed_order_id, tenant_id, create_time, update_time
		) VALUES (?, ?, 1, 2, 3, 1, 'v1', 4, 5, 1, 2, 100, 200, 1000, 0, 300, 100, 200, '{}', ?, ?, ?, ?, ?, ?)`,
			id, "tok_"+string(rune('a'+id%20))+"_"+tenantID+"_"+expiresAt.Format("150405")+string(rune('0'+id%10)),
			expiresAt.Add(-5*time.Minute), expiresAt, consumed, tenantID, expiresAt, expiresAt).Error)
	}
	consumedOrder := int64(8888)
	// 1. 应被清理：本租户、未消费、expires_at < now - 24h
	insertQuote(1, "shop", now.Add(-25*time.Hour), nil)
	insertQuote(2, "shop", now.Add(-48*time.Hour), nil)
	// 2. 不得清理：本租户、已过 5m TTL 但未满 24h 宽限期（直付回调兜底需要）
	insertQuote(3, "shop", now.Add(-23*time.Hour), nil)
	// 3. 不得清理：未过期
	insertQuote(4, "shop", now.Add(3*time.Minute), nil)
	// 4. 不得清理：已消费
	insertQuote(5, "shop", now.Add(-72*time.Hour), &consumedOrder)
	// 5. 不得清理：其他租户
	insertQuote(6, "other", now.Add(-72*time.Hour), nil)

	deleted, err := Worker{DB: db, Tenant: "shop"}.CleanupExpiredUpgradeQuotes(context.Background(), now)
	require.NoError(t, err)
	require.EqualValues(t, 2, deleted)

	var remaining []int64
	require.NoError(t, db.Table("blade_commerce_upgrade_quote").Order("id ASC").Pluck("id", &remaining).Error)
	require.Equal(t, []int64{3, 4, 5, 6}, remaining)
}
