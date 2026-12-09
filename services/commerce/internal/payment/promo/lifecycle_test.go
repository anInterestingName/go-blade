package promo

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	gormlogger "gorm.io/gorm/logger"
)

func setupPromoLifecycleSQLiteDB(t *testing.T) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{Logger: gormlogger.Default.LogMode(gormlogger.Silent)})
	require.NoError(t, err)
	pool, err := db.DB()
	require.NoError(t, err)
	pool.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = pool.Close() })
	for _, p := range []gorm.Plugin{tenant.NewTenantPlugin(), database.NewAuditPlugin(), database.NewDataScopePlugin()} {
		require.NoError(t, db.Use(p))
	}

	ddls := []string{
		`CREATE TABLE blade_commerce_promo_campaign (
			id INTEGER PRIMARY KEY,
			scene TEXT NOT NULL,
			name TEXT NOT NULL,
			benefit_type TEXT NOT NULL,
			apply_pricing_mode TEXT NOT NULL,
			discount_fen INTEGER NOT NULL DEFAULT 0,
			discount_bps INTEGER NOT NULL DEFAULT 0,
			max_discount_fen INTEGER NOT NULL DEFAULT 0,
			bonus_points INTEGER NOT NULL DEFAULT 0,
			bonus_bps INTEGER NOT NULL DEFAULT 0,
			max_bonus_points INTEGER NOT NULL DEFAULT 0,
			min_order_amount_fen INTEGER NOT NULL DEFAULT 0,
			min_payable_fen INTEGER NOT NULL DEFAULT 100,
			allow_stack_tier_bonus BOOLEAN NOT NULL DEFAULT true,
			allow_epay BOOLEAN NOT NULL DEFAULT true,
			total_quota INTEGER NOT NULL DEFAULT 0,
			reserved_count INTEGER NOT NULL DEFAULT 0,
			used_count INTEGER NOT NULL DEFAULT 0,
			late_committed_count INTEGER NOT NULL DEFAULT 0,
			per_user_limit INTEGER NOT NULL DEFAULT 1,
			valid_from DATETIME NOT NULL,
			valid_to DATETIME NOT NULL,
			campaign_state TEXT NOT NULL,
			lock_version INTEGER NOT NULL DEFAULT 1,
			tenant_id TEXT NOT NULL,
			create_user INTEGER NOT NULL DEFAULT 0,
			create_dept INTEGER NOT NULL DEFAULT 0,
			create_time DATETIME NOT NULL,
			update_user INTEGER NOT NULL DEFAULT 0,
			update_time DATETIME NOT NULL,
			status INTEGER NOT NULL DEFAULT 1,
			is_deleted INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE blade_commerce_promo_batch (
			id INTEGER PRIMARY KEY,
			campaign_id INTEGER NOT NULL,
			source_name TEXT NOT NULL,
			create_mode TEXT NOT NULL,
			code_prefix TEXT NOT NULL DEFAULT '',
			code_count INTEGER NOT NULL,
			request_id TEXT NOT NULL,
			batch_state TEXT NOT NULL,
			tenant_id TEXT NOT NULL,
			create_user INTEGER NOT NULL DEFAULT 0,
			create_dept INTEGER NOT NULL DEFAULT 0,
			create_time DATETIME NOT NULL,
			update_user INTEGER NOT NULL DEFAULT 0,
			update_time DATETIME NOT NULL,
			status INTEGER NOT NULL DEFAULT 1,
			is_deleted INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE blade_commerce_promo_code (
			id INTEGER PRIMARY KEY,
			campaign_id INTEGER NOT NULL,
			batch_id INTEGER NOT NULL,
			normalized_code TEXT NOT NULL,
			display_code TEXT NOT NULL,
			max_uses INTEGER NOT NULL DEFAULT 0,
			per_user_limit INTEGER,
			reserved_count INTEGER NOT NULL DEFAULT 0,
			used_count INTEGER NOT NULL DEFAULT 0,
			late_committed_count INTEGER NOT NULL DEFAULT 0,
			expires_at DATETIME,
			code_state TEXT NOT NULL,
			tenant_id TEXT NOT NULL,
			create_user INTEGER NOT NULL DEFAULT 0,
			create_dept INTEGER NOT NULL DEFAULT 0,
			create_time DATETIME NOT NULL,
			update_user INTEGER NOT NULL DEFAULT 0,
			update_time DATETIME NOT NULL,
			status INTEGER NOT NULL DEFAULT 1,
			is_deleted INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE blade_commerce_promo_usage (
			id INTEGER PRIMARY KEY,
			scene TEXT NOT NULL,
			campaign_id INTEGER NOT NULL,
			batch_id INTEGER NOT NULL,
			code_id INTEGER NOT NULL,
			user_id INTEGER NOT NULL,
			biz_ref_type TEXT NOT NULL,
			biz_ref_id INTEGER NOT NULL,
			state TEXT NOT NULL,
			original_amount_fen INTEGER NOT NULL,
			discount_amount_fen INTEGER NOT NULL DEFAULT 0,
			payable_amount_fen INTEGER NOT NULL,
			promo_bonus_points INTEGER NOT NULL DEFAULT 0,
			benefit_snapshot_json TEXT NOT NULL DEFAULT '',
			release_reason TEXT NOT NULL DEFAULT '',
			reserved_at DATETIME NOT NULL,
			committed_at DATETIME,
			released_at DATETIME,
			tenant_id TEXT NOT NULL,
			create_time DATETIME NOT NULL,
			update_time DATETIME NOT NULL
		)`,
		`CREATE UNIQUE INDEX uk_c_promo_usage_active_reserve ON blade_commerce_promo_usage (tenant_id, user_id, scene) WHERE state = 'RESERVED'`,
	}
	for _, ddl := range ddls {
		require.NoError(t, db.Exec(ddl).Error)
	}
	return db
}

// TestLoadForCheckoutAndReserveUsageLockVersionDrift 验证只读加载优惠快照无锁、lock_version 漂移拦截 48206 及停用/名额不足细化错误。
func TestLoadForCheckoutAndReserveUsageLockVersionDrift(t *testing.T) {
	db := setupPromoLifecycleSQLiteDB(t)
	ctx := jwt.WithClaims(
		database.WithDataScope(tenant.WithTenant(context.Background(), "shop"), database.DataScope{Type: database.DataScopeAll}),
		&jwt.BladeClaims{TenantID: "shop", UserID: 301, DeptID: 10, Category: jwt.TokenTypeAccess},
	)
	now := time.Now().UTC().Truncate(time.Millisecond)

	campID := snowflake.ID(1001)
	batchID := snowflake.ID(2001)
	codeID := snowflake.ID(3001)

	require.NoError(t, db.Exec(`INSERT INTO blade_commerce_promo_campaign
		(id,scene,name,benefit_type,apply_pricing_mode,discount_fen,min_order_amount_fen,min_payable_fen,allow_stack_tier_bonus,allow_epay,total_quota,reserved_count,used_count,late_committed_count,per_user_limit,valid_from,valid_to,campaign_state,lock_version,tenant_id,create_user,create_dept,create_time,update_user,update_time,status,is_deleted)
		VALUES (?, 'RECHARGE', '锁版本漂移测试', 'CASH_OFF', 'ALL', 500, 1000, 100, true, true, 1, 0, 0, 0, 1, ?, ?, 'ACTIVE', 1, 'shop', 1, 1, ?, 1, ?, 1, 0)`,
		campID, now.Add(-time.Hour), now.Add(time.Hour), now, now).Error)
	require.NoError(t, db.Exec(`INSERT INTO blade_commerce_promo_batch
		(id,campaign_id,source_name,create_mode,code_prefix,code_count,request_id,batch_state,tenant_id,create_user,create_dept,create_time,update_user,update_time,status,is_deleted)
		VALUES (?, ?, '测试', 'CUSTOM', '', 1, ?, 'ACTIVE', 'shop', 1, 1, ?, 1, ?, 1, 0)`,
		batchID, campID, strings.Repeat("r", 16), now, now).Error)
	require.NoError(t, db.Exec(`INSERT INTO blade_commerce_promo_code
		(id,campaign_id,batch_id,normalized_code,display_code,max_uses,reserved_count,used_count,late_committed_count,code_state,tenant_id,create_user,create_dept,create_time,update_user,update_time,status,is_deleted)
		VALUES (?, ?, ?, 'DRIFT2026', 'DRIFT-2026', 1, 0, 0, 0, 'ACTIVE', 'shop', 1, 1, ?, 1, ?, 1, 0)`,
		codeID, campID, batchID, now, now).Error)

	var lockQueries int
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:promo_load_nolock", func(tx *gorm.DB) {
		if _, ok := tx.Statement.Clauses["FOR"]; ok {
			_ = clause.Locking{}
			lockQueries++
		}
	}))

	sess, err := domain.Open(ctx, db, "shop")
	require.NoError(t, err)

	// 1. LoadForCheckout 只读加载快照不加行锁。
	snap, err := LoadForCheckout(sess, "DRIFT2026")
	require.NoError(t, err)
	require.Zero(t, lockQueries, "LoadForCheckout 不应对活动或码加行锁")
	require.EqualValues(t, 1, snap.Campaign.LockVersion)

	pricing, err := EvaluatePricing(PricingInput{
		Campaign:          snap.Campaign,
		Code:              snap.Code,
		BatchState:        snap.BatchState,
		Now:               now,
		PricingMode:       PricingScopePackage,
		Channel:           channel.WeChat,
		OriginalAmountFen: 5000,
		BasePoints:        5000,
	})
	require.NoError(t, err)

	assertReserveErrCode := func(wantCode int) {
		t.Helper()
		err := sess.Transaction(ctx, func(tx *domain.Session) error {
			_, e := ReserveUsage(tx, snap, snowflake.ID(301), snowflake.NextID(), pricing, now)
			return e
		})
		var ce *xerr.CodeError
		require.ErrorAs(t, err, &ce)
		require.Equal(t, wantCode, ce.Code)
	}

	// 2. 活动规则发生并发更新导致 lock_version 漂移（1 -> 2）-> 必须拦截返回 CommerceSaleChanged (48206)。
	require.NoError(t, db.Exec("UPDATE blade_commerce_promo_campaign SET lock_version = 2 WHERE id = ?", campID).Error)
	assertReserveErrCode(xerr.CommerceSaleChanged)

	// 3. 活动被并发暂停（campaign_state = 'PAUSED'）-> 返回 CommercePromoInvalid (48223)。
	require.NoError(t, db.Exec("UPDATE blade_commerce_promo_campaign SET campaign_state = 'PAUSED' WHERE id = ?", campID).Error)
	assertReserveErrCode(xerr.CommercePromoInvalid)

	// 4. 恢复 ACTIVE 且 lock_version = 1，但活动配额已被抢光 -> 返回 CommercePromoExhausted (48225)。
	require.NoError(t, db.Exec("UPDATE blade_commerce_promo_campaign SET campaign_state = 'ACTIVE', lock_version = 1, reserved_count = 1 WHERE id = ?", campID).Error)
	assertReserveErrCode(xerr.CommercePromoExhausted)

	// 5. 活动有余量但优惠码已被作废（code_state = 'REVOKED'）-> 返回 CommercePromoInvalid (48223)，且活动事务整体回滚 reserved_count 保持 0。
	require.NoError(t, db.Exec("UPDATE blade_commerce_promo_campaign SET reserved_count = 0 WHERE id = ?", campID).Error)
	require.NoError(t, db.Exec("UPDATE blade_commerce_promo_code SET code_state = 'REVOKED' WHERE id = ?", codeID).Error)
	assertReserveErrCode(xerr.CommercePromoInvalid)

	var campReserved int32
	require.NoError(t, db.Table("blade_commerce_promo_campaign").Select("reserved_count").Where("id = ?", campID).Scan(&campReserved).Error)
	require.Zero(t, campReserved)

	// 6. 优惠码余量不足 -> 返回 CommercePromoExhausted (48225)。
	require.NoError(t, db.Exec("UPDATE blade_commerce_promo_code SET code_state = 'ACTIVE', reserved_count = 1 WHERE id = ?", codeID).Error)
	assertReserveErrCode(xerr.CommercePromoExhausted)

	// 7. 条件全部满足 -> 成功预留，活动与码 reserved_count 均递增为 1，写入 RESERVED 使用记录。
	require.NoError(t, db.Exec("UPDATE blade_commerce_promo_code SET reserved_count = 0 WHERE id = ?", codeID).Error)
	var usageID snowflake.ID
	err = sess.Transaction(ctx, func(tx *domain.Session) error {
		var rErr error
		usageID, rErr = ReserveUsage(tx, snap, snowflake.ID(301), snowflake.NextID(), pricing, now)
		return rErr
	})
	require.NoError(t, err)
	require.NotZero(t, usageID)
	require.NoError(t, db.Table("blade_commerce_promo_campaign").Select("reserved_count").Where("id = ?", campID).Scan(&campReserved).Error)
	require.EqualValues(t, 1, campReserved)
}
