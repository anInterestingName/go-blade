package recharge

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type promoCheckoutSettingsStub struct {
	*directPaySettingsStub
	promoEnabled bool
}

func (s *promoCheckoutSettingsStub) GetBool(ctx context.Context, def settings.Definition, mode settings.ReadMode) (settings.BoolResult, error) {
	if def.Key == v1.PromoRechargeEnabled.Key {
		return settings.BoolResult{Value: s.promoEnabled, Version: 1}, nil
	}
	return s.directPaySettingsStub.GetBool(ctx, def, mode)
}

func installPromoTablesSQLite(t *testing.T, db *gorm.DB) {
	t.Helper()
	ddls := []string{
		`CREATE TABLE IF NOT EXISTS blade_commerce_promo_campaign (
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
		`CREATE TABLE IF NOT EXISTS blade_commerce_promo_batch (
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
		`CREATE TABLE IF NOT EXISTS blade_commerce_promo_code (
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
		`CREATE TABLE IF NOT EXISTS blade_commerce_promo_usage (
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
		`CREATE UNIQUE INDEX IF NOT EXISTS uk_c_promo_usage_active_reserve ON blade_commerce_promo_usage (tenant_id, user_id, scene) WHERE state = 'RESERVED'`,
	}
	for _, ddl := range ddls {
		require.NoError(t, db.Exec(ddl).Error)
	}
}

// TestCheckoutPromoAdapterOutsideTxAndLockVersionDrift 验证 Checkout 将适配器构造移出事务锁外，且活动 lock_version 并发漂移时精确拦截为 48206。
func TestCheckoutPromoAdapterOutsideTxAndLockVersionDrift(t *testing.T) {
	svc, db, _, adapterStub := setupDirectCheckoutFixture(t)
	installPromoTablesSQLite(t, db)
	svc.Configuration.Settings = &promoCheckoutSettingsStub{
		directPaySettingsStub: newDirectPaySettingsStub(true, true),
		promoEnabled:          true,
	}

	now := time.Now().UTC().Truncate(time.Millisecond)
	adminCtx := database.WithDataScope(directPayBuyerCtx(901), database.DataScope{Type: database.DataScopeAll})
	pkg, err := svc.Configuration.SaveRechargePackage(adminCtx, &v1.SaveRechargePackageRequest{
		Name: "50元档", AmountFen: "5000", Points: "5000", Enabled: true, Revision: "0",
	})
	require.NoError(t, err)

	campID := snowflake.ID(7001)
	batchID := snowflake.ID(7002)
	codeID := snowflake.ID(7003)
	require.NoError(t, db.Exec(`INSERT INTO blade_commerce_promo_campaign
		(id,scene,name,benefit_type,apply_pricing_mode,discount_fen,min_order_amount_fen,min_payable_fen,allow_stack_tier_bonus,allow_epay,total_quota,reserved_count,used_count,late_committed_count,per_user_limit,valid_from,valid_to,campaign_state,lock_version,tenant_id,create_user,create_dept,create_time,update_user,update_time,status,is_deleted)
		VALUES (?, 'RECHARGE', '直连立减', 'CASH_OFF', 'ALL', 500, 1000, 100, true, true, 10, 0, 0, 0, 2, ?, ?, 'ACTIVE', 1, 'shop', 1, 1, ?, 1, ?, 1, 0)`,
		campID, now.Add(-time.Hour), now.Add(time.Hour), now, now).Error)
	require.NoError(t, db.Exec(`INSERT INTO blade_commerce_promo_batch
		(id,campaign_id,source_name,create_mode,code_prefix,code_count,request_id,batch_state,tenant_id,create_user,create_dept,create_time,update_user,update_time,status,is_deleted)
		VALUES (?, ?, '测试', 'CUSTOM', '', 1, ?, 'ACTIVE', 'shop', 1, 1, ?, 1, ?, 1, 0)`,
		batchID, campID, strings.Repeat("c", 16), now, now).Error)
	require.NoError(t, db.Exec(`INSERT INTO blade_commerce_promo_code
		(id,campaign_id,batch_id,normalized_code,display_code,max_uses,reserved_count,used_count,late_committed_count,code_state,tenant_id,create_user,create_dept,create_time,update_user,update_time,status,is_deleted)
		VALUES (?, ?, ?, 'SAVE500', 'SAVE-500', 10, 0, 0, 0, 'ACTIVE', 'shop', 1, 1, ?, 1, ?, 1, 0)`,
		codeID, campID, batchID, now, now).Error)

	var orderCreatedWhenAdapterCalled atomic.Bool
	var adapterCalls atomic.Int32
	var routeFieldsObserved map[string]string
	svc.NewAdapter = func(mc channel.Merchant) (channel.Adapter, error) {
		adapterCalls.Add(1)
		var existingCount int64
		if qErr := db.WithContext(adminCtx).Table("blade_commerce_recharge_order").
			Where("tenant_id = 'shop' AND request_id = ?", "checkout_promo_outside_tx_01").
			Count(&existingCount).Error; qErr == nil && existingCount > 0 {
			orderCreatedWhenAdapterCalled.Store(true)
		}
		routeFieldsObserved = mc.Fields
		return adapterStub, nil
	}

	// 1. 正常使用优惠码下单：s.adapter(preRoute) 必须在开启事务落库前完成，且字段使用后立即清零。
	buyerCtx := directPayBuyerCtx(910)
	out, err := svc.Checkout(buyerCtx, &v1.CheckoutRechargeRequest{
		PricingMode:       PricingModePackage,
		PackageId:         pkg.Id,
		PackageRevision:   pkg.Revision,
		Method:            channel.Alipay,
		Terminal:          channel.Desktop,
		RequestId:         "checkout_promo_outside_tx_01",
		PromoCode:         "SAVE-500",
		ExpectedAmountFen: "4500",
		ExpectedPoints:    "5000",
	})
	require.NoError(t, err)
	require.Equal(t, "4500", out.Order.AmountFen)
	require.EqualValues(t, 1, adapterCalls.Load())
	require.False(t, orderCreatedWhenAdapterCalled.Load(), "s.adapter(preRoute) 必须在事务落库前完成")
	require.Empty(t, routeFieldsObserved, "route.Fields 凭据明文使用后必须立即清除")

	// 2. 模拟事务末期预占前活动 lock_version 发生并发漂移：必须阻断建单并返回 48206 (CommerceSaleChanged)。
	var driftInjected atomic.Bool
	driftInjected.Store(true)
	require.NoError(t, db.Callback().Update().Before("gorm:update").Register("test:inject_campaign_drift", func(tx *gorm.DB) {
		if tx.Statement.Table == "blade_commerce_promo_campaign" && driftInjected.CompareAndSwap(true, false) {
			_, _ = tx.Statement.ConnPool.ExecContext(tx.Statement.Context,
				"UPDATE blade_commerce_promo_campaign SET lock_version = lock_version + 1 WHERE id = ?", campID)
		}
	}))

	buyer2Ctx := directPayBuyerCtx(911)
	_, err = svc.Checkout(buyer2Ctx, &v1.CheckoutRechargeRequest{
		PricingMode:       PricingModePackage,
		PackageId:         pkg.Id,
		PackageRevision:   pkg.Revision,
		Method:            channel.Alipay,
		Terminal:          channel.Desktop,
		RequestId:         "checkout_promo_drift_02",
		PromoCode:         "SAVE-500",
		ExpectedAmountFen: "4500",
		ExpectedPoints:    "5000",
	})
	assertCommerceCode(t, err, xerr.CommerceSaleChanged)
	require.EqualValues(t, 2, adapterCalls.Load())

	var orderCount int64
	require.NoError(t, db.WithContext(adminCtx).Table("blade_commerce_recharge_order").
		Where("tenant_id = 'shop' AND request_id = ?", "checkout_promo_drift_02").
		Count(&orderCount).Error)
	require.Zero(t, orderCount)
}

func setupPromoCheckoutFixture(t *testing.T) (Service, *gorm.DB, *directPayAdapterStub, *v1.RechargePackage, snowflake.ID, snowflake.ID) {
	t.Helper()
	svc, db, _, adapterStub := setupDirectCheckoutFixture(t)
	installPromoTablesSQLite(t, db)
	svc.Configuration.Settings = &promoCheckoutSettingsStub{
		directPaySettingsStub: newDirectPaySettingsStub(true, true),
		promoEnabled:          true,
	}

	now := time.Now().UTC().Truncate(time.Millisecond)
	adminCtx := database.WithDataScope(directPayBuyerCtx(901), database.DataScope{Type: database.DataScopeAll})
	pkg, err := svc.Configuration.SaveRechargePackage(adminCtx, &v1.SaveRechargePackageRequest{
		Name: "50元档", AmountFen: "5000", Points: "5000", Enabled: true, Revision: "0",
	})
	require.NoError(t, err)

	campID := snowflake.ID(7101)
	batchID := snowflake.ID(7102)
	codeID := snowflake.ID(7103)
	require.NoError(t, db.Exec(`INSERT INTO blade_commerce_promo_campaign
		(id,scene,name,benefit_type,apply_pricing_mode,discount_fen,min_order_amount_fen,min_payable_fen,allow_stack_tier_bonus,allow_epay,total_quota,reserved_count,used_count,late_committed_count,per_user_limit,valid_from,valid_to,campaign_state,lock_version,tenant_id,create_user,create_dept,create_time,update_user,update_time,status,is_deleted)
		VALUES (?, 'RECHARGE', '直连立减', 'CASH_OFF', 'ALL', 500, 1000, 100, true, true, 10, 0, 0, 0, 2, ?, ?, 'ACTIVE', 1, 'shop', 1, 1, ?, 1, ?, 1, 0)`,
		campID, now.Add(-time.Hour), now.Add(time.Hour), now, now).Error)
	require.NoError(t, db.Exec(`INSERT INTO blade_commerce_promo_batch
		(id,campaign_id,source_name,create_mode,code_prefix,code_count,request_id,batch_state,tenant_id,create_user,create_dept,create_time,update_user,update_time,status,is_deleted)
		VALUES (?, ?, '测试', 'CUSTOM', '', 1, ?, 'ACTIVE', 'shop', 1, 1, ?, 1, ?, 1, 0)`,
		batchID, campID, strings.Repeat("d", 16), now, now).Error)
	require.NoError(t, db.Exec(`INSERT INTO blade_commerce_promo_code
		(id,campaign_id,batch_id,normalized_code,display_code,max_uses,reserved_count,used_count,late_committed_count,code_state,tenant_id,create_user,create_dept,create_time,update_user,update_time,status,is_deleted)
		VALUES (?, ?, ?, 'SAVE500', 'SAVE-500', 10, 0, 0, 0, 'ACTIVE', 'shop', 1, 1, ?, 1, ?, 1, 0)`,
		codeID, campID, batchID, now, now).Error)

	return svc, db, adapterStub, pkg, campID, codeID
}

func assertZeroCheckoutAndPromoState(t *testing.T, db *gorm.DB, campID, codeID snowflake.ID) {
	t.Helper()
	var rechargeCnt, paymentCnt, usageCnt, campReserved, codeReserved int64
	require.NoError(t, db.Table("blade_commerce_recharge_order").Where("tenant_id = 'shop'").Count(&rechargeCnt).Error)
	require.NoError(t, db.Table("blade_commerce_payment_order").Where("tenant_id = 'shop'").Count(&paymentCnt).Error)
	require.NoError(t, db.Table("blade_commerce_promo_usage").Where("tenant_id = 'shop'").Count(&usageCnt).Error)
	require.NoError(t, db.Table("blade_commerce_promo_campaign").Select("reserved_count").Where("id = ?", campID).Take(&campReserved).Error)
	require.NoError(t, db.Table("blade_commerce_promo_code").Select("reserved_count").Where("id = ?", codeID).Take(&codeReserved).Error)
	require.Zero(t, rechargeCnt, "不得落库孤儿充值单")
	require.Zero(t, paymentCnt, "不得落库孤儿支付单")
	require.Zero(t, usageCnt, "不得落库孤儿优惠码占坑记录")
	require.Zero(t, campReserved, "活动 reserved_count 不得泄漏")
	require.Zero(t, codeReserved, "优惠码 reserved_count 不得泄漏")
}

// TestCheckoutAdapterErrorNoOrphanOrderOrPromoLeak 验证 s.adapter 报错时 0 订单落库、0 优惠码占坑泄漏。
func TestCheckoutAdapterErrorNoOrphanOrderOrPromoLeak(t *testing.T) {
	svc, db, _, pkg, campID, codeID := setupPromoCheckoutFixture(t)
	var txEntered atomic.Bool
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:adapter_err_tx_probe", func(tx *gorm.DB) {
		if _, inTx := tx.Statement.ConnPool.(gorm.TxCommitter); inTx {
			txEntered.Store(true)
		}
	}))

	var fieldsCleared map[string]string
	svc.NewAdapter = func(mc channel.Merchant) (channel.Adapter, error) {
		fieldsCleared = mc.Fields
		return nil, errors.New("synthetic rsa key parse failure")
	}

	buyerCtx := directPayBuyerCtx(920)
	_, err := svc.Checkout(buyerCtx, &v1.CheckoutRechargeRequest{
		PricingMode:       PricingModePackage,
		PackageId:         pkg.Id,
		PackageRevision:   pkg.Revision,
		Method:            channel.Alipay,
		Terminal:          channel.Desktop,
		RequestId:         "checkout_adapter_fail_0001",
		PromoCode:         "SAVE-500",
		ExpectedAmountFen: "4500",
		ExpectedPoints:    "5000",
	})
	assertCommerceCode(t, err, xerr.CommerceUnavailable)
	require.False(t, txEntered.Load(), "s.adapter 失败时不得开启写事务")
	require.Empty(t, fieldsCleared, "s.adapter 失败后也必须清零 route.Fields")
	assertZeroCheckoutAndPromoState(t, db, campID, codeID)
}

// TestCheckoutNoAESGCMDecryptInsideTransactionAndLockShare 验证事务内零 AES-GCM 解密调用且 LockActiveRouteMeta 保持 FOR SHARE 串行契约。
func TestCheckoutNoAESGCMDecryptInsideTransactionAndLockShare(t *testing.T) {
	svc, db, adapterStub, pkg, _, _ := setupPromoCheckoutFixture(t)

	var inTx atomic.Bool
	var validateCallsTotal atomic.Int32
	var validateCallsInTx atomic.Int32
	var credSelectedCipherInTx atomic.Bool
	type lockRecord struct {
		table    string
		strength string
	}
	var locksInTx []lockRecord

	origValidate := svc.Configuration.ValidateCredentials
	svc.Configuration.ValidateCredentials = func(ch, mRef, aRef string, fields map[string]string) error {
		validateCallsTotal.Add(1)
		if inTx.Load() {
			validateCallsInTx.Add(1)
		}
		if origValidate != nil {
			return origValidate(ch, mRef, aRef, fields)
		}
		return nil
	}

	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:checkout_no_decrypt_in_tx", func(tx *gorm.DB) {
		_, txActive := tx.Statement.ConnPool.(gorm.TxCommitter)
		if !txActive {
			return
		}
		inTx.Store(true)
		if tx.Statement.Table == "blade_commerce_payment_credential" {
			for _, sel := range tx.Statement.Selects {
				if strings.Contains(sel, "ciphertext") {
					credSelectedCipherInTx.Store(true)
				}
			}
			if len(tx.Statement.Selects) == 0 {
				credSelectedCipherInTx.Store(true)
			}
		}
		if c, ok := tx.Statement.Clauses["FOR"]; ok {
			if locking, ok := c.Expression.(clause.Locking); ok {
				locksInTx = append(locksInTx, lockRecord{
					table:    tx.Statement.Table,
					strength: locking.Strength,
				})
			}
		}
	}))
	require.NoError(t, db.Callback().Row().After("gorm:row").Register("test:checkout_tx_exit_reset", func(tx *gorm.DB) {
		if _, txActive := tx.Statement.ConnPool.(gorm.TxCommitter); !txActive {
			inTx.Store(false)
		}
	}))

	buyerCtx := directPayBuyerCtx(921)
	out, err := svc.Checkout(buyerCtx, &v1.CheckoutRechargeRequest{
		PricingMode:       PricingModePackage,
		PackageId:         pkg.Id,
		PackageRevision:   pkg.Revision,
		Method:            channel.Alipay,
		Terminal:          channel.Desktop,
		RequestId:         "checkout_no_decrypt_tx_001",
		PromoCode:         "SAVE-500",
		ExpectedAmountFen: "4500",
		ExpectedPoints:    "5000",
	})
	require.NoError(t, err)
	require.Equal(t, "4500", out.Order.AmountFen)
	require.EqualValues(t, 1, adapterStub.calls.Load())
	require.EqualValues(t, 1, validateCallsTotal.Load(), "事务外 preRoute 仅应解密校验一次")
	require.Zero(t, validateCallsInTx.Load(), "事务内绝对不允许触发 AES-GCM 解密与凭据校验")
	require.False(t, credSelectedCipherInTx.Load(), "事务内 LockActiveRouteMeta 不得读取密文列")
	require.Contains(t, locksInTx, lockRecord{table: "blade_commerce_payment_binding", strength: "SHARE"})
	require.Contains(t, locksInTx, lockRecord{table: "blade_commerce_payment_merchant", strength: "SHARE"})
}

// TestCheckoutRouteMetaDriftBetweenPreReadAndTxLock 验证预读与事务 FOR SHARE 之间商户/凭据漂移或停用时安全拒绝且不建孤儿单。
func TestCheckoutRouteMetaDriftBetweenPreReadAndTxLock(t *testing.T) {
	t.Run("credential_and_merchant_revision_drift", func(t *testing.T) {
		svc, db, adapterStub, pkg, campID, codeID := setupPromoCheckoutFixture(t)
		var driftOnce atomic.Bool
		driftOnce.Store(true)
		require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:inject_cred_drift", func(tx *gorm.DB) {
			if _, inTx := tx.Statement.ConnPool.(gorm.TxCommitter); !inTx {
				return
			}
			if tx.Statement.Table == "blade_commerce_asset_account" && driftOnce.CompareAndSwap(true, false) {
				_, _ = tx.Statement.ConnPool.ExecContext(tx.Statement.Context,
					"UPDATE blade_commerce_payment_merchant SET revision = revision + 1 WHERE tenant_id = 'shop'")
			}
		}))

		buyerCtx := directPayBuyerCtx(922)
		_, err := svc.Checkout(buyerCtx, &v1.CheckoutRechargeRequest{
			PricingMode:       PricingModePackage,
			PackageId:         pkg.Id,
			PackageRevision:   pkg.Revision,
			Method:            channel.Alipay,
			Terminal:          channel.Desktop,
			RequestId:         "checkout_route_drift_0001",
			PromoCode:         "SAVE-500",
			ExpectedAmountFen: "4500",
			ExpectedPoints:    "5000",
		})
		assertCommerceCode(t, err, xerr.CommerceConflict)
		require.Zero(t, adapterStub.calls.Load(), "路由元数据漂移回滚后不得调用渠道 Checkout")
		assertZeroCheckoutAndPromoState(t, db, campID, codeID)
	})

	t.Run("merchant_disabled_concurrently", func(t *testing.T) {
		svc, db, adapterStub, pkg, campID, codeID := setupPromoCheckoutFixture(t)
		var disableOnce atomic.Bool
		disableOnce.Store(true)
		require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:inject_merchant_disable", func(tx *gorm.DB) {
			if _, inTx := tx.Statement.ConnPool.(gorm.TxCommitter); !inTx {
				return
			}
			if tx.Statement.Table == "blade_commerce_asset_account" && disableOnce.CompareAndSwap(true, false) {
				_, _ = tx.Statement.ConnPool.ExecContext(tx.Statement.Context,
					"UPDATE blade_commerce_payment_merchant SET status = 2 WHERE tenant_id = 'shop'")
			}
		}))

		buyerCtx := directPayBuyerCtx(923)
		_, err := svc.Checkout(buyerCtx, &v1.CheckoutRechargeRequest{
			PricingMode:       PricingModePackage,
			PackageId:         pkg.Id,
			PackageRevision:   pkg.Revision,
			Method:            channel.Alipay,
			Terminal:          channel.Desktop,
			RequestId:         "checkout_merchant_disable_01",
			PromoCode:         "SAVE-500",
			ExpectedAmountFen: "4500",
			ExpectedPoints:    "5000",
		})
		assertCommerceCode(t, err, xerr.CommerceRechargeUnavailable)
		require.Zero(t, adapterStub.calls.Load(), "商户并发停用回滚后不得调用渠道 Checkout")
		assertZeroCheckoutAndPromoState(t, db, campID, codeID)
	})
}
