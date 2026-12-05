//go:build integration

// Package schema 验证充值迁移的数据兼容性和 PostgreSQL 约束。
package schema

import (
	"os"
	"path/filepath"
	"testing"
	"testing/fstest"

	cv1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/migration"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// TestPostgreSQLPaymentRechargeUpgrade 比较两条部署路径并验证账本与支付约束。
func TestPostgreSQLPaymentRechargeUpgrade(t *testing.T) {
	ctx := t.Context()
	dir := filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	upgrade := newPostgresFixture(t).admin
	fresh := newPostgresFixture(t).admin
	files, err := migration.NewRunner(upgrade, os.DirFS(dir)).Discover()
	require.NoError(t, err)
	previous := fstest.MapFS{}
	for _, file := range files {
		if file.Version <= "000011" {
			previous[file.FileName] = &fstest.MapFile{Data: []byte(file.SQL)}
		}
	}
	applied, err := migration.NewRunner(upgrade, previous).Up(ctx)
	require.NoError(t, err)
	require.Contains(t, applied, "000011")

	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_asset_account
		(id,owner_id,asset_type,available,lock_version,tenant_id,create_time,update_time)
		VALUES (1,101,'POINTS',6,4,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP),
		       (2,102,'POINTS',0,0,'other',LOCALTIMESTAMP,LOCALTIMESTAMP),
		       (3,103,'POINTS',0,0,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_asset_entry
		(id,account_id,account_revision,delta,before_value,after_value,source_type,source_id,reason,reversal_of_id,tenant_id,create_time)
		VALUES (1,1,1,10,0,10,'MANUAL',1,'期初',NULL,'shop',LOCALTIMESTAMP),
		       (2,1,2,-4,10,6,'REDEMPTION',2,'兑换',NULL,'shop',LOCALTIMESTAMP),
		       (3,1,3,1,6,7,'MANUAL',3,'调账',NULL,'shop',LOCALTIMESTAMP),
		       (4,1,4,-1,7,6,'REVERSAL',3,'冲正',3,'shop',LOCALTIMESTAMP)`)
	require.NoError(t, ApplyPostgreSQL(ctx, upgrade, dir))
	require.NoError(t, ApplyPostgreSQL(ctx, fresh, dir))
	upgraded, err := inspectPostgreSQL(ctx, upgrade)
	require.NoError(t, err)
	initialized, err := inspectPostgreSQL(ctx, fresh)
	require.NoError(t, err)
	require.Equal(t, initialized, upgraded)

	var available int64
	require.NoError(t, upgrade.Raw("SELECT available FROM blade_commerce_asset_account WHERE tenant_id = 'shop' AND id = 1").Scan(&available).Error)
	require.EqualValues(t, 6, available)
	var historical []string
	require.NoError(t, upgrade.Raw("SELECT source_type FROM blade_commerce_asset_entry WHERE tenant_id = 'shop' ORDER BY id").Scan(&historical).Error)
	require.Equal(t, []string{"MANUAL", "REDEMPTION", "MANUAL", "REVERSAL"}, historical)
	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_asset_entry
		(id,account_id,account_revision,delta,before_value,after_value,source_type,source_id,reason,reversal_of_id,tenant_id,create_time)
		VALUES (5,1,5,4,6,10,'REVERSAL',5,'兑换冲正',2,'shop',LOCALTIMESTAMP),
		       (6,1,6,1,10,11,'MANUAL',6,'继续调账',NULL,'shop',LOCALTIMESTAMP),
		       (7,1,7,-1,11,10,'REDEMPTION',7,'继续兑换',NULL,'shop',LOCALTIMESTAMP),
		       (8,1,8,10,10,20,'RECHARGE',31,'充值',NULL,'shop',LOCALTIMESTAMP),
		       (9,1,9,-10,20,10,'REFUND_HOLD',51,'退款占用',NULL,'shop',LOCALTIMESTAMP),
		       (10,1,10,10,10,20,'REFUND_RELEASE',51,'退款恢复',9,'shop',LOCALTIMESTAMP)`)
	verifyPostgresSQLState(t, upgrade.Exec(`INSERT INTO blade_commerce_asset_entry
		(id,account_id,account_revision,delta,before_value,after_value,source_type,source_id,reason,tenant_id,create_time)
		VALUES (11,1,11,10,20,30,'RECHARGE',31,'重复入账','shop',LOCALTIMESTAMP)`).Error, "23505")
	verifyPostgresSQLState(t, upgrade.Exec(`INSERT INTO blade_commerce_asset_entry
		(id,account_id,account_revision,delta,before_value,after_value,source_type,source_id,reason,tenant_id,create_time)
		VALUES (12,3,1,10,0,10,'RECHARGE',31,'重复入账至其他账户','shop',LOCALTIMESTAMP)`).Error, "23505")
	verifyPostgresSQLState(t, upgrade.Exec(`UPDATE blade_commerce_asset_entry SET reversal_of_id = NULL WHERE id = 10 AND tenant_id = 'shop'`).Error, "23514")
	verifyPostgresSQLState(t, upgrade.Exec(`UPDATE blade_commerce_asset_entry SET delta = -10 WHERE id = 8 AND tenant_id = 'shop'`).Error, "23514")
	verifyPostgresSQLState(t, upgrade.Exec(`UPDATE blade_commerce_asset_entry SET reversal_of_id = 8 WHERE id = 10 AND tenant_id = 'shop'`).Error, "23514")
	verifyPostgresSQLState(t, upgrade.Exec(`UPDATE blade_commerce_asset_entry SET source_id = 52, delta = 11 WHERE id = 10 AND tenant_id = 'shop'`).Error, "23514")

	testPostgreSQLPaymentConstraints(t, upgrade)
}

// TestPostgreSQLPaymentActionMenu 验证精确权限可在现有页面下授予，且迁移不改变角色授权。
func TestPostgreSQLPaymentActionMenu(t *testing.T) {
	dir := filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	db := newPostgresFixture(t).admin
	require.NoError(t, ApplyPostgreSQL(t.Context(), db, dir))
	for permission, parentPath := range map[string]string{
		cv1.PermissionPaymentSettingsView:     "/commerce/settings",
		cv1.PermissionPaymentSettingsEdit:     "/commerce/settings",
		cv1.PermissionMyRecharge:              "/commerce/my-assets",
		cv1.PermissionRechargeView:            "/commerce/orders",
		cv1.PermissionRechargeRefund:          "/commerce/orders",
		cv1.PermissionPaymentReconcileView:    "/commerce/reconciliation",
		cv1.PermissionPaymentReconcileResolve: "/commerce/reconciliation",
		cv1.PermissionPromoView:               "/commerce/promo-codes",
		cv1.PermissionPromoEdit:               "/commerce/promo-codes",
		cv1.PermissionPromoCodeGenerate:       "/commerce/promo-codes",
		cv1.PermissionPromoCodeExport:         "/commerce/promo-codes",
	} {
		var path string
		var grants int
		err := db.Raw(`SELECT p.path, COUNT(rm.id)
			FROM blade_menu AS m JOIN blade_menu AS p ON p.id = m.parent_id
			LEFT JOIN blade_role_menu AS rm ON rm.menu_id = m.id
			WHERE m.action = ? AND m.category = 2 AND m.status = 1 AND m.is_deleted = 0
			GROUP BY m.id, p.path`, permission).Row().Scan(&path, &grants)
		require.NoError(t, err)
		require.Equal(t, parentPath, path)
		require.Zero(t, grants)
	}

	var retiredStatus, retiredDeleted int
	err := db.Raw(`SELECT status, is_deleted FROM blade_menu WHERE id = 1123598815738681408`).Row().Scan(&retiredStatus, &retiredDeleted)
	require.NoError(t, err)
	require.Zero(t, retiredStatus)
	require.Equal(t, 1, retiredDeleted)

	var retiredRoleGrants, retiredTopMenuLinks int
	require.NoError(t, db.Raw(`SELECT COUNT(*) FROM blade_role_menu WHERE menu_id = 1123598815738681408`).Row().Scan(&retiredRoleGrants))
	require.NoError(t, db.Raw(`SELECT COUNT(*) FROM blade_top_menu_setting WHERE menu_id = 1123598815738681408`).Row().Scan(&retiredTopMenuLinks))
	var promoCode, promoPath, promoComponent string
	var promoCategory, promoStatus, promoDeleted int
	err = db.Raw(`SELECT code, path, component, category, status, is_deleted FROM blade_menu WHERE id = 1123598815738681420`).
		Row().Scan(&promoCode, &promoPath, &promoComponent, &promoCategory, &promoStatus, &promoDeleted)
	require.NoError(t, err)
	require.Equal(t, "promoCodes", promoCode)
	require.Equal(t, "/commerce/promo-codes", promoPath)
	require.Equal(t, "views/commerce/promo-codes", promoComponent)
	require.Equal(t, 1, promoCategory)
	require.Equal(t, 1, promoStatus)
	require.Zero(t, promoDeleted)

	var promoRoleGrants int
	require.NoError(t, db.Raw(`SELECT COUNT(*) FROM blade_role_menu WHERE menu_id BETWEEN 1123598815738681420 AND 1123598815738681424`).Row().Scan(&promoRoleGrants))
	require.Zero(t, promoRoleGrants)
}

// TestPostgreSQLSettingsMenuMerge 验证从 000015 升级至 000016 的存量角色菜单可达性补齐、最小权限边界、1408 逻辑下线及与空库初始化一致性。
func TestPostgreSQLSettingsMenuMerge(t *testing.T) {
	ctx := t.Context()
	dir := filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	upgrade := newPostgresFixture(t).admin
	fresh := newPostgresFixture(t).admin
	files, err := migration.NewRunner(upgrade, os.DirFS(dir)).Discover()
	require.NoError(t, err)
	previous := fstest.MapFS{}
	for _, file := range files {
		if file.Version <= "000015" {
			previous[file.FileName] = &fstest.MapFile{Data: []byte(file.SQL)}
		}
	}
	applied, err := migration.NewRunner(upgrade, previous).Up(ctx)
	require.NoError(t, err)
	require.Contains(t, applied, "000015")

	// Role A (900001): 仅持有 1408 + 1401 + 1402（无 1327、1328、1329）
	// Role B (900002): 已持有 1327 + 1328 + 1408 + 1401（升级后不得重复插入 1327）
	postgresMustExec(t, upgrade, `INSERT INTO blade_role_menu (id, role_id, menu_id) VALUES
		(990000000000000001, 900001, 1123598815738681408),
		(990000000000000002, 900001, 1123598815738681401),
		(990000000000000003, 900001, 1123598815738681402),
		(990000000000000004, 900002, 1123598815738681327),
		(990000000000000005, 900002, 1123598815738681328),
		(990000000000000006, 900002, 1123598815738681408),
		(990000000000000007, 900002, 1123598815738681401)`)
	postgresMustExec(t, upgrade, `INSERT INTO blade_top_menu_setting (id, tenant_id, top_menu_id, menu_id) VALUES
		(990000000000000011, '000000', 1123598815738675100, 1123598815738681408),
		(990000000000000012, '000000', 1123598815738675100, 1123598815738681327)`)

	require.NoError(t, ApplyPostgreSQL(ctx, upgrade, dir))
	require.NoError(t, ApplyPostgreSQL(ctx, fresh, dir))

	upgraded, err := inspectPostgreSQL(ctx, upgrade)
	require.NoError(t, err)
	initialized, err := inspectPostgreSQL(ctx, fresh)
	require.NoError(t, err)
	require.Equal(t, initialized, upgraded)

	// 验证菜单树结构：1401/1402 迁回 1327，1408 逻辑下线
	for _, menuID := range []int64{1123598815738681401, 1123598815738681402} {
		var parentID int64
		var status, isDeleted int
		err = upgrade.Raw(`SELECT parent_id, status, is_deleted FROM blade_menu WHERE id = ?`, menuID).
			Row().Scan(&parentID, &status, &isDeleted)
		require.NoError(t, err)
		require.EqualValues(t, 1123598815738681327, parentID)
		require.Equal(t, 1, status)
		require.Zero(t, isDeleted)
	}
	var settingsPath string
	var settingsStatus, settingsDeleted int
	err = upgrade.Raw(`SELECT path, status, is_deleted FROM blade_menu WHERE id = 1123598815738681327`).
		Row().Scan(&settingsPath, &settingsStatus, &settingsDeleted)
	require.NoError(t, err)
	require.Equal(t, "/commerce/settings", settingsPath)
	require.Equal(t, 1, settingsStatus)
	require.Zero(t, settingsDeleted)

	var retiredStatus, retiredDeleted int
	err = upgrade.Raw(`SELECT status, is_deleted FROM blade_menu WHERE id = 1123598815738681408`).
		Row().Scan(&retiredStatus, &retiredDeleted)
	require.NoError(t, err)
	require.Zero(t, retiredStatus)
	require.Equal(t, 1, retiredDeleted)

	countRoleMenu := func(roleID, menuID int64) int {
		var count int
		require.NoError(t, upgrade.Raw(`SELECT COUNT(*) FROM blade_role_menu WHERE role_id = ? AND menu_id = ?`, roleID, menuID).Row().Scan(&count))
		return count
	}

	// 验证角色 A (900001)：获得 1327，保留 1401/1402，绝不越权获得 1328/1329，无 1408
	require.Equal(t, 1, countRoleMenu(900001, 1123598815738681327))
	require.Equal(t, 1, countRoleMenu(900001, 1123598815738681401))
	require.Equal(t, 1, countRoleMenu(900001, 1123598815738681402))
	require.Zero(t, countRoleMenu(900001, 1123598815738681328))
	require.Zero(t, countRoleMenu(900001, 1123598815738681329))
	require.Zero(t, countRoleMenu(900001, 1123598815738681408))

	// 验证角色 B (900002)：不重复插入 1327，保留 1328/1401，无 1329/1408
	require.Equal(t, 1, countRoleMenu(900002, 1123598815738681327))
	require.Equal(t, 1, countRoleMenu(900002, 1123598815738681328))
	require.Equal(t, 1, countRoleMenu(900002, 1123598815738681401))
	require.Zero(t, countRoleMenu(900002, 1123598815738681329))
	require.Zero(t, countRoleMenu(900002, 1123598815738681408))

	// 验证全局 1408 零残留且无关 top_menu_setting 保留
	var globalRole1408, globalTop1408, preservedTop1327 int
	require.NoError(t, upgrade.Raw(`SELECT COUNT(*) FROM blade_role_menu WHERE menu_id = 1123598815738681408`).Row().Scan(&globalRole1408))
	require.NoError(t, upgrade.Raw(`SELECT COUNT(*) FROM blade_top_menu_setting WHERE menu_id = 1123598815738681408`).Row().Scan(&globalTop1408))
	require.NoError(t, upgrade.Raw(`SELECT COUNT(*) FROM blade_top_menu_setting WHERE menu_id = 1123598815738681327`).Row().Scan(&preservedTop1327))
	require.Zero(t, globalRole1408)
	require.Zero(t, globalTop1408)
	require.Equal(t, 1, preservedTop1327)

	// 验证重复执行 ApplyPostgreSQL 幂等
	require.NoError(t, ApplyPostgreSQL(ctx, upgrade, dir))
	require.Equal(t, 1, countRoleMenu(900001, 1123598815738681327))
	require.Equal(t, 1, countRoleMenu(900002, 1123598815738681327))
}

// TestPostgreSQLPaymentMerchantCRUDUpgrade 验证从 000016 升级至 000017 与空库初始化一致且触发器分阶段锁定生效。
func TestPostgreSQLPaymentMerchantCRUDUpgrade(t *testing.T) {
	ctx := t.Context()
	dir := filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	upgrade := newPostgresFixture(t).admin
	fresh := newPostgresFixture(t).admin
	files, err := migration.NewRunner(upgrade, os.DirFS(dir)).Discover()
	require.NoError(t, err)
	previous := fstest.MapFS{}
	for _, file := range files {
		if file.Version <= "000016" {
			previous[file.FileName] = &fstest.MapFile{Data: []byte(file.SQL)}
		}
	}
	applied, err := migration.NewRunner(upgrade, previous).Up(ctx)
	require.NoError(t, err)
	require.Contains(t, applied, "000016")

	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_payment_merchant
		(id,channel,merchant_ref,app_ref,gateway_url,name,tenant_id,create_time,update_time)
		VALUES (801,'EPAY','1001','digest-1','https://old.example.test','未用易支付','shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	verifyPostgresSQLState(t, upgrade.Exec(`UPDATE blade_commerce_payment_merchant SET gateway_url = 'https://new.example.test' WHERE id = 801 AND tenant_id = 'shop'`).Error, "23514")

	require.NoError(t, ApplyPostgreSQL(ctx, upgrade, dir))
	require.NoError(t, ApplyPostgreSQL(ctx, fresh, dir))

	upgraded, err := inspectPostgreSQL(ctx, upgrade)
	require.NoError(t, err)
	initialized, err := inspectPostgreSQL(ctx, fresh)
	require.NoError(t, err)
	require.Equal(t, initialized, upgraded)

	// 升级后 0 交易商户允许修正 merchant_ref 与 gateway_url，但 channel 仍禁止变更。
	postgresMustExec(t, upgrade, `UPDATE blade_commerce_payment_merchant SET merchant_ref = '2002', gateway_url = 'https://new.example.test' WHERE id = 801 AND tenant_id = 'shop'`)
	verifyPostgresSQLState(t, upgrade.Exec(`UPDATE blade_commerce_payment_merchant SET channel = 'ALIPAY' WHERE id = 801 AND tenant_id = 'shop'`).Error, "23514")
	postgresMustExec(t, upgrade, `DELETE FROM blade_commerce_payment_merchant WHERE id = 801 AND tenant_id = 'shop'`)
}

func testPostgreSQLPaymentConstraints(t *testing.T, db *gorm.DB) {
	t.Helper()
	postgresMustExec(t, db, `INSERT INTO blade_commerce_payment_merchant
		(id,channel,merchant_ref,name,tenant_id,create_time,update_time) VALUES
		(11,'ALIPAY','original','原商户','shop',LOCALTIMESTAMP,LOCALTIMESTAMP),
		(12,'ALLINPAY','replacement','新商户','shop',LOCALTIMESTAMP,LOCALTIMESTAMP),
		(13,'ALIPAY','other','其他租户商户','other',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	postgresMustExec(t, db, `INSERT INTO blade_commerce_payment_credential
		(id,merchant_id,channel,version,key_id,ciphertext,tenant_id,create_time)
		VALUES (14,11,'ALIPAY',1,'fixture',decode('01','hex'),'shop',LOCALTIMESTAMP)`)
	postgresMustExec(t, db, `INSERT INTO blade_commerce_payment_binding
		(id,method,merchant_id,channel,tenant_id,create_time,update_time)
		VALUES (15,'ALIPAY',11,'ALIPAY','shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	verifyPostgresSQLState(t, db.Exec(`UPDATE blade_commerce_payment_binding SET merchant_id = 13 WHERE id = 15 AND tenant_id = 'shop'`).Error, "23503")
	postgresMustExec(t, db, `INSERT INTO blade_commerce_recharge_package
		(id,name,amount_fen,points,tenant_id,create_time,update_time)
		VALUES (21,'档位',100,10,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`)

	const insertOrder = `INSERT INTO blade_commerce_recharge_order
		(id,buyer_id,account_id,request_id,request_hash,package_id,package_revision,package_name,amount_fen,original_amount_fen,points,tenant_id,create_time,update_time)
		VALUES (?,101,?,?,decode(repeat('01',32),'hex'),21,1,'档位',100,100,10,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`
	verifyPostgresSQLState(t, db.Exec(insertOrder, 30, 2, "request_00000000").Error, "23503")
	assertOneInsert(t, db, insertOrder, []any{31, 1, "request_00000001"}, []any{32, 1, "request_00000001"})
	require.NoError(t, db.Exec(insertOrder, 33, 1, "request_00000002").Error)
	var orderID int64
	require.NoError(t, db.Raw("SELECT id FROM blade_commerce_recharge_order WHERE tenant_id = 'shop' AND request_id = 'request_00000001'").Scan(&orderID).Error)

	const insertPayment = `INSERT INTO blade_commerce_payment_order
		(id,recharge_id,merchant_id,channel,merchant_revision,credential_version,method,terminal,merchant_order_no,channel_trade_no,state,paid_at,expires_at,tenant_id,create_time,update_time)
		VALUES (?,?,11,'ALIPAY',1,?,'ALIPAY','DESKTOP',?,'trade-001','PAID',LOCALTIMESTAMP,LOCALTIMESTAMP,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`
	verifyPostgresSQLState(t, db.Exec(insertPayment, 40, orderID, 99, "P40").Error, "23503")
	assertOneInsert(t, db, insertPayment, []any{41, orderID, 1, "P41"}, []any{42, 33, 1, "P42"})
	var paymentID int64
	require.NoError(t, db.Raw("SELECT id FROM blade_commerce_payment_order WHERE tenant_id = 'shop' AND channel_trade_no = 'trade-001'").Scan(&paymentID).Error)

	postgresMustExec(t, db, `UPDATE blade_commerce_payment_binding SET merchant_id = 12,channel = 'ALLINPAY' WHERE id = 15 AND tenant_id = 'shop'`)
	postgresMustExec(t, db, `UPDATE blade_commerce_payment_merchant SET status = 2, name = '已停用商户' WHERE id = 11 AND tenant_id = 'shop'`)
	// 商户 11 已有支付单：修改身份或渠道均被触发器拒绝，删除被外键拒绝。
	verifyPostgresSQLState(t, db.Exec(`UPDATE blade_commerce_payment_merchant SET merchant_ref = 'changed' WHERE id = 11 AND tenant_id = 'shop'`).Error, "23514")
	verifyPostgresSQLState(t, db.Exec(`UPDATE blade_commerce_payment_merchant SET channel = 'WECHAT' WHERE id = 11 AND tenant_id = 'shop'`).Error, "23514")
	verifyPostgresSQLState(t, db.Exec(`DELETE FROM blade_commerce_payment_merchant WHERE id = 11 AND tenant_id = 'shop'`).Error, "23503")
	// 商户 12 尚无支付单与差异记录：允许修改 merchant_ref / app_ref，但 channel 仍不可变。
	verifyPostgresSQLState(t, db.Exec(`UPDATE blade_commerce_payment_merchant SET channel = 'WECHAT' WHERE id = 12 AND tenant_id = 'shop'`).Error, "23514")
	postgresMustExec(t, db, `UPDATE blade_commerce_payment_merchant SET merchant_ref = 'replacement-v2', app_ref = 'app-v2' WHERE id = 12 AND tenant_id = 'shop'`)
	// 为商户 12 写入一条对账差异后，身份立即锁定且禁止删除。
	postgresMustExec(t, db, `INSERT INTO blade_commerce_payment_discrepancy
		(id,merchant_id,channel,kind,reference,tenant_id,create_time,update_time)
		VALUES (61,12,'ALLINPAY','UNMATCHED_PAYMENT','ref-61','shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	verifyPostgresSQLState(t, db.Exec(`UPDATE blade_commerce_payment_merchant SET merchant_ref = 'replacement-v3' WHERE id = 12 AND tenant_id = 'shop'`).Error, "23514")
	verifyPostgresSQLState(t, db.Exec(`DELETE FROM blade_commerce_payment_merchant WHERE id = 12 AND tenant_id = 'shop'`).Error, "23503")

	const insertRefund = `INSERT INTO blade_commerce_payment_refund
		(id,payment_id,merchant_id,request_id,reason,merchant_refund_no,state,tenant_id,create_time,update_time)
		VALUES (?,?,?,?,'退款',?,'PENDING','shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`
	verifyPostgresSQLState(t, db.Exec(insertRefund, 50, paymentID, 12, "refund_000000000", "R50").Error, "23503")
	assertOneInsert(t, db, insertRefund, []any{51, paymentID, 11, "refund_000000001", "R51"}, []any{52, paymentID, 11, "refund_000000002", "R52"})

	// Payment UX v2：自定义充值规则、角标、排序及自定义定价订单约束验证。
	postgresMustExec(t, db, `UPDATE blade_commerce_recharge_package SET badge = '热门' WHERE id = 21 AND tenant_id = 'shop'`)
	verifyPostgresSQLState(t, db.Exec(`UPDATE blade_commerce_recharge_package SET badge = ' 热门 ' WHERE id = 21 AND tenant_id = 'shop'`).Error, "23514")
	postgresMustExec(t, db, `UPDATE blade_commerce_payment_binding SET sort = 5 WHERE id = 15 AND tenant_id = 'shop'`)
	verifyPostgresSQLState(t, db.Exec(`UPDATE blade_commerce_payment_binding SET sort = -1 WHERE id = 15 AND tenant_id = 'shop'`).Error, "23514")

	postgresMustExec(t, db, `INSERT INTO blade_commerce_custom_recharge_policy
		(id,points_per_yuan,min_amount_fen,max_amount_fen,integer_yuan_only,apply_tier_bonus,quick_amounts_fen,revision,tenant_id,create_time,update_time,status)
		VALUES (61,100,500,500000,true,true,'[2000,5000,20000]',1,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP,1)`)
	verifyPostgresSQLState(t, db.Exec(`INSERT INTO blade_commerce_custom_recharge_policy
		(id,points_per_yuan,min_amount_fen,max_amount_fen,tenant_id,create_time,update_time)
		VALUES (62,100,500,500000,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`).Error, "23505")
	verifyPostgresSQLState(t, db.Exec(`INSERT INTO blade_commerce_custom_recharge_policy
		(id,points_per_yuan,min_amount_fen,max_amount_fen,tenant_id,create_time,update_time)
		VALUES (63,100,5000,1000,'other',LOCALTIMESTAMP,LOCALTIMESTAMP)`).Error, "23514")
	verifyPostgresSQLState(t, db.Exec(`INSERT INTO blade_commerce_custom_recharge_policy
		(id,points_per_yuan,min_amount_fen,max_amount_fen,tenant_id,create_time,update_time)
		VALUES (64,0,500,5000,'other',LOCALTIMESTAMP,LOCALTIMESTAMP)`).Error, "23514")

	postgresMustExec(t, db, `INSERT INTO blade_commerce_recharge_order
		(id,buyer_id,account_id,request_id,request_hash,pricing_mode,package_id,package_revision,custom_policy_revision,package_name,amount_fen,original_amount_fen,points,bonus_points,tenant_id,create_time,update_time)
		VALUES (34,101,1,'request_custom_0001',decode(repeat('02',32),'hex'),'CUSTOM',NULL,0,1,'自定义金额充值',5000,5000,5500,500,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	// 非法自定义订单组合必须被 CHECK 拦截。
	verifyPostgresSQLState(t, db.Exec(`INSERT INTO blade_commerce_recharge_order
		(id,buyer_id,account_id,request_id,request_hash,pricing_mode,package_id,package_revision,custom_policy_revision,package_name,amount_fen,original_amount_fen,points,bonus_points,tenant_id,create_time,update_time)
		VALUES (35,101,1,'request_custom_0002',decode(repeat('02',32),'hex'),'CUSTOM',21,0,1,'自定义金额充值',5000,5000,5500,500,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`).Error, "23514")
	verifyPostgresSQLState(t, db.Exec(`INSERT INTO blade_commerce_recharge_order
		(id,buyer_id,account_id,request_id,request_hash,pricing_mode,package_id,package_revision,custom_policy_revision,package_name,amount_fen,original_amount_fen,points,bonus_points,tenant_id,create_time,update_time)
		VALUES (36,101,1,'request_custom_0003',decode(repeat('02',32),'hex'),'CUSTOM',NULL,0,0,'自定义金额充值',5000,5000,5000,0,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`).Error, "23514")
	verifyPostgresSQLState(t, db.Exec(`INSERT INTO blade_commerce_recharge_order
		(id,buyer_id,account_id,request_id,request_hash,pricing_mode,package_id,package_revision,custom_policy_revision,package_name,amount_fen,original_amount_fen,points,bonus_points,tenant_id,create_time,update_time)
		VALUES (37,101,1,'request_custom_0004',decode(repeat('02',32),'hex'),'CUSTOM',NULL,1,1,'自定义金额充值',5000,5000,5000,0,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`).Error, "23514")
	verifyPostgresSQLState(t, db.Exec(`INSERT INTO blade_commerce_recharge_order
		(id,buyer_id,account_id,request_id,request_hash,pricing_mode,package_id,package_revision,custom_policy_revision,package_name,amount_fen,original_amount_fen,points,bonus_points,tenant_id,create_time,update_time)
		VALUES (38,101,1,'request_custom_0005',decode(repeat('02',32),'hex'),'PACKAGE',21,1,1,'档位',100,100,10,0,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`).Error, "23514")
	verifyPostgresSQLState(t, db.Exec(`INSERT INTO blade_commerce_recharge_order
		(id,buyer_id,account_id,request_id,request_hash,pricing_mode,package_id,package_revision,custom_policy_revision,package_name,amount_fen,original_amount_fen,points,bonus_points,tenant_id,create_time,update_time)
		VALUES (39,101,1,'request_custom_0006',decode(repeat('02',32),'hex'),'CUSTOM',NULL,0,1,'自定义金额充值',5000,5000,5000,5000,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`).Error, "23514")
}

// TestPostgreSQLPaymentUXV2Upgrade 验证从 000014（含存量固定档位订单）升级至 000015 后与空库初始化结构完全一致。
func TestPostgreSQLPaymentUXV2Upgrade(t *testing.T) {
	ctx := t.Context()
	dir := filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	upgrade := newPostgresFixture(t).admin
	fresh := newPostgresFixture(t).admin
	files, err := migration.NewRunner(upgrade, os.DirFS(dir)).Discover()
	require.NoError(t, err)
	previous := fstest.MapFS{}
	for _, file := range files {
		if file.Version <= "000014" {
			previous[file.FileName] = &fstest.MapFile{Data: []byte(file.SQL)}
		}
	}
	applied, err := migration.NewRunner(upgrade, previous).Up(ctx)
	require.NoError(t, err)
	require.Contains(t, applied, "000014")

	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_asset_account
		(id,owner_id,asset_type,available,lock_version,tenant_id,create_time,update_time)
		VALUES (1,101,'POINTS',0,0,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_recharge_package
		(id,name,amount_fen,points,tenant_id,create_time,update_time)
		VALUES (21,'历史档位',1000,1000,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_recharge_order
		(id,buyer_id,account_id,request_id,request_hash,package_id,package_revision,package_name,amount_fen,points,tenant_id,create_time,update_time)
		VALUES (31,101,1,'legacy_order_000001',decode(repeat('01',32),'hex'),21,1,'历史档位',1000,1000,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`)

	require.NoError(t, ApplyPostgreSQL(ctx, upgrade, dir))
	require.NoError(t, ApplyPostgreSQL(ctx, fresh, dir))

	upgraded, err := inspectPostgreSQL(ctx, upgrade)
	require.NoError(t, err)
	initialized, err := inspectPostgreSQL(ctx, fresh)
	require.NoError(t, err)
	require.Equal(t, initialized, upgraded)

	var pricingMode string
	var customPolicyRev, bonusPoints int64
	err = upgrade.Raw(`SELECT pricing_mode, custom_policy_revision, bonus_points FROM blade_commerce_recharge_order WHERE tenant_id = 'shop' AND id = 31`).
		Row().Scan(&pricingMode, &customPolicyRev, &bonusPoints)
	require.NoError(t, err)
	require.Equal(t, "PACKAGE", pricingMode)
	require.Zero(t, customPolicyRev)
	require.Zero(t, bonusPoints)
}

// TestPostgreSQLMerchantNotifyURLCheck 验证 000018 迁移中 notify_url 约束及从 000017 升级后与空库初始化一致性。
func TestPostgreSQLMerchantNotifyURLCheck(t *testing.T) {
	ctx := t.Context()
	dir := filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	upgrade := newPostgresFixture(t).admin
	fresh := newPostgresFixture(t).admin
	files, err := migration.NewRunner(upgrade, os.DirFS(dir)).Discover()
	require.NoError(t, err)
	previous := fstest.MapFS{}
	for _, file := range files {
		if file.Version <= "000017" {
			previous[file.FileName] = &fstest.MapFile{Data: []byte(file.SQL)}
		}
	}
	applied, err := migration.NewRunner(upgrade, previous).Up(ctx)
	require.NoError(t, err)
	require.Contains(t, applied, "000017")

	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_payment_merchant
		(id,channel,merchant_ref,app_ref,name,gateway_url,revision,tenant_id,create_time,update_time)
		VALUES (801,'ALIPAY','20880001','20260001','存量商户','',1,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`)

	require.NoError(t, ApplyPostgreSQL(ctx, upgrade, dir))
	require.NoError(t, ApplyPostgreSQL(ctx, fresh, dir))

	upgraded, err := inspectPostgreSQL(ctx, upgrade)
	require.NoError(t, err)
	initialized, err := inspectPostgreSQL(ctx, fresh)
	require.NoError(t, err)
	require.Equal(t, initialized, upgraded)

	var legacyNotify string
	require.NoError(t, upgrade.Raw(`SELECT notify_url FROM blade_commerce_payment_merchant WHERE id = 801`).Row().Scan(&legacyNotify))
	require.Equal(t, "", legacyNotify)

	postgresMustExec(t, upgrade, `UPDATE blade_commerce_payment_merchant SET notify_url = 'https://hook.example.com/notify' WHERE id = 801`)
	verifyPostgresSQLState(t, upgrade.Exec(`UPDATE blade_commerce_payment_merchant SET notify_url = 'http://insecure.example.com/notify' WHERE id = 801`).Error, "23514")
	verifyPostgresSQLState(t, upgrade.Exec(`UPDATE blade_commerce_payment_merchant SET notify_url = ' https://spaced.example.com/notify' WHERE id = 801`).Error, "23514")
}

// TestPostgreSQLPromoUpgradeAndConstraints 验证 000018 → 000019 升级、存量充值单回填、结构摘要一致性及全部优惠码核心约束。
func TestPostgreSQLPromoUpgradeAndConstraints(t *testing.T) {
	ctx := t.Context()
	dir := filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	upgrade := newPostgresFixture(t).admin
	fresh := newPostgresFixture(t).admin
	files, err := migration.NewRunner(upgrade, os.DirFS(dir)).Discover()
	require.NoError(t, err)
	previous := fstest.MapFS{}
	for _, file := range files {
		if file.Version <= "000018" {
			previous[file.FileName] = &fstest.MapFile{Data: []byte(file.SQL)}
		}
	}
	applied, err := migration.NewRunner(upgrade, previous).Up(ctx)
	require.NoError(t, err)
	require.Contains(t, applied, "000018")

	// 在 000018 基线上写入存量固定档位与自定义金额充值单，验证升级自动回填 original_amount_fen。
	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_asset_account
		(id,owner_id,asset_type,available,lock_version,tenant_id,create_time,update_time)
		VALUES (1,101,'POINTS',0,0,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP),
		       (2,102,'POINTS',0,0,'other',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_recharge_package
		(id,name,amount_fen,points,tenant_id,create_time,update_time)
		VALUES (21,'历史档位',1000,1000,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_recharge_order
		(id,buyer_id,account_id,request_id,request_hash,pricing_mode,package_id,package_revision,custom_policy_revision,package_name,amount_fen,points,bonus_points,tenant_id,create_time,update_time)
		VALUES (31,101,1,'legacy_pkg_00000001',decode(repeat('01',32),'hex'),'PACKAGE',21,1,0,'历史档位',1000,1000,0,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP),
		       (32,101,1,'legacy_cst_00000002',decode(repeat('02',32),'hex'),'CUSTOM',NULL,0,1,'自定义金额充值',5000,5500,500,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`)

	require.NoError(t, ApplyPostgreSQL(ctx, upgrade, dir))
	require.NoError(t, ApplyPostgreSQL(ctx, fresh, dir))

	upgraded, err := inspectPostgreSQL(ctx, upgrade)
	require.NoError(t, err)
	initialized, err := inspectPostgreSQL(ctx, fresh)
	require.NoError(t, err)
	require.Equal(t, initialized, upgraded)

	// 验证存量充值订单升级回填结果。
	for _, tc := range []struct {
		id     int64
		amount int64
	}{
		{31, 1000},
		{32, 5000},
	} {
		var orig, disc, promoBonus int64
		var usageID *int64
		var snap string
		err = upgrade.Raw(`SELECT original_amount_fen, discount_amount_fen, promo_bonus_points, promo_usage_id, promo_code_snapshot
			FROM blade_commerce_recharge_order WHERE tenant_id = 'shop' AND id = ?`, tc.id).
			Row().Scan(&orig, &disc, &promoBonus, &usageID, &snap)
		require.NoError(t, err)
		require.Equal(t, tc.amount, orig)
		require.Zero(t, disc)
		require.Zero(t, promoBonus)
		require.Nil(t, usageID)
		require.Equal(t, "", snap)
	}

	// 1. 活动规则约束：4 种合法玩法、min_payable_fen 越界、玩法参数互斥、时间窗与配额（late_committed_count 独立于配额上限）。
	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_promo_campaign
		(id,name,benefit_type,apply_pricing_mode,discount_fen,discount_bps,max_discount_fen,bonus_points,bonus_bps,max_bonus_points,min_order_amount_fen,min_payable_fen,total_quota,per_user_limit,valid_from,valid_to,campaign_state,tenant_id,create_time,update_time)
		VALUES
		(101,'满减活动','CASH_OFF','ALL',200,0,0,0,0,0,1000,1,1,1,'2026-01-01 00:00:00','2026-12-31 23:59:59','ACTIVE','shop',LOCALTIMESTAMP,LOCALTIMESTAMP),
		(102,'折扣活动','CASH_DISCOUNT','PACKAGE',0,8500,3000,0,0,0,5000,100,0,1,'2026-01-01 00:00:00','2026-12-31 23:59:59','DRAFT','shop',LOCALTIMESTAMP,LOCALTIMESTAMP),
		(103,'固定加赠','BONUS_POINTS_FIXED','CUSTOM',0,0,0,200,0,0,0,100,10,0,'2026-01-01 00:00:00','2026-12-31 23:59:59','ACTIVE','shop',LOCALTIMESTAMP,LOCALTIMESTAMP),
		(104,'比例加赠','BONUS_POINTS_PCT','ALL',0,0,0,0,2000,5000,0,100,10,2,'2026-01-01 00:00:00','2026-12-31 23:59:59','ACTIVE','shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`)

	// min_payable_fen = 0 或 > 100000000 拒绝。
	verifyPostgresSQLState(t, upgrade.Exec(`INSERT INTO blade_commerce_promo_campaign
		(id,name,benefit_type,discount_fen,min_payable_fen,valid_from,valid_to,tenant_id,create_time,update_time)
		VALUES (105,'零实付','CASH_OFF',100,0,'2026-01-01 00:00:00','2026-12-31 00:00:00','shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`).Error, "23514")
	verifyPostgresSQLState(t, upgrade.Exec(`INSERT INTO blade_commerce_promo_campaign
		(id,name,benefit_type,discount_fen,min_payable_fen,valid_from,valid_to,tenant_id,create_time,update_time)
		VALUES (106,'超上限实付','CASH_OFF',100,100000001,'2026-01-01 00:00:00','2026-12-31 00:00:00','shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`).Error, "23514")
	// valid_to <= valid_from 拒绝。
	verifyPostgresSQLState(t, upgrade.Exec(`INSERT INTO blade_commerce_promo_campaign
		(id,name,benefit_type,discount_fen,valid_from,valid_to,tenant_id,create_time,update_time)
		VALUES (107,'倒挂时间','CASH_OFF',100,'2026-12-31 00:00:00','2026-01-01 00:00:00','shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`).Error, "23514")
	// 玩法互斥检查：CASH_OFF 混入 discount_bps 拒绝；CASH_DISCOUNT 超 9999 拒绝。
	verifyPostgresSQLState(t, upgrade.Exec(`INSERT INTO blade_commerce_promo_campaign
		(id,name,benefit_type,discount_fen,discount_bps,valid_from,valid_to,tenant_id,create_time,update_time)
		VALUES (108,'混参','CASH_OFF',100,8500,'2026-01-01 00:00:00','2026-12-31 00:00:00','shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`).Error, "23514")
	verifyPostgresSQLState(t, upgrade.Exec(`INSERT INTO blade_commerce_promo_campaign
		(id,name,benefit_type,discount_bps,valid_from,valid_to,tenant_id,create_time,update_time)
		VALUES (109,'非法折扣','CASH_DISCOUNT',10000,'2026-01-01 00:00:00','2026-12-31 00:00:00','shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`).Error, "23514")
	// total_quota = 1 时 reserved_count + used_count > 1 被拒绝，但 late_committed_count 独立统计允许递增。
	verifyPostgresSQLState(t, upgrade.Exec(`UPDATE blade_commerce_promo_campaign SET reserved_count = 1, used_count = 1 WHERE id = 101 AND tenant_id = 'shop'`).Error, "23514")
	postgresMustExec(t, upgrade, `UPDATE blade_commerce_promo_campaign SET used_count = 1, late_committed_count = 2 WHERE id = 101 AND tenant_id = 'shop'`)
	postgresMustExec(t, upgrade, `UPDATE blade_commerce_promo_campaign SET used_count = 0, late_committed_count = 0, total_quota = 10 WHERE id = 101 AND tenant_id = 'shop'`)

	// 2. 批次与码实例约束：批次幂等、跨租户 FK、码唯一、单码配额与可空 per_user_limit。
	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_promo_batch
		(id,campaign_id,source_name,create_mode,code_prefix,code_count,request_id,tenant_id,create_time,update_time)
		VALUES (201,101,'首期口令','CUSTOM','',1,'batch_req_00000001','shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	verifyPostgresSQLState(t, upgrade.Exec(`INSERT INTO blade_commerce_promo_batch
		(id,campaign_id,source_name,create_mode,code_prefix,code_count,request_id,tenant_id,create_time,update_time)
		VALUES (202,101,'重复幂等','CUSTOM','',1,'batch_req_00000001','shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`).Error, "23505")
	verifyPostgresSQLState(t, upgrade.Exec(`INSERT INTO blade_commerce_promo_batch
		(id,campaign_id,source_name,create_mode,code_prefix,code_count,request_id,tenant_id,create_time,update_time)
		VALUES (203,101,'自定义多码','CUSTOM','',2,'batch_req_00000002','shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`).Error, "23514")
	verifyPostgresSQLState(t, upgrade.Exec(`INSERT INTO blade_commerce_promo_batch
		(id,campaign_id,source_name,create_mode,code_prefix,code_count,request_id,tenant_id,create_time,update_time)
		VALUES (204,101,'跨租户','CUSTOM','',1,'batch_req_00000003','other',LOCALTIMESTAMP,LOCALTIMESTAMP)`).Error, "23503")

	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_promo_code
		(id,campaign_id,batch_id,normalized_code,display_code,max_uses,per_user_limit,tenant_id,create_time,update_time)
		VALUES (301,101,201,'VIP2026','VIP-2026',1,NULL,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP),
		       (302,101,201,'VIP2027','VIP-2027',5,0,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	verifyPostgresSQLState(t, upgrade.Exec(`INSERT INTO blade_commerce_promo_code
		(id,campaign_id,batch_id,normalized_code,display_code,max_uses,tenant_id,create_time,update_time)
		VALUES (303,101,201,'VIP2026','VIP2026',1,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`).Error, "23505")
	verifyPostgresSQLState(t, upgrade.Exec(`UPDATE blade_commerce_promo_code SET reserved_count = 1, used_count = 1 WHERE id = 301 AND tenant_id = 'shop'`).Error, "23514")
	verifyPostgresSQLState(t, upgrade.Exec(`UPDATE blade_commerce_promo_code SET per_user_limit = -1 WHERE id = 301 AND tenant_id = 'shop'`).Error, "23514")

	// 3. 使用记录约束：单买家双活跃预占被部分唯一索引拒绝、双向状态时间 CHECK、释放后允许再预占及 LATE_COMMITTED 合法性。
	const insertUsage = `INSERT INTO blade_commerce_promo_usage
		(id,scene,campaign_id,batch_id,code_id,user_id,biz_ref_type,biz_ref_id,state,original_amount_fen,discount_amount_fen,payable_amount_fen,promo_bonus_points,reserved_at,tenant_id,create_time,update_time)
		VALUES (?,'RECHARGE',101,201,302,101,'RECHARGE_ORDER',?,'RESERVED',1000,200,800,0,LOCALTIMESTAMP,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`
	assertOneInsert(t, upgrade, insertUsage, []any{401, 501}, []any{402, 502})
	var activeUsageID int64
	require.NoError(t, upgrade.Raw(`SELECT id FROM blade_commerce_promo_usage WHERE tenant_id = 'shop' AND user_id = 101 AND state = 'RESERVED'`).Row().Scan(&activeUsageID))

	// 非法资金等式与状态时间双向检查被拒绝。
	verifyPostgresSQLState(t, upgrade.Exec(`INSERT INTO blade_commerce_promo_usage
		(id,scene,campaign_id,batch_id,code_id,user_id,biz_ref_type,biz_ref_id,state,original_amount_fen,discount_amount_fen,payable_amount_fen,promo_bonus_points,reserved_at,tenant_id,create_time,update_time)
		VALUES (403,'RECHARGE',101,201,302,102,'RECHARGE_ORDER',503,'RESERVED',1000,200,900,0,LOCALTIMESTAMP,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`).Error, "23514")
	verifyPostgresSQLState(t, upgrade.Exec(`UPDATE blade_commerce_promo_usage SET state = 'COMMITTED' WHERE id = ? AND tenant_id = 'shop'`, activeUsageID).Error, "23514")
	verifyPostgresSQLState(t, upgrade.Exec(`UPDATE blade_commerce_promo_usage SET state = 'RELEASED' WHERE id = ? AND tenant_id = 'shop'`, activeUsageID).Error, "23514")
	verifyPostgresSQLState(t, upgrade.Exec(`UPDATE blade_commerce_promo_usage SET state = 'LATE_COMMITTED', committed_at = LOCALTIMESTAMP WHERE id = ? AND tenant_id = 'shop'`, activeUsageID).Error, "23514")

	// 释放原预占后允许同一买家建立新预占，且释放记录可无阻推进为 LATE_COMMITTED（保留 released_at 并写入 committed_at）。
	require.NoError(t, upgrade.Exec(`UPDATE blade_commerce_promo_usage SET state = 'RELEASED', release_reason = 'EPAY_TIMEOUT', released_at = LOCALTIMESTAMP WHERE id = ? AND tenant_id = 'shop'`, activeUsageID).Error)
	require.NoError(t, upgrade.Exec(`UPDATE blade_commerce_promo_usage SET state = 'LATE_COMMITTED', committed_at = LOCALTIMESTAMP WHERE id = ? AND tenant_id = 'shop'`, activeUsageID).Error)
	require.NoError(t, upgrade.Exec(insertUsage, 404, 504).Error)

	// 4. 充值订单资金恒等式与优惠加赠 CHECK。
	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_recharge_order
		(id,buyer_id,account_id,request_id,request_hash,pricing_mode,package_id,package_revision,custom_policy_revision,package_name,amount_fen,original_amount_fen,discount_amount_fen,points,bonus_points,promo_bonus_points,promo_usage_id,promo_code_snapshot,tenant_id,create_time,update_time)
		VALUES (504,101,1,'promo_order_00000001',decode(repeat('03',32),'hex'),'PACKAGE',21,1,0,'历史档位',800,1000,200,1200,0,200,404,'VIP-2027','shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	// original_amount_fen != amount_fen + discount_amount_fen 拒绝。
	verifyPostgresSQLState(t, upgrade.Exec(`INSERT INTO blade_commerce_recharge_order
		(id,buyer_id,account_id,request_id,request_hash,pricing_mode,package_id,package_revision,custom_policy_revision,package_name,amount_fen,original_amount_fen,discount_amount_fen,points,bonus_points,promo_bonus_points,tenant_id,create_time,update_time)
		VALUES (505,101,1,'promo_order_00000002',decode(repeat('04',32),'hex'),'PACKAGE',21,1,0,'历史档位',800,1000,100,1000,0,0,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`).Error, "23514")
	// bonus_points + promo_bonus_points >= points 拒绝。
	verifyPostgresSQLState(t, upgrade.Exec(`INSERT INTO blade_commerce_recharge_order
		(id,buyer_id,account_id,request_id,request_hash,pricing_mode,package_id,package_revision,custom_policy_revision,package_name,amount_fen,original_amount_fen,discount_amount_fen,points,bonus_points,promo_bonus_points,tenant_id,create_time,update_time)
		VALUES (506,101,1,'promo_order_00000003',decode(repeat('05',32),'hex'),'CUSTOM',NULL,0,1,'自定义金额充值',5000,5000,0,1000,500,500,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`).Error, "23514")
	// promo_usage_id 与 promo_code_snapshot 必须成对存在。
	verifyPostgresSQLState(t, upgrade.Exec(`INSERT INTO blade_commerce_recharge_order
		(id,buyer_id,account_id,request_id,request_hash,pricing_mode,package_id,package_revision,custom_policy_revision,package_name,amount_fen,original_amount_fen,discount_amount_fen,points,bonus_points,promo_bonus_points,promo_usage_id,promo_code_snapshot,tenant_id,create_time,update_time)
		VALUES (507,101,1,'promo_order_00000004',decode(repeat('06',32),'hex'),'PACKAGE',21,1,0,'历史档位',1000,1000,0,1000,0,0,NULL,'VIP-2027','shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`).Error, "23514")
	// 同一 promo_usage_id 不允许绑定两个充值单。
	verifyPostgresSQLState(t, upgrade.Exec(`INSERT INTO blade_commerce_recharge_order
		(id,buyer_id,account_id,request_id,request_hash,pricing_mode,package_id,package_revision,custom_policy_revision,package_name,amount_fen,original_amount_fen,discount_amount_fen,points,bonus_points,promo_bonus_points,promo_usage_id,promo_code_snapshot,tenant_id,create_time,update_time)
		VALUES (508,101,1,'promo_order_00000005',decode(repeat('07',32),'hex'),'PACKAGE',21,1,0,'历史档位',800,1000,200,1200,0,200,404,'VIP-2027','shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`).Error, "23505")

	// 重复执行 ApplyPostgreSQL 幂等。
	require.NoError(t, ApplyPostgreSQL(ctx, upgrade, dir))
}

// TestPostgreSQLRefundReviewAndInboxUpgrade 验证从 000018 升级至 000020（含 000019）的存量回填、新表/约束/索引、空库一致性与 Phase 2 隔离边界。
func TestPostgreSQLRefundReviewAndInboxUpgrade(t *testing.T) {
	ctx := t.Context()
	dir := filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	upgrade := newPostgresFixture(t).admin
	fresh := newPostgresFixture(t).admin
	files, err := migration.NewRunner(upgrade, os.DirFS(dir)).Discover()
	require.NoError(t, err)
	previous := fstest.MapFS{}
	for _, file := range files {
		if file.Version <= "000018" {
			previous[file.FileName] = &fstest.MapFile{Data: []byte(file.SQL)}
		}
	}
	applied, err := migration.NewRunner(upgrade, previous).Up(ctx)
	require.NoError(t, err)
	require.Contains(t, applied, "000018")

	// 准备 000018 存量数据：商户（ALIPAY 与 EPAY）、积分账户、档位、3 笔充值/支付/退款单（覆盖 POINTS / CREDIT_PAUSE / NONE 三种 hold_mode）以及商品/订单/交付/权益。
	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_payment_merchant
		(id,channel,merchant_ref,app_ref,name,gateway_url,revision,tenant_id,create_time,update_time) VALUES
		(811,'ALIPAY','m-alipay','app-1','存量支付宝','',1,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP),
		(812,'EPAY','m-epay','key-1','存量易支付','https://epay.example.test',1,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_payment_credential
		(id,merchant_id,channel,version,key_id,ciphertext,tenant_id,create_time)
		VALUES (813,811,'ALIPAY',1,'k1',decode('01','hex'),'shop',LOCALTIMESTAMP)`)
	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_asset_account
		(id,owner_id,asset_type,available,lock_version,tenant_id,create_time,update_time)
		VALUES (821,1001,'POINTS',100,10,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_asset_entry
		(id,account_id,account_revision,delta,before_value,after_value,source_type,source_id,reason,reversal_of_id,tenant_id,create_time) VALUES
		(831,821,1,100,0,100,'RECHARGE',841,'充值1',NULL,'shop',LOCALTIMESTAMP),
		(832,821,2,-100,100,0,'REFUND_HOLD',861,'退款占分',NULL,'shop',LOCALTIMESTAMP),
		(833,821,3,100,0,100,'RECHARGE',843,'充值3',NULL,'shop',LOCALTIMESTAMP)`)
	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_recharge_package
		(id,name,amount_fen,points,tenant_id,create_time,update_time)
		VALUES (825,'标准包',1000,100,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_recharge_order
		(id,buyer_id,account_id,request_id,request_hash,package_id,package_revision,package_name,amount_fen,points,credit_state,credit_entry_id,tenant_id,create_time,update_time) VALUES
		(841,1001,821,'req_legacy_points_001',decode(repeat('01',32),'hex'),825,1,'标准包',1000,100,'CREDITED',831,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP),
		(842,1001,821,'req_legacy_pause_0002',decode(repeat('02',32),'hex'),825,1,'标准包',1000,100,'REFUND_HELD',NULL,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP),
		(843,1001,821,'req_legacy_none_00003',decode(repeat('03',32),'hex'),825,1,'标准包',1000,100,'CREDITED',833,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_payment_order
		(id,recharge_id,merchant_id,channel,merchant_revision,credential_version,method,terminal,merchant_order_no,channel_trade_no,state,paid_at,expires_at,tenant_id,create_time,update_time) VALUES
		(851,841,811,'ALIPAY',1,1,'ALIPAY','DESKTOP','P851','T851','PAID',LOCALTIMESTAMP,LOCALTIMESTAMP,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP),
		(852,842,811,'ALIPAY',1,1,'ALIPAY','DESKTOP','P852','T852','PAID',LOCALTIMESTAMP,LOCALTIMESTAMP,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP),
		(853,843,811,'ALIPAY',1,1,'ALIPAY','DESKTOP','P853','T853','PAID',LOCALTIMESTAMP,LOCALTIMESTAMP,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_payment_refund
		(id,payment_id,merchant_id,request_id,reason,merchant_refund_no,state,hold_entry_id,tenant_id,create_time,update_time) VALUES
		(861,851,811,'ref_legacy_points_001','占分退款','R861','PENDING',832,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP),
		(862,852,811,'ref_legacy_pause_0002','暂停入账退款','R862','PENDING',NULL,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP),
		(863,853,811,'ref_legacy_none_00003','不足挂起','R863','NEEDS_REVIEW',NULL,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`)

	require.NoError(t, ApplyPostgreSQL(ctx, upgrade, dir))
	require.NoError(t, ApplyPostgreSQL(ctx, fresh, dir))

	upgraded, err := inspectPostgreSQL(ctx, upgrade)
	require.NoError(t, err)
	initialized, err := inspectPostgreSQL(ctx, fresh)
	require.NoError(t, err)
	require.Equal(t, initialized, upgraded)

	// 1. 验证存量 hold_mode 精确回填与默认列值。
	for id, wantMode := range map[int64]string{861: "POINTS", 862: "CREDIT_PAUSE", 863: "NONE"} {
		var initiator, holdMode string
		var rev int64
		require.NoError(t, upgrade.Raw(`SELECT initiator_type, hold_mode, revision FROM blade_commerce_payment_refund WHERE id = ?`, id).
			Row().Scan(&initiator, &holdMode, &rev))
		require.Equal(t, "ADMIN", initiator)
		require.Equal(t, wantMode, holdMode)
		require.EqualValues(t, 1, rev)
	}

	// 2. 验证商户退款开关默认 false、EPAY 禁止开启、allow_user_refund => allow_refund。
	var allowRefund, allowUserRefund bool
	require.NoError(t, upgrade.Raw(`SELECT allow_refund, allow_user_refund FROM blade_commerce_payment_merchant WHERE id = 811`).
		Row().Scan(&allowRefund, &allowUserRefund))
	require.False(t, allowRefund)
	require.False(t, allowUserRefund)
	verifyPostgresSQLState(t, upgrade.Exec(`UPDATE blade_commerce_payment_merchant SET allow_refund = true WHERE id = 812`).Error, "23514")
	verifyPostgresSQLState(t, upgrade.Exec(`UPDATE blade_commerce_payment_merchant SET allow_user_refund = true WHERE id = 812`).Error, "23514")
	verifyPostgresSQLState(t, upgrade.Exec(`UPDATE blade_commerce_payment_merchant SET allow_user_refund = true WHERE id = 811`).Error, "23514")
	postgresMustExec(t, upgrade, `UPDATE blade_commerce_payment_merchant SET allow_refund = true, allow_user_refund = true WHERE id = 811`)

	// 3. 验证退款表 11 条显式命名约束、部分唯一索引 uq_c_payment_refund_active 与 ix_c_payment_refund_review。
	var constraintCount int
	require.NoError(t, upgrade.Raw(`SELECT COUNT(*) FROM pg_constraint WHERE conrelid = 'blade_commerce_payment_refund'::regclass AND contype = 'c' AND conname LIKE 'ck_c_payment_refund_%'`).
		Row().Scan(&constraintCount))
	require.Equal(t, 11, constraintCount)

	// 拒绝 REJECTED 缺少审批元数据；拒绝 CANCELLED 缺少 cancelled_at；拒绝 NEEDS_REVIEW 为 USER。
	verifyPostgresSQLState(t, upgrade.Exec(`INSERT INTO blade_commerce_payment_refund
		(id,payment_id,merchant_id,request_id,reason,merchant_refund_no,state,initiator_type,hold_mode,tenant_id,create_time,update_time)
		VALUES (864,851,811,'ref_reject_bad_000001','理由','R864','REJECTED','USER','NONE','shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`).Error, "23514")
	verifyPostgresSQLState(t, upgrade.Exec(`INSERT INTO blade_commerce_payment_refund
		(id,payment_id,merchant_id,request_id,reason,merchant_refund_no,state,initiator_type,hold_mode,tenant_id,create_time,update_time)
		VALUES (865,851,811,'ref_cancel_bad_000001','理由','R865','CANCELLED','USER','NONE','shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`).Error, "23514")
	verifyPostgresSQLState(t, upgrade.Exec(`INSERT INTO blade_commerce_payment_refund
		(id,payment_id,merchant_id,request_id,reason,merchant_refund_no,state,initiator_type,hold_mode,tenant_id,create_time,update_time)
		VALUES (866,851,811,'ref_needs_user_000001','理由','R866','NEEDS_REVIEW','USER','NONE','shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`).Error, "23514")

	// 同一支付单已有 1 条 REJECTED + 1 条 CANCELLED 时允许再建 1 条 PENDING_REVIEW，但禁止再并发建第 2 条 PENDING_REVIEW。
	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_recharge_order
		(id,buyer_id,account_id,request_id,request_hash,package_id,package_revision,package_name,amount_fen,original_amount_fen,points,credit_state,tenant_id,create_time,update_time)
		VALUES (844,1001,821,'req_review_flow_00004',decode(repeat('04',32),'hex'),825,1,'标准包',1000,1000,100,'PENDING','shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_payment_order
		(id,recharge_id,merchant_id,channel,merchant_revision,credential_version,method,terminal,merchant_order_no,channel_trade_no,state,paid_at,expires_at,tenant_id,create_time,update_time)
		VALUES (854,844,811,'ALIPAY',1,1,'ALIPAY','DESKTOP','P854','T854','PAID',LOCALTIMESTAMP,LOCALTIMESTAMP,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_payment_refund
		(id,payment_id,merchant_id,request_id,reason,merchant_refund_no,state,initiator_type,hold_mode,reviewed_by,reviewed_at,review_note,tenant_id,create_time,update_time)
		VALUES (871,854,811,'ref_flow_rejected_001','理由','R871','REJECTED','USER','NONE',9001,LOCALTIMESTAMP,'已核实不可退','shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_payment_refund
		(id,payment_id,merchant_id,request_id,reason,merchant_refund_no,state,initiator_type,hold_mode,cancelled_at,tenant_id,create_time,update_time)
		VALUES (872,854,811,'ref_flow_cancel_00002','理由','R872','CANCELLED','USER','NONE',LOCALTIMESTAMP,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_payment_refund
		(id,payment_id,merchant_id,request_id,reason,merchant_refund_no,state,initiator_type,hold_mode,tenant_id,create_time,update_time)
		VALUES (873,854,811,'ref_flow_pending_0003','理由','R873','PENDING_REVIEW','USER','CREDIT_PAUSE','shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	verifyPostgresSQLState(t, upgrade.Exec(`INSERT INTO blade_commerce_payment_refund
		(id,payment_id,merchant_id,request_id,reason,merchant_refund_no,state,initiator_type,hold_mode,tenant_id,create_time,update_time)
		VALUES (874,854,811,'ref_flow_dup_00000004','理由','R874','PENDING_REVIEW','USER','NONE','shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`).Error, "23505")

	// 4. 验证商品/订单项/交付/权益扩展列及约束，同时确认 Phase 2 状态仍被严禁。
	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_category (id,name,tenant_id,create_time,update_time)
		VALUES (881,'测试类目','shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_product
		(id,category_id,code,name,delivery_type,description,tenant_id,create_time,update_time)
		VALUES (882,881,'p-card','卡密商品','CARD','','shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	var prodRefundable bool
	require.NoError(t, upgrade.Raw(`SELECT refundable FROM blade_commerce_product WHERE id = 882`).Row().Scan(&prodRefundable))
	require.False(t, prodRefundable)

	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_sku
		(id,product_id,code,name,points_price,sale_revision,lock_version,tenant_id,create_time,update_time)
		VALUES (883,882,'s-card','规格1',10,1,1,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_card_batch
		(id,sku_id,request_id,source_name,content_digest,card_count,tenant_id,create_user,create_dept,create_time,update_user,update_time)
		VALUES (884,883,'batch_req_884','batch',repeat('01',32),1,'shop',1,0,LOCALTIMESTAMP,1,LOCALTIMESTAMP)`)
	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_product_asset
		(id,sku_id,version,attach_id,resource_version,display_name,content_sha256,tenant_id,create_user,create_dept,create_time)
		VALUES (886,883,1,886,'v1','guide.pdf',repeat('02',32),'shop',1,0,LOCALTIMESTAMP)`)
	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_order
		(id,order_no,buyer_id,total_points,settlement_method,unit,status,completed_time,tenant_id,create_user,create_dept,create_time,update_user,update_time)
		VALUES (887,'ORD887',1001,10,'POINTS','POINT',1,LOCALTIMESTAMP,'shop',1001,0,LOCALTIMESTAMP,1001,LOCALTIMESTAMP)`)
	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_order_item
		(id,order_id,product_id,sku_id,product_name,sku_name,sku_code,sale_revision,delivery_type,points_price,quantity,total_points,product_asset_id,asset_display_name,tenant_id,create_user,create_dept,create_time)
		VALUES (888,887,882,883,'卡密商品','规格1','s-card',1,'FILE',10,1,10,886,'guide.pdf','shop',1001,0,LOCALTIMESTAMP)`)
	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_card
		(id,sku_id,batch_id,ciphertext,key_version,content_hash,order_item_id,sold_time,status,tenant_id,create_user,create_dept,create_time,update_user,update_time)
		VALUES (885,883,884,decode('01','hex'),'k1',repeat('01',32),888,LOCALTIMESTAMP,2,'shop',1,0,LOCALTIMESTAMP,1,LOCALTIMESTAMP)`)
	// Phase 2 boundary: card status=4 尚未放开。
	verifyPostgresSQLState(t, upgrade.Exec(`UPDATE blade_commerce_card SET status = 4 WHERE id = 885`).Error, "23514")
	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_entitlement
		(id,buyer_id,order_item_id,product_asset_id,tenant_id,create_user,create_dept,create_time,update_user,update_time)
		VALUES (889,1001,888,886,'shop',1001,0,LOCALTIMESTAMP,1001,LOCALTIMESTAMP)`)
	// Phase 2 boundary: entitlement status=2 尚未放开。
	verifyPostgresSQLState(t, upgrade.Exec(`UPDATE blade_commerce_entitlement SET status = 2 WHERE id = 889`).Error, "23514")
	// 下载一致性 CHECK：count > 0 必须配对 first_downloaded_at 非空，反之亦然。
	verifyPostgresSQLState(t, upgrade.Exec(`UPDATE blade_commerce_entitlement SET download_count = 1 WHERE id = 889`).Error, "23514")
	verifyPostgresSQLState(t, upgrade.Exec(`UPDATE blade_commerce_entitlement SET first_downloaded_at = LOCALTIMESTAMP WHERE id = 889`).Error, "23514")
	postgresMustExec(t, upgrade, `UPDATE blade_commerce_entitlement SET download_count = 1, first_downloaded_at = LOCALTIMESTAMP WHERE id = 889`)

	// FILE 交付不允许写入 first_viewed_at。
	postgresMustExec(t, upgrade, `INSERT INTO blade_commerce_delivery
		(id,order_item_id,unit_no,delivery_type,entitlement_id,tenant_id,create_user,create_dept,create_time)
		VALUES (890,888,1,'FILE',889,'shop',1001,0,LOCALTIMESTAMP)`)
	verifyPostgresSQLState(t, upgrade.Exec(`UPDATE blade_commerce_delivery SET first_viewed_at = LOCALTIMESTAMP WHERE id = 890`).Error, "23514")

	// 5. 验证 blade_desk_inbox 与 blade_desk_notification_preference 物理列序、约束及索引（且 Phase 2 撤回表不存在）。
	var inboxCols []string
	require.NoError(t, upgrade.Raw(`
		SELECT a.attname FROM pg_attribute a
		JOIN pg_class c ON c.oid = a.attrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = current_schema() AND c.relname = 'blade_desk_inbox' AND a.attnum > 0 AND NOT a.attisdropped
		ORDER BY a.attnum`).Scan(&inboxCols).Error)
	require.Equal(t, []string{
		"id", "recipient_user_id", "event_type", "biz_type", "biz_id", "title", "summary",
		"action_url", "action_status", "handled_by", "handled_by_name", "handled_at", "handle_result",
		"is_read", "read_time", "channel_mask", "tenant_id",
		"create_user", "create_dept", "create_time", "update_user", "update_time", "status", "is_deleted",
	}, inboxCols)

	var prefCols []string
	require.NoError(t, upgrade.Raw(`
		SELECT a.attname FROM pg_attribute a
		JOIN pg_class c ON c.oid = a.attrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = current_schema() AND c.relname = 'blade_desk_notification_preference' AND a.attnum > 0 AND NOT a.attisdropped
		ORDER BY a.attnum`).Scan(&prefCols).Error)
	require.Equal(t, []string{
		"id", "user_id", "event_type", "inbox_enabled", "email_enabled", "tenant_id",
		"create_user", "create_dept", "create_time", "update_user", "update_time", "status", "is_deleted",
	}, prefCols)

	postgresMustExec(t, upgrade, `INSERT INTO blade_desk_inbox
		(id,recipient_user_id,event_type,biz_type,biz_id,title,tenant_id,create_time,update_time)
		VALUES (901,2001,'PAYMENT_REFUND_PENDING','PAYMENT_REFUND',873,'新退款待审核','shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	verifyPostgresSQLState(t, upgrade.Exec(`INSERT INTO blade_desk_inbox
		(id,recipient_user_id,event_type,biz_type,biz_id,title,tenant_id,create_time,update_time)
		VALUES (902,2001,'PAYMENT_REFUND_PENDING','PAYMENT_REFUND',873,'重复通知','shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`).Error, "23505")
	verifyPostgresSQLState(t, upgrade.Exec(`UPDATE blade_desk_inbox SET is_read = true WHERE id = 901`).Error, "23514")
	verifyPostgresSQLState(t, upgrade.Exec(`UPDATE blade_desk_inbox SET action_status = 'HANDLED' WHERE id = 901`).Error, "23514")
	postgresMustExec(t, upgrade, `UPDATE blade_desk_inbox SET action_status = 'HANDLED', handled_by = 2001, handled_by_name = '运营A', handled_at = LOCALTIMESTAMP, handle_result = 'APPROVED', is_read = true, read_time = LOCALTIMESTAMP WHERE id = 901`)

	postgresMustExec(t, upgrade, `INSERT INTO blade_desk_notification_preference
		(id,user_id,event_type,inbox_enabled,email_enabled,tenant_id,create_time,update_time)
		VALUES (911,2001,'PAYMENT_REFUND_PENDING',false,false,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	verifyPostgresSQLState(t, upgrade.Exec(`INSERT INTO blade_desk_notification_preference
		(id,user_id,event_type,inbox_enabled,email_enabled,tenant_id,create_time,update_time)
		VALUES (912,2001,'PAYMENT_REFUND_PENDING',true,false,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`).Error, "23505")

	var phase2Count int
	require.NoError(t, upgrade.Raw(`
		SELECT COUNT(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = current_schema() AND c.relname IN ('blade_commerce_order_revocation', 'blade_vpn_revocation')`).Row().Scan(&phase2Count))
	require.Zero(t, phase2Count)
}

func assertOneInsert(t *testing.T, db *gorm.DB, statement string, first, second []any) {
	t.Helper()
	start := make(chan struct{})
	results := make(chan error, 2)
	for _, args := range [][]any{first, second} {
		go func() {
			<-start
			results <- db.WithContext(t.Context()).Exec(statement, args...).Error
		}()
	}
	close(start)
	firstErr, secondErr := <-results, <-results
	if firstErr == nil {
		verifyPostgresSQLState(t, secondErr, "23505")
		return
	}
	require.NoError(t, secondErr)
	verifyPostgresSQLState(t, firstErr, "23505")
}

func verifyPostgresSQLState(t *testing.T, err error, code string) {
	t.Helper()
	var e *pgconn.PgError
	require.ErrorAs(t, err, &e)
	require.Equal(t, code, e.Code)
}
