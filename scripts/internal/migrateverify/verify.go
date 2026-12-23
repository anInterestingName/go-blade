// Package migrateverify 提供全库 PostgreSQL 迁移执行与全服务核心表清单存在性校验。
package migrateverify

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"slices"
	"sort"

	"github.com/go-blade/pkg/job"
	"github.com/go-blade/pkg/migration"
	"github.com/jackc/pgx/v5/pgxpool"
	"gorm.io/gorm"
)

// BaselineChecksums 锁定 PostgreSQL 000001 与 000002 基线迁移脚本的 SHA-256 校验和，防止误用非 PostgreSQL 迁移目录。
var BaselineChecksums = map[string]string{
	"000001": "85ee4b215d54ab56a919bf3aea270ad7cd29298cecbbb83f432324ac91377577",
	"000002": "773147f016b607103a0cda5a4f1b22de715d32223936e48549b83cf4fe900870",
}

// ServiceTables 按核心业务服务域登记全部必须存在的 PostgreSQL 运行表清单。
var ServiceTables = map[string][]string{
	"system": {
		"blade_dept",
		"blade_dict",
		"blade_log_api",
		"blade_log_error",
		"blade_log_usual",
		"blade_mail_brand_profile",
		"blade_mail_channel",
		"blade_mail_credential",
		"blade_mail_delivery_log",
		"blade_mail_template",
		"blade_menu",
		"blade_mq_outbox",
		"blade_param",
		"blade_post",
		"blade_region",
		"blade_role",
		"blade_role_menu",
		"blade_setting_audit",
		"blade_system_setting_doc",
		"blade_tag",
		"blade_tag_category",
		"blade_tenant",
		"blade_top_menu",
		"blade_top_menu_setting",
		"blade_user",
	},
	"auth": {
		"blade_auth_browser_session",
		"blade_auth_client",
		"blade_auth_client_operation",
		"blade_auth_email_binding",
		"blade_auth_email_code",
		"blade_auth_email_flow",
		"blade_auth_email_rate",
		"blade_auth_email_recovery",
		"blade_auth_session_consumed",
	},
	"desk": {
		"blade_desk_inbox",
		"blade_desk_notification_preference",
		"blade_notice",
		"blade_notice_read",
		"blade_notif_delivery",
		"blade_notif_digest_bucket",
		"blade_notif_event_record",
		"blade_notif_template",
		"blade_notif_user_state",
		"blade_notif_webhook_channel",
		"blade_report",
		"blade_report_design_session",
	},
	"resource": {
		"blade_attach",
		"blade_attach_upload_session",
		"blade_oss",
	},
	"ai": {
		"blade_ai_prompt",
		"blade_ai_prompt_version",
	},
	"vpn": {
		"blade_vpn_account",
		"blade_vpn_account_operation",
		"blade_vpn_panel",
		"blade_vpn_panel_inbound",
		"blade_vpn_panel_plan",
		"blade_vpn_plan",
		"blade_vpn_plan_version",
		"blade_vpn_subscription",
	},
	"commerce": {
		"blade_commerce_asset_account",
		"blade_commerce_asset_entry",
		"blade_commerce_card",
		"blade_commerce_card_batch",
		"blade_commerce_category",
		"blade_commerce_custom_recharge_policy",
		"blade_commerce_delivery",
		"blade_commerce_direct_purchase",
		"blade_commerce_entitlement",
		"blade_commerce_fulfillment_task",
		"blade_commerce_order",
		"blade_commerce_order_item",
		"blade_commerce_payment_address",
		"blade_commerce_payment_binding",
		"blade_commerce_payment_credential",
		"blade_commerce_payment_discrepancy",
		"blade_commerce_payment_merchant",
		"blade_commerce_payment_order",
		"blade_commerce_payment_policy",
		"blade_commerce_payment_refund",
		"blade_commerce_product",
		"blade_commerce_product_asset",
		"blade_commerce_promo_batch",
		"blade_commerce_promo_campaign",
		"blade_commerce_promo_code",
		"blade_commerce_promo_usage",
		"blade_commerce_recharge_order",
		"blade_commerce_recharge_package",
		"blade_commerce_request",
		"blade_commerce_service_binding",
		"blade_commerce_settlement",
		"blade_commerce_shop_policy",
		"blade_commerce_sku",
		"blade_commerce_upgrade_quote",
	},
}

// RiverCoreTables 列出每个独立 River Schema 必须就绪且可读的核心运行表。
var RiverCoreTables = []string{"river_job", "river_leader"}

// RequiredLogIndexes 列出 000025 与 000030 迁移必须就绪的后台清理及日志分页核心索引。
var RequiredLogIndexes = []string{
	"idx_outbox_sent_updated",
	"idx_log_api_created_id",
	"idx_log_error_created_id",
	"idx_mail_delivery_log_created_id",
	"idx_log_usual_create_time_id",
	"idx_log_api_tenant_id_desc",
	"idx_log_error_tenant_id_desc",
	"idx_log_usual_tenant_time_id_desc",
}

type tableExistenceRow struct {
	Name     string
	Readable bool
}

type schemaTableExistenceRow struct {
	SchemaName string `gorm:"column:schema_name"`
	Name       string `gorm:"column:name"`
	Readable   bool   `gorm:"column:readable"`
}

// AllCoreTables 返回跨全部核心服务去重排序后的 PostgreSQL 表清单。
func AllCoreTables() []string {
	seen := make(map[string]struct{})
	var all []string
	for _, tables := range ServiceTables {
		for _, tbl := range tables {
			if _, ok := seen[tbl]; ok {
				continue
			}
			seen[tbl] = struct{}{}
			all = append(all, tbl)
		}
	}
	sort.Strings(all)
	return all
}

// ApplyAndVerifyPostgreSQL 执行版本化 PostgreSQL 增量迁移并校验全服务核心表均已存在且可读。
func ApplyAndVerifyPostgreSQL(ctx context.Context, db *gorm.DB, dir string) error {
	if db == nil || db.Dialector.Name() != "postgres" {
		return errors.New("PostgreSQL deployment migration requires a PostgreSQL connection")
	}
	fsys := os.DirFS(dir)
	runner := migration.NewRunner(db, fsys)
	files, err := runner.Discover()
	if err != nil {
		return err
	}
	if len(files) < 2 {
		return errors.New("PostgreSQL structure and reference seed migrations are required")
	}
	for i, version := range []string{"000001", "000002"} {
		if files[i].Version != version || files[i].Checksum != BaselineChecksums[version] {
			return fmt.Errorf("PostgreSQL baseline version %s does not match verified manifest", version)
		}
	}
	return db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if _, err := migration.NewRunner(tx, fsys).Up(ctx); err != nil {
			return err
		}
		if err := VerifyCoreTablesExist(ctx, tx); err != nil {
			return err
		}
		return VerifyLogIndexesExist(ctx, tx)
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
}

// VerifyCoreTablesExist 检查全部核心服务表在当前 schema 中存在且具备可读权限。
func VerifyCoreTablesExist(ctx context.Context, db *gorm.DB) error {
	if db == nil || db.Dialector.Name() != "postgres" {
		return errors.New("PostgreSQL table verification requires a PostgreSQL connection")
	}
	expected := AllCoreTables()
	var rows []tableExistenceRow
	err := db.WithContext(ctx).Raw(`
SELECT t.relname AS name, pg_catalog.has_table_privilege(t.oid, 'SELECT') AS readable
FROM pg_catalog.pg_class t
JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
WHERE n.nspname = current_schema() AND t.relkind = 'r' AND t.relpersistence = 'p' AND t.relname IN ?`, expected).Scan(&rows).Error
	if err != nil {
		return err
	}
	states := make(map[string]bool, len(rows))
	for _, row := range rows {
		states[row.Name] = row.Readable
	}

	services := make([]string, 0, len(ServiceTables))
	for svc := range ServiceTables {
		services = append(services, svc)
	}
	sort.Strings(services)

	for _, svc := range services {
		tables := slices.Clone(ServiceTables[svc])
		sort.Strings(tables)
		for _, tbl := range tables {
			readable, exists := states[tbl]
			if !exists || !readable {
				return fmt.Errorf("PostgreSQL %s table unavailable: %s", svc, tbl)
			}
		}
	}
	return nil
}

// VerifyLogIndexesExist 校验 000025 与 000030 迁移声明的日志留存清理与分页索引均已在当前 schema 就绪。
func VerifyLogIndexesExist(ctx context.Context, db *gorm.DB) error {
	if db == nil || db.Dialector == nil || db.Dialector.Name() != "postgres" {
		return errors.New("PostgreSQL index verification requires a PostgreSQL connection")
	}
	var existing []string
	err := db.WithContext(ctx).Raw(`
SELECT indexname
FROM pg_catalog.pg_indexes
WHERE schemaname = current_schema() AND indexname IN ?`, RequiredLogIndexes).Scan(&existing).Error
	if err != nil {
		return err
	}
	present := make(map[string]struct{}, len(existing))
	for _, idx := range existing {
		present[idx] = struct{}{}
	}
	for _, expected := range RequiredLogIndexes {
		if _, ok := present[expected]; !ok {
			return fmt.Errorf("PostgreSQL required log index missing: %s", expected)
		}
	}
	return nil
}

// ApplyAndVerifyRiverSchemas 幂等迁移指定 River 独立 Schema（缺省为 job.DefaultRiverSchemas），
// 并校验各 Schema 的 river_job/river_leader 就绪可读以及 current_schema()（public）满足零约束红线。
func ApplyAndVerifyRiverSchemas(ctx context.Context, db *gorm.DB, pool *pgxpool.Pool, schemas ...string) error {
	if db == nil || db.Dialector == nil || db.Dialector.Name() != "postgres" {
		return errors.New("PostgreSQL River migration verification requires a PostgreSQL connection")
	}
	if pool == nil {
		return errors.New("PostgreSQL River migration requires a valid pgx pool")
	}
	targets := schemas
	if len(targets) == 0 {
		targets = job.DefaultRiverSchemas
	}
	if err := job.MigrateRiverSchemas(ctx, pool, targets...); err != nil {
		return err
	}
	if err := VerifyRiverSchemasExist(ctx, db, targets...); err != nil {
		return err
	}
	return VerifyPublicArchitectureRedlines(ctx, db)
}

// VerifyRiverSchemasExist 校验全部指定 River 独立 Schema 的 river_job 与 river_leader 表已存在且可读，
// 并反向确认 current_schema()（public）中不存在任何 river_* 表。
func VerifyRiverSchemasExist(ctx context.Context, db *gorm.DB, schemas ...string) error {
	if db == nil || db.Dialector == nil || db.Dialector.Name() != "postgres" {
		return errors.New("PostgreSQL River schema verification requires a PostgreSQL connection")
	}
	targets := schemas
	if len(targets) == 0 {
		targets = job.DefaultRiverSchemas
	}
	dedup := make([]string, 0, len(targets))
	seen := make(map[string]struct{}, len(targets))
	for _, s := range targets {
		if err := job.ValidateRiverSchema(s); err != nil {
			return err
		}
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		dedup = append(dedup, s)
	}

	var rows []schemaTableExistenceRow
	err := db.WithContext(ctx).Raw(`
SELECT n.nspname AS schema_name, t.relname AS name, pg_catalog.has_table_privilege(t.oid, 'SELECT') AS readable
FROM pg_catalog.pg_class t
JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
WHERE n.nspname IN ? AND t.relkind = 'r' AND t.relpersistence IN ('p', 'u') AND t.relname IN ?`, dedup, RiverCoreTables).Scan(&rows).Error
	if err != nil {
		return err
	}

	states := make(map[string]bool, len(rows))
	for _, row := range rows {
		states[row.SchemaName+"."+row.Name] = row.Readable
	}

	for _, schemaName := range dedup {
		for _, tbl := range RiverCoreTables {
			readable, exists := states[schemaName+"."+tbl]
			if !exists || !readable {
				return fmt.Errorf("PostgreSQL River table unavailable: %s.%s", schemaName, tbl)
			}
		}
	}

	var publicRiverCount int64
	if err := db.WithContext(ctx).Raw(`
SELECT count(*)
FROM pg_catalog.pg_class t
JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
WHERE n.nspname = current_schema() AND t.relname LIKE 'river_%'`).Scan(&publicRiverCount).Error; err != nil {
		return err
	}
	if publicRiverCount != 0 {
		return fmt.Errorf("PostgreSQL public schema must not contain river_* tables: found %d", publicRiverCount)
	}
	return nil
}

// VerifyPublicArchitectureRedlines 校验当前业务 schema（public）满足架构红线：
// 零外键（f）、零业务 CHECK（c）、零非内部触发器与零生成列。
func VerifyPublicArchitectureRedlines(ctx context.Context, db *gorm.DB) error {
	if db == nil || db.Dialector == nil || db.Dialector.Name() != "postgres" {
		return errors.New("PostgreSQL architecture redline check requires a PostgreSQL connection")
	}
	var counts struct {
		Constraints int64 `gorm:"column:constraints"`
		Triggers    int64 `gorm:"column:triggers"`
		Generated   int64 `gorm:"column:generated"`
	}
	const query = `
SELECT
	(SELECT count(*)
	 FROM pg_catalog.pg_constraint k
	 JOIN pg_catalog.pg_class c ON c.oid = k.conrelid
	 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
	 WHERE n.nspname = current_schema() AND k.contype IN ('f', 'c')) AS constraints,
	(SELECT count(*)
	 FROM pg_catalog.pg_trigger t
	 JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
	 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
	 WHERE n.nspname = current_schema() AND NOT t.tgisinternal) AS triggers,
	(SELECT count(*)
	 FROM pg_catalog.pg_attribute a
	 JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
	 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
	 WHERE n.nspname = current_schema() AND a.attgenerated <> '' AND NOT a.attisdropped) AS generated`
	if err := db.WithContext(ctx).Raw(query).Scan(&counts).Error; err != nil {
		return err
	}
	if counts.Constraints != 0 || counts.Triggers != 0 || counts.Generated != 0 {
		return fmt.Errorf("PostgreSQL architecture redline violation: fk/check=%d triggers=%d generated=%d",
			counts.Constraints, counts.Triggers, counts.Generated)
	}
	return nil
}
