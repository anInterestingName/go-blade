// Package schema 验证商城的 PostgreSQL 迁移和运行结构。
package schema

import (
	"context"
	"crypto/sha256"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"os"

	"github.com/go-blade/pkg/migration"
	"gorm.io/gorm"
)

//go:embed postgres_manifest.json
var postgresManifestJSON []byte

type postgresManifest struct {
	Baseline map[string]string `json:"baseline"`
	Tables   map[string]string `json:"tables"`
}

type postgresTableState struct {
	Name       string
	Readable   bool
	Definition string
}

var postgresCommerceTables = []string{
	"blade_commerce_asset_account", "blade_commerce_asset_entry", "blade_commerce_card",
	"blade_commerce_card_batch", "blade_commerce_category", "blade_commerce_custom_recharge_policy", "blade_commerce_delivery",
	"blade_commerce_direct_purchase", "blade_commerce_entitlement", "blade_commerce_fulfillment_task", "blade_commerce_order",
	"blade_commerce_order_item", "blade_commerce_product", "blade_commerce_product_asset",
	"blade_commerce_payment_address", "blade_commerce_payment_binding", "blade_commerce_payment_credential", "blade_commerce_payment_discrepancy",
	"blade_commerce_payment_merchant", "blade_commerce_payment_order", "blade_commerce_payment_policy", "blade_commerce_payment_refund",
	"blade_commerce_promo_batch", "blade_commerce_promo_campaign", "blade_commerce_promo_code", "blade_commerce_promo_usage",
	"blade_commerce_recharge_order", "blade_commerce_recharge_package",
	"blade_commerce_request", "blade_commerce_service_binding", "blade_commerce_settlement", "blade_commerce_shop_policy", "blade_commerce_sku",
	"blade_commerce_upgrade_quote",
}

func expectedPostgreSQL() (postgresManifest, error) {
	var m postgresManifest
	err := json.Unmarshal(postgresManifestJSON, &m)
	return m, err
}

// ApplyPostgreSQL 应用版本化迁移并核对商城结构及发布基线校验和。
func ApplyPostgreSQL(ctx context.Context, db *gorm.DB, dir string) error {
	if db == nil || db.Dialector.Name() != "postgres" {
		return errors.New("PostgreSQL deployment migration requires a PostgreSQL connection")
	}
	m, err := expectedPostgreSQL()
	if err != nil {
		return err
	}
	fsys := os.DirFS(dir)
	runner := migration.NewRunner(db, fsys)
	files, err := runner.Discover()
	if err != nil {
		return err
	}
	if len(files) < 2 || len(m.Baseline) != 2 {
		return errors.New("PostgreSQL structure and reference seed migrations are required")
	}
	for i, version := range []string{"000001", "000002"} {
		if files[i].Version != version || files[i].Checksum != m.Baseline[version] {
			return fmt.Errorf("PostgreSQL baseline version %s does not match verified manifest", version)
		}
	}
	return db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if _, err := migration.NewRunner(tx, fsys).Up(ctx); err != nil {
			return err
		}
		return VerifyPostgreSQL(ctx, tx)
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
}

// VerifyPostgreSQL 核对当前 schema 中商城表的列、约束、索引及读取权限，仅访问系统目录。
func VerifyPostgreSQL(ctx context.Context, db *gorm.DB) error {
	m, err := expectedPostgreSQL()
	if err != nil {
		return err
	}
	if len(m.Tables) != len(postgresCommerceTables) {
		return errors.New("incomplete PostgreSQL commerce manifest")
	}
	states, err := inspectPostgreSQL(ctx, db)
	if err != nil {
		return err
	}
	for _, name := range postgresCommerceTables {
		state, exists := states[name]
		if !exists || !state.Readable {
			return fmt.Errorf("PostgreSQL commerce table unavailable: %s", name)
		}
		if postgresDefinitionChecksum(state) != m.Tables[name] {
			return fmt.Errorf("PostgreSQL commerce schema drift: %s", name)
		}
	}
	return VerifyPostgreSQLArchitectureRedlines(ctx, db)
}

// VerifyPostgreSQLArchitectureRedlines 校验当前 schema 中不存在外键、业务 CHECK、非内部触发器与生成列。
func VerifyPostgreSQLArchitectureRedlines(ctx context.Context, db *gorm.DB) error {
	if db == nil || db.Dialector.Name() != "postgres" {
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

func postgresDefinitionChecksum(state postgresTableState) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(state.Definition)))
}

func inspectPostgreSQL(ctx context.Context, db *gorm.DB) (map[string]postgresTableState, error) {
	var rows []postgresTableState
	err := db.WithContext(ctx).Raw(postgresCommerceCatalog, postgresCommerceTables).Scan(&rows).Error
	if err != nil {
		return nil, err
	}
	states := make(map[string]postgresTableState, len(rows))
	for _, row := range rows {
		states[row.Name] = row
	}
	return states, nil
}

const postgresCommerceCatalog = `
SELECT t.relname AS name, pg_catalog.has_table_privilege(t.oid, 'SELECT') AS readable,
       pg_catalog.jsonb_build_object(
         'columns', (
           SELECT pg_catalog.jsonb_agg(pg_catalog.jsonb_build_array(
             a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod), a.attnotnull,
             a.attidentity, a.attgenerated, col.collname, col.collprovider, col.collisdeterministic,
             col.colllocale, col.collcollate, pg_catalog.pg_get_expr(d.adbin, t.oid)
           ) ORDER BY a.attnum)
           FROM pg_catalog.pg_attribute a
           LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid = t.oid AND d.adnum = a.attnum
           LEFT JOIN pg_catalog.pg_collation col ON col.oid = a.attcollation
           WHERE a.attrelid = t.oid AND a.attnum > 0 AND NOT a.attisdropped
         ),
         'constraints', (
           SELECT pg_catalog.jsonb_agg(pg_catalog.jsonb_build_array(
             k.conname, k.contype, k.convalidated, k.conenforced, k.condeferrable, k.condeferred,
             pg_catalog.pg_get_constraintdef(k.oid),
             CASE WHEN k.contype = 'f' THEN foreign_table.relnamespace = t.relnamespace END
           ) ORDER BY k.conname COLLATE "C")
           FROM pg_catalog.pg_constraint k
           LEFT JOIN pg_catalog.pg_class foreign_table ON foreign_table.oid = k.confrelid
           WHERE k.conrelid = t.oid AND k.contype IN ('p', 'u', 'c', 'f', 'x')
         ),
         'indexes', (
           SELECT pg_catalog.jsonb_agg(pg_catalog.jsonb_build_array(
             ix.relname, am.amname, i.indnkeyatts, i.indisprimary, i.indisunique, i.indnullsnotdistinct,
             i.indisvalid, i.indisready, i.indimmediate, pg_catalog.pg_get_expr(i.indpred, t.oid),
             ARRAY(SELECT pg_catalog.pg_get_indexdef(i.indexrelid, position, false)
                   FROM pg_catalog.generate_series(1, i.indnatts) AS positions(position) ORDER BY position)
           ) ORDER BY ix.relname COLLATE "C")
           FROM pg_catalog.pg_index i
           JOIN pg_catalog.pg_class ix ON ix.oid = i.indexrelid
           JOIN pg_catalog.pg_am am ON am.oid = ix.relam
           WHERE i.indrelid = t.oid
         )
       )::text AS definition
FROM pg_catalog.pg_class t
JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
WHERE n.nspname = current_schema() AND t.relkind = 'r' AND t.relpersistence = 'p' AND t.relname IN ?`
