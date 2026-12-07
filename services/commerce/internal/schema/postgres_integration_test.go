//go:build integration

// Package schema 验证 PostgreSQL 结构与迁移历史。
package schema

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/migration"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

var updatePostgresManifest = flag.Bool("update-postgres-commerce-manifest", false, "从隔离 PostgreSQL 重建已审核基线的商城结构清单")

// TestPostgreSQLShopUXUpgrade 验证有存量数据的 000010 升级到经过校验的 000011 结构。
func TestPostgreSQLShopUXUpgrade(t *testing.T) {
	dir := filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	ctx := t.Context()
	fixture := newPostgresFixture(t)
	db := fixture.admin
	files, err := migration.NewRunner(db, os.DirFS(dir)).Discover()
	require.NoError(t, err)
	previous := fstest.MapFS{}
	for _, file := range files {
		if file.Version <= "000010" {
			previous[file.FileName] = &fstest.MapFile{Data: []byte(file.SQL)}
		}
	}
	applied, err := migration.NewRunner(db, previous).Up(ctx)
	require.NoError(t, err)
	require.Contains(t, applied, "000010")
	postgresMustExec(t, db, `INSERT INTO blade_commerce_category (id,name,tenant_id,create_time,update_time)
		VALUES (91001,'历史类目','shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	postgresMustExec(t, db, `INSERT INTO blade_commerce_product (id,category_id,code,name,delivery_type,description,tenant_id,create_time,update_time,usage_guide)
		VALUES (91002,91001,'legacy-card','历史卡密','CARD','','shop',LOCALTIMESTAMP,LOCALTIMESTAMP,'旧引导'),
		       (91003,91001,'legacy-file','历史资料','FILE','','shop',LOCALTIMESTAMP,LOCALTIMESTAMP,''),
		       (91004,91001,'legacy-service','历史服务','SERVICE','','shop',LOCALTIMESTAMP,LOCALTIMESTAMP,'')`)
	require.Error(t, db.Exec(`UPDATE blade_commerce_product SET usage_guide = '说明' WHERE tenant_id = 'shop' AND id = 91003`).Error)
	require.NoError(t, ApplyPostgreSQL(ctx, db, dir))
	var highlights, noticeMode, notice, guide string
	err = db.Raw(`SELECT highlights, notice_mode, exchange_notice, usage_guide FROM blade_commerce_product
		WHERE tenant_id = 'shop' AND id = 91002`).Row().Scan(&highlights, &noticeMode, &notice, &guide)
	require.NoError(t, err)
	require.Equal(t, []string{"[]", "default", "", "旧引导"}, []string{highlights, noticeMode, notice, guide})
	postgresMustExec(t, db, `UPDATE blade_commerce_product SET usage_guide = '说明' WHERE tenant_id = 'shop' AND id IN (91003,91004)`)
	require.True(t, db.Migrator().HasColumn("blade_commerce_product", "redeem_url"))
	require.NoError(t, VerifyPostgreSQLArchitectureRedlines(ctx, db))
	postgresMustExec(t, db, `INSERT INTO blade_commerce_shop_policy (id,tenant_id,create_time,update_time)
		VALUES (91001,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	require.Error(t, db.Exec(`INSERT INTO blade_commerce_shop_policy (id,tenant_id,create_time,update_time)
		VALUES (91002,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`).Error)
	postgresMustExec(t, db, `UPDATE blade_commerce_shop_policy SET is_deleted = 1 WHERE id = 91001 AND tenant_id = 'shop'`)
	postgresMustExec(t, db, `INSERT INTO blade_commerce_shop_policy (id,tenant_id,create_time,update_time)
		VALUES (91002,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	all, err := migration.NewRunner(db, os.DirFS(dir)).Applied(ctx)
	require.NoError(t, err)
	require.Len(t, all, len(files))
	require.NoError(t, ApplyPostgreSQL(ctx, db, dir))
}

// TestPostgreSQLCardDeliveryV2Upgrade 验证存量 000026 升级至 000027 的列默认值、红线合规与软删除重导索引。
func TestPostgreSQLCardDeliveryV2Upgrade(t *testing.T) {
	dir := filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	ctx := t.Context()
	fixture := newPostgresFixture(t)
	db := fixture.admin
	files, err := migration.NewRunner(db, os.DirFS(dir)).Discover()
	require.NoError(t, err)
	previous := fstest.MapFS{}
	for _, file := range files {
		if file.Version <= "000026" {
			previous[file.FileName] = &fstest.MapFile{Data: []byte(file.SQL)}
		}
	}
	applied, err := migration.NewRunner(db, previous).Up(ctx)
	require.NoError(t, err)
	require.Contains(t, applied, "000026")

	postgresMustExec(t, db, `INSERT INTO blade_commerce_category (id,name,tenant_id,create_time,update_time)
		VALUES (92001,'卡密升级类目','000000',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	postgresMustExec(t, db, `INSERT INTO blade_commerce_product (id,category_id,code,name,delivery_type,description,tenant_id,create_time,update_time)
		VALUES (92002,92001,'card-v2-p','卡密商品','CARD','','000000',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	postgresMustExec(t, db, `INSERT INTO blade_commerce_sku (id,product_id,code,name,points_price,tenant_id,create_time,update_time)
		VALUES (92003,92002,'card-v2-s1','美区','100','000000',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	postgresMustExec(t, db, `INSERT INTO blade_commerce_card_batch (id,sku_id,request_id,source_name,content_digest,card_count,tenant_id,create_time,update_time)
		VALUES (92004,92003,'req-92004','legacy-batch','0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef',1,'000000',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	postgresMustExec(t, db, `INSERT INTO blade_commerce_card (id,sku_id,batch_id,ciphertext,key_version,content_hash,tenant_id,create_time,update_time,status,is_deleted)
		VALUES (92005,92003,92004,'\x0102'::bytea,'v1','aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','000000',LOCALTIMESTAMP,LOCALTIMESTAMP,1,0)`)

	require.NoError(t, ApplyPostgreSQL(ctx, db, dir))
	require.NoError(t, VerifyPostgreSQLArchitectureRedlines(ctx, db))

	var productFmt string
	err = db.Raw(`SELECT card_format_json FROM blade_commerce_product WHERE id = 92002`).Row().Scan(&productFmt)
	require.NoError(t, err)
	require.Equal(t, "", productFmt)

	var btn, urlStr, guideMode, guide, noticeMode, notice, fmtMode, fmtJSON string
	err = db.Raw(`SELECT usage_button_text, redeem_url, usage_guide_mode, usage_guide, notice_mode, exchange_notice, card_format_mode, card_format_json
		FROM blade_commerce_sku WHERE id = 92003`).Row().Scan(&btn, &urlStr, &guideMode, &guide, &noticeMode, &notice, &fmtMode, &fmtJSON)
	require.NoError(t, err)
	require.Equal(t, []string{"", "", "inherit", "", "inherit", "", "inherit", ""}, []string{btn, urlStr, guideMode, guide, noticeMode, notice, fmtMode, fmtJSON})

	// 同一未删除卡密哈希仍不可重复插入
	require.Error(t, db.Exec(`INSERT INTO blade_commerce_card (id,sku_id,batch_id,ciphertext,key_version,content_hash,tenant_id,create_time,update_time,status,is_deleted)
		VALUES (92006,92003,92004,'\x0102'::bytea,'v1','aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','000000',LOCALTIMESTAMP,LOCALTIMESTAMP,1,0)`).Error)

	// 逻辑删除未售卡密后，允许重新导入相同 content_hash
	postgresMustExec(t, db, `UPDATE blade_commerce_card SET is_deleted = 1, update_time = LOCALTIMESTAMP WHERE id = 92005`)
	postgresMustExec(t, db, `INSERT INTO blade_commerce_card (id,sku_id,batch_id,ciphertext,key_version,content_hash,tenant_id,create_time,update_time,status,is_deleted)
		VALUES (92006,92003,92004,'\x0304'::bytea,'v1','aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','000000',LOCALTIMESTAMP,LOCALTIMESTAMP,1,0)`)
}

// TestPostgreSQLSKUCoverAndShelfPolicyUpgrade 验证存量 000028 升级至 000029 的列默认值、可空语义、架构红线及与空库初始化一致性。
func TestPostgreSQLSKUCoverAndShelfPolicyUpgrade(t *testing.T) {
	dir := filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	ctx := t.Context()
	fixture := newPostgresFixture(t)
	db := fixture.admin
	files, err := migration.NewRunner(db, os.DirFS(dir)).Discover()
	require.NoError(t, err)
	previous := fstest.MapFS{}
	for _, file := range files {
		if file.Version <= "000028" {
			previous[file.FileName] = &fstest.MapFile{Data: []byte(file.SQL)}
		}
	}
	applied, err := migration.NewRunner(db, previous).Up(ctx)
	require.NoError(t, err)
	require.Contains(t, applied, "000028")

	// 插入 000028 存量数据：类目、商品、SKU、订单、订单项、租户策略。
	postgresMustExec(t, db, `INSERT INTO blade_commerce_category (id,name,tenant_id,create_time,update_time)
		VALUES (93001,'升级测试类目','000000',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	postgresMustExec(t, db, `INSERT INTO blade_commerce_product (id,category_id,code,name,delivery_type,description,cover_attach_id,tenant_id,create_time,update_time)
		VALUES (93002,93001,'upg-29-p','升级测试商品','CARD','',77001,'000000',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	postgresMustExec(t, db, `INSERT INTO blade_commerce_sku (id,product_id,code,name,points_price,tenant_id,create_time,update_time)
		VALUES (93003,93002,'upg-29-s1','存量规格',100,'000000',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	postgresMustExec(t, db, `INSERT INTO blade_commerce_order (id,order_no,buyer_id,buyer_dept_id,settlement_method,unit,total_points,completed_time,tenant_id,create_time,update_time)
		VALUES (93004,'P93004',8,10,'POINTS','POINT',100,LOCALTIMESTAMP,'000000',LOCALTIMESTAMP,LOCALTIMESTAMP)`)
	postgresMustExec(t, db, `INSERT INTO blade_commerce_order_item (id,order_id,product_id,sku_id,product_name,sku_name,sku_code,sale_revision,delivery_type,points_price,quantity,total_points,tenant_id,create_time)
		VALUES (93005,93004,93002,93003,'升级测试商品','存量规格','upg-29-s1',1,'CARD',100,1,100,'000000',LOCALTIMESTAMP)`)
	postgresMustExec(t, db, `INSERT INTO blade_commerce_shop_policy (id,default_exchange_notice,stock_display_mode,low_stock_threshold,tenant_id,create_time,update_time)
		VALUES (93006,'存量须知','level',3,'000000',LOCALTIMESTAMP,LOCALTIMESTAMP)`)

	// 增量升级至 000029，同时验证 VerifyPostgreSQL（表定义校验和与空库 100% 一致）与 VerifyPostgreSQLArchitectureRedlines。
	require.NoError(t, ApplyPostgreSQL(ctx, db, dir))
	require.NoError(t, VerifyPostgreSQLArchitectureRedlines(ctx, db))

	var skuCover sql.NullInt64
	err = db.Raw(`SELECT cover_attach_id FROM blade_commerce_sku WHERE id = 93003`).Row().Scan(&skuCover)
	require.NoError(t, err)
	require.False(t, skuCover.Valid, "存量 SKU cover_attach_id 必须默认为 NULL")

	var itemCover sql.NullInt64
	err = db.Raw(`SELECT cover_attach_id FROM blade_commerce_order_item WHERE id = 93005`).Row().Scan(&itemCover)
	require.NoError(t, err)
	require.False(t, itemCover.Valid, "存量 OrderItem cover_attach_id 必须默认为 NULL")

	var shelfMode, stockMode string
	var lowThreshold int32
	err = db.Raw(`SELECT shelf_display_mode, stock_display_mode, low_stock_threshold FROM blade_commerce_shop_policy WHERE id = 93006`).
		Row().Scan(&shelfMode, &stockMode, &lowThreshold)
	require.NoError(t, err)
	require.Equal(t, "flat", shelfMode, "存量 ShopPolicy 必须自动填充默认 flat 兼容老习惯")
	require.Equal(t, "level", stockMode)
	require.EqualValues(t, 3, lowThreshold)

	// 验证新列读写与置空。
	postgresMustExec(t, db, `UPDATE blade_commerce_sku SET cover_attach_id = 77002 WHERE id = 93003`)
	err = db.Raw(`SELECT cover_attach_id FROM blade_commerce_sku WHERE id = 93003`).Row().Scan(&skuCover)
	require.NoError(t, err)
	require.True(t, skuCover.Valid)
	require.EqualValues(t, 77002, skuCover.Int64)

	postgresMustExec(t, db, `UPDATE blade_commerce_sku SET cover_attach_id = NULL WHERE id = 93003`)
	err = db.Raw(`SELECT cover_attach_id FROM blade_commerce_sku WHERE id = 93003`).Row().Scan(&skuCover)
	require.NoError(t, err)
	require.False(t, skuCover.Valid)

	postgresMustExec(t, db, `UPDATE blade_commerce_shop_policy SET shelf_display_mode = 'grouped' WHERE id = 93006`)
	err = db.Raw(`SELECT shelf_display_mode FROM blade_commerce_shop_policy WHERE id = 93006`).Row().Scan(&shelfMode)
	require.NoError(t, err)
	require.Equal(t, "grouped", shelfMode)

	// 幂等重跑 ApplyPostgreSQL 且迁移总数完整。
	all, err := migration.NewRunner(db, os.DirFS(dir)).Applied(ctx)
	require.NoError(t, err)
	require.Len(t, all, len(files))
	require.NoError(t, ApplyPostgreSQL(ctx, db, dir))
}

// TestPostgreSQLCommerceMigrationAndReadiness 验证部署、权限分离和真实结构漂移检测。
func TestPostgreSQLCommerceMigrationAndReadiness(t *testing.T) {
	fixture := newPostgresFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	dir := filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	migrator, migratorRole := fixture.role(t, "ddl")
	runtime, runtimeRole := fixture.role(t, "app")
	postgresMustExec(t, fixture.admin, "GRANT USAGE, CREATE ON SCHEMA public TO "+migratorRole)
	postgresMustExec(t, fixture.admin, "GRANT USAGE ON SCHEMA public TO "+runtimeRole)
	runner := migration.NewRunner(migrator, os.DirFS(dir))
	if *updatePostgresManifest {
		if _, err := runner.Up(ctx); err != nil {
			t.Fatal(err)
		}
		writePostgresManifest(t, ctx, migrator, runner)
		return
	}
	badDir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(badDir, "000001_bad.up.sql"), []byte("SELECT 1;"), 0600))
	require.NoError(t, os.WriteFile(filepath.Join(badDir, "000002_bad.up.sql"), []byte("SELECT 2;"), 0600))
	if err := ApplyPostgreSQL(ctx, migrator, badDir); err == nil || !strings.Contains(err.Error(), "does not match verified manifest") {
		t.Fatalf("拒绝执行未校验基线目录，实际错误 %v", err)
	}
	for range 2 {
		if err := ApplyPostgreSQL(ctx, migrator, dir); err != nil {
			t.Fatal(err)
		}
	}
	files, err := runner.Discover()
	if err != nil {
		t.Fatal(err)
	}
	if rows, err := runner.Applied(ctx); err != nil || len(rows) != len(files) {
		t.Fatalf("独立迁移历史异常，条数 %d，错误 %v", len(rows), err)
	}
	verifyPostgresDeploymentRollback(t, ctx, migrator, runner)
	if err := VerifyPostgreSQL(ctx, runtime); err == nil || !strings.Contains(err.Error(), "table unavailable") {
		t.Fatalf("缺少读取授权的运行账号通过了就绪结构检查，实际错误 %v", err)
	}
	postgresMustExec(t, migrator, "GRANT SELECT, INSERT, UPDATE, DELETE ON "+strings.Join(postgresCommerceTables, ", ")+" TO "+runtimeRole)
	checker := health.NewChecker()
	checker.Register("commerce-schema", func(ctx context.Context) error { return VerifyPostgreSQL(ctx, runtime) })
	if report, err := checker.Check(ctx); err != nil || report.Status != health.StatusUp {
		t.Fatalf("运行账号无法完成只读就绪检查，状态 %v，错误 %v", report, err)
	}
	for _, ddl := range []string{
		`CREATE TABLE blade_runtime_ddl (id int)`,
		`CREATE TEMPORARY TABLE blade_runtime_ddl (id int)`,
		`ALTER TABLE blade_commerce_product DROP CONSTRAINT blade_commerce_product_pkey`,
		`DROP INDEX ix_c_product_shop`,
	} {
		if err := runtime.Exec(ddl).Error; err == nil || !strings.Contains(err.Error(), "42501") {
			t.Fatalf("运行账号应收到权限拒绝，SQL %q，实际错误 %v", ddl, err)
		}
	}

	rollback := errors.New("rollback structure probe")
	for _, ddl := range []string{
		`ALTER TABLE blade_commerce_product ALTER COLUMN name TYPE varchar(199)`,
		`ALTER TABLE blade_commerce_product ADD CONSTRAINT ck_c_product_probe CHECK (id > 0)`,
		`DROP INDEX ix_c_product_shop`,
		`CREATE INDEX ix_c_product_probe ON blade_commerce_product (name)`,
	} {
		err := migrator.Transaction(func(tx *gorm.DB) error {
			if err := tx.Exec(ddl).Error; err != nil {
				return err
			}
			if err := VerifyPostgreSQL(ctx, tx); err == nil || !strings.Contains(err.Error(), "schema drift: blade_commerce_product") {
				return fmt.Errorf("structure change %q was not detected: %v", ddl, err)
			}
			return rollback
		})
		if !errors.Is(err, rollback) {
			t.Fatal(err)
		}
	}
	// 反向架构红线测试：非商城表也禁止再引入 FK/CHECK/触发器/生成列。
	err = migrator.Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec(`ALTER TABLE blade_user ADD CONSTRAINT ck_user_probe CHECK (id > 0)`).Error; err != nil {
			return err
		}
		if err := VerifyPostgreSQLArchitectureRedlines(ctx, tx); err == nil || !strings.Contains(err.Error(), "architecture redline violation") {
			return fmt.Errorf("expected architecture redline violation, got %v", err)
		}
		return rollback
	})
	if !errors.Is(err, rollback) {
		t.Fatal(err)
	}
	postgresMustExec(t, migrator, `DROP INDEX ix_c_product_shop`)
	if report, err := checker.Check(ctx); err == nil || report.Status != health.StatusDown {
		t.Fatalf("索引缺失后仍报告就绪，状态 %v，错误 %v", report, err)
	}
}

func verifyPostgresDeploymentRollback(t *testing.T, ctx context.Context, db *gorm.DB, runner *migration.Runner) {
	t.Helper()
	files, err := runner.Discover()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for _, file := range files {
		if err := os.WriteFile(filepath.Join(dir, file.FileName), []byte(file.SQL), 0600); err != nil {
			t.Fatal(err)
		}
	}
	newDDL := `CREATE TABLE blade_release_probe (id int); DROP INDEX ix_c_product_shop;`
	latest, err := strconv.Atoi(files[len(files)-1].Version)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("%06d_drift.up.sql", latest+1)), []byte(newDDL), 0600); err != nil {
		t.Fatal(err)
	}
	if err := ApplyPostgreSQL(ctx, db, dir); err == nil || !strings.Contains(err.Error(), "schema drift: blade_commerce_product") {
		t.Fatalf("部署应拒绝不符清单的结构，实际错误 %v", err)
	}
	if rows, err := runner.Applied(ctx); err != nil || len(rows) != len(files) || db.Migrator().HasTable("blade_release_probe") {
		t.Fatalf("结构校验失败后应回滚新 DDL 和历史，条数 %d，错误 %v", len(rows), err)
	}
	if err := VerifyPostgreSQL(ctx, db); err != nil {
		t.Fatal(err)
	}
}

func writePostgresManifest(t *testing.T, ctx context.Context, db *gorm.DB, runner *migration.Runner) {
	t.Helper()
	states, err := inspectPostgreSQL(ctx, db)
	if err != nil || len(states) != len(postgresCommerceTables) {
		t.Fatalf("无法核对完整 PostgreSQL 商城表，表数 %d，错误 %v", len(states), err)
	}
	files, err := runner.Discover()
	if err != nil || len(files) < 2 {
		t.Fatalf("生成结构清单需要包含初始两个版本，文件数 %d，错误 %v", len(files), err)
	}
	m := postgresManifest{Baseline: make(map[string]string), Tables: make(map[string]string)}
	for _, file := range files[:2] {
		m.Baseline[file.Version] = file.Checksum
	}
	for name, state := range states {
		m.Tables[name] = postgresDefinitionChecksum(state)
	}
	raw, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile("postgres_manifest.json", append(raw, '\n'), 0644); err != nil {
		t.Fatal(err)
	}
}

type postgresFixture struct {
	admin *gorm.DB
	dsn   url.URL
	name  string
	roles []string
}

func newPostgresFixture(t *testing.T) *postgresFixture {
	t.Helper()
	dsn := os.Getenv("BLADE_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("需要具备创建测试库及测试账号权限的 BLADE_TEST_POSTGRES_DSN")
	}
	urlDSN, err := url.Parse(dsn)
	if err != nil || (urlDSN.Scheme != "postgres" && urlDSN.Scheme != "postgresql") {
		t.Fatal("Commerce PostgreSQL 测试需要 PostgreSQL URI")
	}
	root := connectPostgresFixture(t, dsn)
	name := fmt.Sprintf("blade_commerce_pg_%d", time.Now().UnixNano())
	postgresMustExec(t, root, "CREATE DATABASE "+name+" TEMPLATE template0 ENCODING 'UTF8' LOCALE_PROVIDER builtin BUILTIN_LOCALE 'C.UTF-8'")
	fixture := &postgresFixture{dsn: *urlDSN, name: name}
	t.Cleanup(func() {
		if err := root.Exec("DROP DATABASE " + name).Error; err != nil {
			t.Error(err)
		}
		for _, role := range fixture.roles {
			if err := root.Exec("DROP ROLE " + role).Error; err != nil {
				t.Error(err)
			}
		}
	})
	fixture.dsn.Path, fixture.dsn.RawPath = "/"+name, ""
	query := fixture.dsn.Query()
	query.Del("dbname")
	query.Del("database")
	fixture.dsn.RawQuery = query.Encode()
	fixture.admin = connectPostgresFixture(t, fixture.dsn.String())
	var connected string
	if err := fixture.admin.Raw(`SELECT current_database()`).Row().Scan(&connected); err != nil || connected != name {
		t.Fatal("连接未指向本测试创建的数据库")
	}
	postgresMustExec(t, fixture.admin, "REVOKE CREATE ON SCHEMA public FROM PUBLIC")
	postgresMustExec(t, fixture.admin, "REVOKE TEMPORARY ON DATABASE "+name+" FROM PUBLIC")
	return fixture
}

func (f *postgresFixture) role(t *testing.T, suffix string) (*gorm.DB, string) {
	t.Helper()
	name, password := f.name+"_"+suffix, rand.Text()
	if err := f.admin.Exec("CREATE ROLE " + name + " LOGIN PASSWORD '" + password + "'").Error; err != nil {
		t.Fatal("无法创建独立 PostgreSQL 测试账号")
	}
	f.roles = append(f.roles, name)
	dsn := f.dsn
	dsn.User = url.UserPassword(name, password)
	return connectPostgresFixture(t, dsn.String()), name
}

func connectPostgresFixture(t *testing.T, dsn string) *gorm.DB {
	t.Helper()
	disabled := false
	db, err := database.InitGorm(database.Config{Driver: database.DriverPostgres, DSN: dsn,
		EnableTenant: &disabled, EnableAudit: &disabled, LogLevel: "silent"})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pool.Close() })
	return db
}

func postgresMustExec(t *testing.T, db *gorm.DB, statement string) {
	t.Helper()
	if err := db.Exec(statement).Error; err != nil {
		t.Fatal(err)
	}
}
