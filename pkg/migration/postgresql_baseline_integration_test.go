//go:build integration

package migration

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

// TestPostgreSQLBaseline 验证真实 PostgreSQL 从空库迁移至最新版本（000001..000023+）及从 000022 增量升级后的权限、部分唯一索引与零红线约束。
func TestPostgreSQLBaseline(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	db := postgresTestDatabase(t)
	dir := filepath.Join("..", "..", "deploy", "sql", "postgresql")
	migDir := filepath.Join(dir, "migrations")
	migFiles := listPGMigrationFiles(t, migDir)
	require.GreaterOrEqual(t, len(migFiles), 23)

	// 1. 先执行 000001 与 000002 并验证基础种子目录；随后执行剩余全部迁移至最新版本（含 000023）。
	for _, name := range migFiles[:2] {
		applyPostgreSQLBaselineSQL(t, ctx, db, filepath.Join(migDir, name))
	}
	t.Run("目录与权限种子", func(t *testing.T) { verifyPostgreSQLReferenceSeed(t, ctx, db) })
	for _, name := range migFiles[2:] {
		applyPostgreSQLBaselineSQL(t, ctx, db, filepath.Join(migDir, name))
	}

	for _, check := range []struct {
		name string
		run  func(t *testing.T, ctx context.Context, db *pgx.Conn)
	}{
		{"系统目录反向红线", verifyPostgreSQLSchemaRedlines},
		{"账号与受管配置部分唯一索引", verifyPostgreSQLIdentityKeys},
		{"VPN与商城部分唯一索引", verifyPostgreSQLBusinessKeys},
		{"历史字段与载荷", verifyPostgreSQLValues},
	} {
		t.Run(check.name, func(t *testing.T) { check.run(t, ctx, db) })
	}

	// 2. 验证从 000022 增量升级到 000023+ 后同样满足系统目录零红线与等价部分唯一索引。
	t.Run("000022增量升级至000023", func(t *testing.T) {
		upDB := postgresTestDatabase(t)
		for _, name := range migFiles {
			if strings.HasPrefix(name, "000023_") {
				continue
			}
			if name > "000023_" {
				continue
			}
			applyPostgreSQLBaselineSQL(t, ctx, upDB, filepath.Join(migDir, name))
		}
		for _, name := range migFiles {
			if name >= "000023_" {
				applyPostgreSQLBaselineSQL(t, ctx, upDB, filepath.Join(migDir, name))
			}
		}
		verifyPostgreSQLSchemaRedlines(t, ctx, upDB)
	})

	applyPostgreSQLBaselineSQL(t, ctx, db, filepath.Join(dir, "seed", "development.sql"))
	applyPostgreSQLBaselineSQL(t, ctx, db, filepath.Join(dir, "seed", "development.sql"))
	verifyPostgreSQLCount(t, ctx, db, 1, `SELECT count(*) FROM blade_user WHERE account = 'admin@goblade.io'`)
}

func listPGMigrationFiles(t *testing.T, migDir string) []string {
	t.Helper()
	entries, err := os.ReadDir(migDir)
	require.NoError(t, err)
	var files []string
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".up.sql") {
			files = append(files, entry.Name())
		}
	}
	sort.Strings(files)
	return files
}

func postgresTestDatabase(t *testing.T) *pgx.Conn {
	t.Helper()
	dsn := os.Getenv("BLADE_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("需要 BLADE_TEST_POSTGRES_DSN 指向具备创建隔离测试库权限的 PostgreSQL 18")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal("无法连接 PostgreSQL 测试实例")
	}
	name := fmt.Sprintf("blade_pg_baseline_%d", time.Now().UnixNano())
	database := pgx.Identifier{name}.Sanitize()
	t.Cleanup(func() { _ = admin.Close(context.Background()) })
	_, err = admin.Exec(ctx, "CREATE DATABASE "+database+" TEMPLATE template0 ENCODING 'UTF8' LOCALE_PROVIDER builtin BUILTIN_LOCALE 'C.UTF-8'")
	require.NoError(t, err)
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := admin.Exec(cleanup, "DROP DATABASE "+database)
		require.NoError(t, err)
	})
	cfg := admin.Config()
	cfg.Database = name
	db, err := pgx.ConnectConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	return db
}

func applyPostgreSQLBaselineSQL(t *testing.T, ctx context.Context, db *pgx.Conn, path string) {
	t.Helper()
	script, err := os.ReadFile(path)
	require.NoError(t, err)
	tx, err := db.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(ctx)
	_, err = tx.Exec(ctx, string(script))
	require.NoError(t, err, filepath.Base(path))
	require.NoError(t, tx.Commit(ctx))
}

func verifyPostgreSQLCount(t *testing.T, ctx context.Context, db *pgx.Conn, expected int, statement string, args ...any) {
	t.Helper()
	var actual int
	require.NoError(t, db.QueryRow(ctx, statement, args...).Scan(&actual))
	require.Equal(t, expected, actual, statement)
}

func verifyPostgreSQLSchemaRedlines(t *testing.T, ctx context.Context, db *pgx.Conn) {
	verifyPostgreSQLCount(t, ctx, db, 0, `SELECT count(*) FROM pg_constraint k JOIN pg_class c ON c.oid=k.conrelid JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=current_schema() AND k.contype IN ('f','c')`)
	verifyPostgreSQLCount(t, ctx, db, 0, `SELECT count(*) FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=current_schema() AND NOT t.tgisinternal`)
	verifyPostgreSQLCount(t, ctx, db, 0, `SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname=current_schema() AND p.prorettype='trigger'::regtype`)
	verifyPostgreSQLCount(t, ctx, db, 0, `SELECT count(*) FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=current_schema() AND a.attgenerated <> '' AND NOT a.attisdropped`)
	verifyPostgreSQLCount(t, ctx, db, 8, `SELECT count(*) FROM pg_index i JOIN pg_class c ON c.oid=i.indrelid JOIN pg_class ix ON ix.oid=i.indexrelid JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=current_schema() AND ix.relname IN ('uk_user_active_account','uk_user_active_account_padspace','uk_user_active_email_global','uk_param_tenant_managed_key','uk_param_tenant_managed_key_padspace','uk_vpn_operation_active','uk_vpn_sub_active_owner','uk_vpn_sub_active_owner_padspace') AND i.indisunique AND i.indpred IS NOT NULL`)
}

func verifyPostgreSQLReferenceSeed(t *testing.T, ctx context.Context, db *pgx.Conn) {
	verifyPostgreSQLCount(t, ctx, db, 58, `SELECT count(*) FROM pg_tables WHERE schemaname = 'public' AND left(tablename,6) = 'blade_'`)
	verifyPostgreSQLCount(t, ctx, db, 2, `SELECT count(*) FROM pg_tables WHERE schemaname = 'public' AND tablename IN ('blade_auth_client_operation','blade_report_design_session')`)
	verifyPostgreSQLCount(t, ctx, db, 0, `SELECT count(*) FROM blade_user`)
	verifyPostgreSQLCount(t, ctx, db, 0, `SELECT count(*) FROM blade_param WHERE param_key = 'account.initPassword'`)
	verifyPostgreSQLCount(t, ctx, db, 2, `SELECT count(*) FROM blade_role WHERE tenant_id='000000' AND role_alias IN ('administrator','user')`)
	verifyPostgreSQLCount(t, ctx, db, 170, `SELECT count(*) FROM blade_menu`)
	verifyPostgreSQLCount(t, ctx, db, 147, `SELECT count(*) FROM blade_role_menu rm JOIN blade_role r ON rm.role_id=r.id JOIN blade_menu m ON rm.menu_id=m.id`)
	verifyPostgreSQLCount(t, ctx, db, 3, `SELECT count(DISTINCT m.action) FROM blade_role_menu rm JOIN blade_role r ON rm.role_id=r.id JOIN blade_menu m ON rm.menu_id=m.id WHERE r.role_alias='administrator' AND m.action IN ('vpn:panel:view','client:view','report:view')`)
	var children []string
	require.NoError(t, db.QueryRow(ctx, `SELECT array_agg(m.code::text ORDER BY m.sort,m.id)
		FROM blade_menu m JOIN blade_menu p ON p.id=m.parent_id WHERE p.code='vpn' AND m.category=1`).Scan(&children))
	require.Equal(t, []string{"vpnPanel", "vpnAccounts", "vpnPlans", "vpnMySubscriptions", "vpnSettings"}, children)
}

func verifyPostgreSQLIdentityKeys(t *testing.T, ctx context.Context, db *pgx.Conn) {
	// 1. blade_user: uk_user_active_account / _padspace / uk_user_active_email_global 等价部分唯一索引（含逻辑删除后复用）。
	const insertUser = `INSERT INTO blade_user (id,tenant_id,account,password,name,email,post_id,update_time) VALUES ($1,$2,$3,'test digest','姓名',$4,NULL,'2000-01-01')`
	postgresBaselineExec(t, ctx, db, "", insertUser, 101, "T1", "  Café  ", " X@EXAMPLE.TEST ")
	postgresBaselineExec(t, ctx, db, "23505", insertUser, 102, "t1 ", "CAFE", nil)
	postgresBaselineExec(t, ctx, db, "23505", insertUser, 103, "T2", "other", "x@example.test")
	postgresBaselineExec(t, ctx, db, "", insertUser, 103, "T2", "CAFE", nil)
	verifyPostgreSQLCount(t, ctx, db, 1, `SELECT count(*) FROM blade_user WHERE id=101 AND post_id IS NULL AND is_deleted=0 AND lower(trim(account)) LIKE 'caf%' AND lower(trim(email))='x@example.test'`)
	postgresBaselineExec(t, ctx, db, "", `UPDATE blade_user SET is_deleted=1 WHERE id=101`)
	postgresBaselineExec(t, ctx, db, "", insertUser, 104, "T1", "cafe", "x@example.test")

	// 2. blade_param: uk_param_tenant_managed_key / _padspace 部分唯一索引（含空白控制字符归一与逻辑删除后复用）。
	const param = `INSERT INTO blade_param (id,tenant_id,param_name,param_key) VALUES ($1,$2,'参数',$3)`
	postgresBaselineExec(t, ctx, db, "", param, 101, "T1", "\t SEttings.mail\r\n")
	postgresBaselineExec(t, ctx, db, "23505", param, 102, "t1 ", "settings.MAIL")
	postgresBaselineExec(t, ctx, db, "", param, 102, "T2", "settings.MAIL")
	// 非 settings.* 普通参数允许不受受管部分唯一索引限制；逻辑删除后允许重建受管键。
	postgresBaselineExec(t, ctx, db, "", param, 105, "T1", "public.key")
	postgresBaselineExec(t, ctx, db, "", `UPDATE blade_param SET is_deleted=1 WHERE id=101`)
	postgresBaselineExec(t, ctx, db, "", param, 103, "T1", "settings.mail")
}

func verifyPostgreSQLBusinessKeys(t *testing.T, ctx context.Context, db *pgx.Conn) {
	// 1. blade_vpn_subscription: uk_vpn_sub_active_owner / _padspace 部分唯一索引（含 padspace 拦截与释放复用）。
	const sub = `INSERT INTO blade_vpn_subscription (id,tenant_id,source,request_id,owner_user_id,version_id,holds_slot,create_user,create_time,update_time)
		VALUES ($1,$2,'operator',$3,42,77,1,1,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP)`
	postgresBaselineExec(t, ctx, db, "", sub, 1, "A", "req-1")
	postgresBaselineExec(t, ctx, db, "23505", sub, 2, "A ", "req-2")
	postgresBaselineExec(t, ctx, db, "", sub, 2, "a", "req-2")
	postgresBaselineExec(t, ctx, db, "", `UPDATE blade_vpn_subscription SET is_deleted=1 WHERE id=1`)
	postgresBaselineExec(t, ctx, db, "", sub, 3, "A", "req-3")

	// 2. blade_vpn_account_operation: uk_vpn_operation_active 部分唯一索引（同一 account_id 仅允许 1 条 status IN (1,2,3) 且未删除记录）。
	const op = `INSERT INTO blade_vpn_account_operation (id,request_id,action,account_id,panel_key,username,owner_user_id,tenant_id,create_time,update_time,status,is_deleted)
		VALUES ($1,$2,'quota',500,'hk','vpn500',42,'A',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,$3,0)`
	postgresBaselineExec(t, ctx, db, "", op, 1, "op-req-1", 1)
	postgresBaselineExec(t, ctx, db, "23505", op, 2, "op-req-2", 2)
	postgresBaselineExec(t, ctx, db, "", `UPDATE blade_vpn_account_operation SET status=4 WHERE id=1`)
	postgresBaselineExec(t, ctx, db, "", op, 3, "op-req-3", 1)

	// 3. 商城编码与 JSON 列边界（外键已迁至应用层事务校验，保留业务唯一索引 uq_c_product_code）。
	postgresBaselineExec(t, ctx, db, "", `INSERT INTO blade_commerce_category (id,tenant_id,name,create_time,update_time) VALUES (1,'A','类目',now(),now())`)
	const product = `INSERT INTO blade_commerce_product (id,tenant_id,category_id,code,name,delivery_type,description,create_time,update_time)
		VALUES ($1,$2,1,$3,'商品','SERVICE','',now(),now())`
	postgresBaselineExec(t, ctx, db, "", product, 1, "A", "Product")
	postgresBaselineExec(t, ctx, db, "", product, 2, "A", "product")
	postgresBaselineExec(t, ctx, db, "23505", product, 3, "A", "Product ")
	postgresBaselineExec(t, ctx, db, "", `UPDATE blade_commerce_product SET is_deleted=1 WHERE id=1`)
	postgresBaselineExec(t, ctx, db, "23505", product, 3, "A", "Product")
	postgresBaselineExec(t, ctx, db, "", `INSERT INTO blade_commerce_sku (id,product_id,code,name,points_price,tenant_id,create_time,update_time)
		VALUES (1,2,'Sku','规格',9007199254740993,'A',now(),now())`)
	const binding = `INSERT INTO blade_commerce_service_binding (sku_id,provider_code,version_id,display_json,tenant_id,create_user,create_time,update_user,update_time)
		VALUES (1,'vpn','v1',$1,'A',0,now(),0,now())`
	postgresBaselineExec(t, ctx, db, "22P02", binding, `{"plan":`)
	postgresBaselineExec(t, ctx, db, "", binding, `{"plan":"套餐","values":[9007199254740993,null]}`)
	verifyPostgreSQLCount(t, ctx, db, 1, `SELECT count(*) FROM blade_commerce_service_binding b JOIN blade_commerce_sku s ON s.tenant_id=b.tenant_id AND s.id=b.sku_id
		WHERE b.display_json->>'plan'='套餐' AND (b.display_json->'values'->>0)::bigint=s.points_price AND b.display_json->'values'->>1 IS NULL`)
}

func verifyPostgreSQLValues(t *testing.T, ctx context.Context, db *pgx.Conn) {
	postgresBaselineExec(t, ctx, db, "", `INSERT INTO blade_auth_client (id,tenant_id,client_id,metadata,state) VALUES (1,'A','client','{}','ready')`)
	postgresBaselineExec(t, ctx, db, "", `INSERT INTO blade_report (id,tenant_id,creation_key,name,state,operation_owner) VALUES (1,'A','report','报表','ready',0)`)
	verifyPostgreSQLCount(t, ctx, db, 1, `SELECT count(*) FROM blade_auth_client WHERE create_time IS NULL AND update_time IS NULL`)
	verifyPostgreSQLCount(t, ctx, db, 1, `SELECT count(*) FROM blade_report WHERE create_time IS NULL AND update_time IS NULL`)
	const insertPanel = `INSERT INTO blade_vpn_panel (id,panel_key,name,origin,admin_username,admin_password,revision,create_time,update_time,status)
		VALUES (1,'hk','面板','https://example.test',$1,$2,1,'2026-01-23 01:02:03.123','2026-01-23 01:02:03.456',1)`
	privateBytes := []byte{0, 10, 35, 128, 255}
	postgresBaselineExec(t, ctx, db, "", insertPanel, privateBytes, privateBytes)
	verifyPostgreSQLCount(t, ctx, db, 1, `SELECT count(*) FROM blade_vpn_panel WHERE admin_username=$1 AND admin_password=$1 AND create_time='2026-01-23 01:02:03.123' AND update_time='2026-01-23 01:02:03.456'`, privateBytes)
	verifyPostgreSQLCount(t, ctx, db, 2, `SELECT count(*) FROM information_schema.columns WHERE table_name IN ('blade_commerce_service_binding','blade_commerce_fulfillment_task') AND column_name='display_json' AND data_type='json'`)
}

func postgresBaselineExec(t *testing.T, ctx context.Context, db *pgx.Conn, code, statement string, args ...any) {
	t.Helper()
	_, err := db.Exec(ctx, statement, args...)
	if code == "" {
		require.NoError(t, err)
		return
	}
	var pgErr *pgconn.PgError
	require.ErrorAs(t, err, &pgErr)
	require.Equal(t, code, pgErr.Code)
}
