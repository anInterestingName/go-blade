//go:build integration

package migration

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

// TestPostgreSQLBaseline 验证真实 PostgreSQL 从空库建表及初始化权限、约束和兼容字段。
func TestPostgreSQLBaseline(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	db := postgresTestDatabase(t)
	dir := filepath.Join("..", "..", "deploy", "sql", "postgresql")
	verifyMySQLSourceChecksums(t, dir)
	applyPostgreSQLBaselineSQL(t, ctx, db, filepath.Join(dir, "migrations", "000001_base_schema.up.sql"))
	applyPostgreSQLBaselineSQL(t, ctx, db, filepath.Join(dir, "migrations", "000002_reference_seed.up.sql"))
	for _, check := range []struct {
		name string
		run  func(t *testing.T, ctx context.Context, db *pgx.Conn)
	}{
		{"目录与权限种子", verifyPostgreSQLReferenceSeed},
		{"账号与受管配置", verifyPostgreSQLIdentityKeys},
		{"VPN与商城约束", verifyPostgreSQLBusinessKeys},
		{"历史字段与载荷", verifyPostgreSQLValues},
	} {
		t.Run(check.name, func(t *testing.T) { check.run(t, ctx, db) })
	}
	applyPostgreSQLBaselineSQL(t, ctx, db, filepath.Join(dir, "seed", "development.sql"))
	applyPostgreSQLBaselineSQL(t, ctx, db, filepath.Join(dir, "seed", "development.sql"))
	verifyPostgreSQLCount(t, ctx, db, 1, `SELECT count(*) FROM blade_user WHERE account = 'admin@goblade.io'`)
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

func verifyMySQLSourceChecksums(t *testing.T, dir string) {
	t.Helper()
	manifest, err := os.ReadFile(filepath.Join(dir, "mysql-000001-000039.sha256"))
	require.NoError(t, err)
	lines := strings.Split(strings.TrimSpace(string(manifest)), "\n")
	require.Len(t, lines, 39)
	for i, line := range lines {
		checksum, path, found := strings.Cut(strings.TrimSuffix(line, "\r"), "  ")
		require.True(t, found)
		require.True(t, strings.HasPrefix(filepath.Base(path), fmt.Sprintf("%06d_", i+1)))
		script, err := os.ReadFile(filepath.Join(dir, filepath.FromSlash(path)))
		require.NoError(t, err)
		require.Equal(t, checksum, fmt.Sprintf("%x", sha256.Sum256(script)), path)
	}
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
	const insertUser = `INSERT INTO blade_user (id,tenant_id,account,password,name,email,post_id,update_time) VALUES ($1,$2,$3,'test digest','姓名',$4,NULL,'2000-01-01')`
	postgresBaselineExec(t, ctx, db, "", insertUser, 101, "T1", "  Café  ", " X@EXAMPLE.TEST ")
	postgresBaselineExec(t, ctx, db, "23505", insertUser, 102, "t1 ", "CAFE", nil)
	postgresBaselineExec(t, ctx, db, "23505", insertUser, 103, "T2", "other", "x@example.test")
	postgresBaselineExec(t, ctx, db, "", insertUser, 103, "T2", "CAFE", nil)
	verifyPostgreSQLCount(t, ctx, db, 1, `SELECT count(*) FROM blade_user WHERE id=101 AND post_id IS NULL AND active_account LIKE 'caf%' AND active_email='x@example.test'`)
	postgresBaselineExec(t, ctx, db, "", `UPDATE blade_user SET name=name WHERE id=101`)
	verifyPostgreSQLCount(t, ctx, db, 1, `SELECT count(*) FROM blade_user WHERE id=101 AND update_time='2000-01-01'`)
	postgresBaselineExec(t, ctx, db, "", `UPDATE blade_user SET is_deleted=1 WHERE id=101`)
	verifyPostgreSQLCount(t, ctx, db, 1, `SELECT count(*) FROM blade_user WHERE id=101 AND update_time>'2000-01-01' AND active_email IS NULL`)
	postgresBaselineExec(t, ctx, db, "", insertUser, 104, "T1", "cafe", "x@example.test")
	const param = `INSERT INTO blade_param (id,tenant_id,param_name,param_key) VALUES ($1,$2,'参数',$3)`
	postgresBaselineExec(t, ctx, db, "", param, 101, "T1", "\t SEttings.mail\r\n")
	postgresBaselineExec(t, ctx, db, "23505", param, 102, "t1 ", "settings.MAIL")
	postgresBaselineExec(t, ctx, db, "", param, 102, "T2", "settings.MAIL")
	postgresBaselineExec(t, ctx, db, "", `UPDATE blade_param SET is_deleted=1 WHERE id=101`)
	postgresBaselineExec(t, ctx, db, "", param, 103, "T1", "settings.mail")
}

func verifyPostgreSQLBusinessKeys(t *testing.T, ctx context.Context, db *pgx.Conn) {
	const sub = `INSERT INTO blade_vpn_subscription (id,tenant_id,source,request_id,owner_user_id,version_id,holds_slot,create_user,create_time,update_time)
		VALUES ($1,$2,'operator',$3,42,77,1,1,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP)`
	postgresBaselineExec(t, ctx, db, "", sub, 1, "A", "req-1")
	postgresBaselineExec(t, ctx, db, "23505", sub, 2, "A ", "req-2")
	postgresBaselineExec(t, ctx, db, "", sub, 2, "a", "req-2")
	postgresBaselineExec(t, ctx, db, "", `UPDATE blade_vpn_subscription SET is_deleted=1 WHERE id=1`)
	postgresBaselineExec(t, ctx, db, "", sub, 3, "A", "req-3")
	postgresBaselineExec(t, ctx, db, "", `INSERT INTO blade_commerce_category (id,tenant_id,name,create_time,update_time) VALUES (1,'A','类目',now(),now())`)
	const product = `INSERT INTO blade_commerce_product (id,tenant_id,category_id,code,name,delivery_type,description,create_time,update_time)
		VALUES ($1,$2,1,$3,'商品','SERVICE','',now(),now())`
	postgresBaselineExec(t, ctx, db, "23503", product, 1, "a", "Product")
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
	postgresBaselineExec(t, ctx, db, "23514", insertPanel, make([]byte, 193), privateBytes)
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
