//go:build integration

package migration

import (
	"context"
	"fmt"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func postgresRunnerTestDB(t *testing.T) *gorm.DB {
	t.Helper()
	conn := postgresTestDatabase(t)
	pool := stdlib.OpenDB(*conn.Config())
	t.Cleanup(func() { _ = pool.Close() })
	db, err := gorm.Open(postgres.New(postgres.Config{Conn: pool}), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err)
	return db
}

// TestPostgreSQLRunnerHistory 验证竞争执行、整段 SQL、幂等与历史前缀保护。
func TestPostgreSQLRunnerHistory(t *testing.T) {
	db := postgresRunnerTestDB(t)
	ctx := t.Context()
	const first = "000001_example.up.sql"
	const second = "000002_seed.up.sql"
	files := fstest.MapFS{
		first: {Data: []byte(`CREATE TABLE blade_probe (id bigint PRIMARY KEY, note text);
CREATE FUNCTION blade_probe_note() RETURNS text LANGUAGE plpgsql AS $$
BEGIN RETURN 'hello; $blade_script_0$ $blade_block_0$'; END; $$;
SELECT pg_sleep(0.2);`)},
		second: {Data: []byte(`INSERT INTO blade_probe VALUES (1, blade_probe_note());`)},
	}
	runner := NewRunner(db, files)
	start := make(chan struct{})
	type result struct {
		applied []string
		err     error
	}
	results := make(chan result, 2)
	for range 2 {
		go func() {
			<-start
			applied, err := runner.Up(ctx)
			results <- result{applied, err}
		}()
	}
	close(start)
	var applied []string
	for range 2 {
		r := <-results
		require.NoError(t, r.err)
		applied = append(applied, r.applied...)
	}
	require.Equal(t, []string{"000001", "000002"}, applied)
	var note string
	require.NoError(t, db.Raw(`SELECT note FROM blade_probe WHERE id=1`).Row().Scan(&note))
	require.Equal(t, "hello; $blade_script_0$ $blade_block_0$", note)
	assertPostgreSQLRelation(t, db, SchemaMigrationsTable, false)
	records, err := runner.Applied(ctx)
	require.NoError(t, err)
	require.Len(t, records, 2)
	found, err := runner.Discover()
	require.NoError(t, err)
	for i, record := range records {
		require.Equal(t, found[i].Checksum, record.Checksum)
	}
	applied, err = runner.Up(ctx)
	require.NoError(t, err)
	require.Empty(t, applied)
	modified := fstest.MapFS{first: files[first], second: {Data: []byte(`SELECT 1`)}}
	_, err = NewRunner(db, modified).Up(ctx)
	require.ErrorIs(t, err, ErrChecksumMismatch)
	_, err = NewRunner(db, fstest.MapFS{first: files[first], "000003_gap.up.sql": files[second]}).Up(ctx)
	require.ErrorContains(t, err, "sequence has a gap")
	_, err = NewRunner(db, fstest.MapFS{first: files[first]}).Up(ctx)
	require.ErrorContains(t, err, "history is not a prefix")
	require.NoError(t, db.Exec(`DELETE FROM `+PostgreSQLMigrationsTable+` WHERE version='000001'`).Error)
	_, err = runner.Up(ctx)
	require.ErrorContains(t, err, "history is not a prefix")
}

// TestPostgreSQLRunnerRollback 验证异常 SQL 与脚本内事务控制均不会留下新结构或历史记录。
func TestPostgreSQLRunnerRollback(t *testing.T) {
	db := postgresRunnerTestDB(t)
	ctx := t.Context()
	const init = `CREATE TABLE blade_first (id bigint PRIMARY KEY);`
	first := fstest.MapFS{"000001_first.up.sql": {Data: []byte(init)}}
	_, err := NewRunner(db, first).Up(ctx)
	require.NoError(t, err)
	for _, invalid := range []string{
		`INSERT INTO missing_relation VALUES (1);`,
		`COMMIT;`,
	} {
		files := fstest.MapFS{
			"000001_first.up.sql":   first["000001_first.up.sql"],
			"000002_second.up.sql":  {Data: []byte(`CREATE TABLE blade_second (id int);`)},
			"000003_invalid.up.sql": {Data: []byte(`CREATE TABLE blade_third (id int); ` + invalid)},
		}
		runner := NewRunner(db, files)
		applied, err := runner.Up(ctx)
		require.ErrorContains(t, err, "000003_invalid.up.sql")
		require.Empty(t, applied)
		assertPostgreSQLRelation(t, db, "blade_second", false)
		assertPostgreSQLRelation(t, db, "blade_third", false)
		records, err := runner.Applied(ctx)
		require.NoError(t, err)
		require.Len(t, records, 1)
	}
	first["000002_second.up.sql"] = &fstest.MapFile{Data: []byte(`CREATE TABLE blade_second (id int);`)}
	applied, err := NewRunner(db, first).Up(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"000002"}, applied)
}

// TestPostgreSQLRunnerRefusesUnmanagedHistory 验证外来历史和无版本表都不能进入部署迁移。
func TestPostgreSQLRunnerRefusesUnmanagedHistory(t *testing.T) {
	db := postgresRunnerTestDB(t)
	runner := NewRunner(db, postgresProbeMigration(`CREATE TABLE blade_probe (id int);`))
	require.NoError(t, db.Exec(`CREATE TABLE `+SchemaMigrationsTable+` (version text);`).Error)
	_, err := runner.Up(t.Context())
	require.ErrorContains(t, err, "imported MySQL migration history")
	require.NoError(t, db.Exec(`ALTER TABLE `+SchemaMigrationsTable+` RENAME TO blade_manual;`).Error)
	_, err = runner.Up(t.Context())
	require.ErrorContains(t, err, "without verified migration history")
	assertPostgreSQLRelation(t, db, PostgreSQLMigrationsTable, false)
	assertPostgreSQLRelation(t, db, "blade_probe", false)
}

// TestPostgreSQLRunnerCancellation 验证锁等待超时、运行取消与后端中断可安全重跑。
func TestPostgreSQLRunnerCancellation(t *testing.T) {
	db := postgresRunnerTestDB(t)
	const create = `CREATE TABLE blade_probe (id int);`
	runner := NewRunner(db, postgresProbeMigration(create))
	holder := db.Begin()
	require.NoError(t, holder.Error)
	t.Cleanup(func() { _ = holder.Rollback().Error })
	require.NoError(t, holder.Exec(postgresMigrationLockSQL, "public").Error)
	bounded, stop := context.WithTimeout(t.Context(), 150*time.Millisecond)
	defer stop()
	_, err := runner.Up(bounded)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NoError(t, holder.Rollback().Error)
	assertPostgreSQLRelation(t, db, PostgreSQLMigrationsTable, false)

	for i, terminate := range []bool{false, true} {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		lockID := 87654 + i
		blocked := NewRunner(db, postgresProbeMigration(create+fmt.Sprintf(" SELECT pg_advisory_xact_lock(%d); SELECT pg_sleep(30);", lockID)))
		done := make(chan error, 1)
		go func() { _, err := blocked.Up(ctx); done <- err }()
		var pid int
		require.Eventually(t, func() bool {
			pid = 0
			err := db.Raw(`SELECT pid FROM pg_catalog.pg_locks WHERE locktype='advisory' AND granted AND classid=0 AND objid=?
			AND database=(SELECT oid FROM pg_catalog.pg_database WHERE datname=current_database())`, lockID).Scan(&pid).Error
			return err == nil && pid != 0
		}, 5*time.Second, 25*time.Millisecond)
		if terminate {
			var terminated bool
			require.NoError(t, db.Raw(`SELECT pg_catalog.pg_terminate_backend(?)`, pid).Row().Scan(&terminated))
			require.True(t, terminated)
			require.Error(t, <-done)
		} else {
			cancel()
			require.ErrorIs(t, <-done, context.Canceled)
			// pgx 可先关闭客户端连接。确保仍在执行 probe 的后端结束后才进入下一轮。
			require.NoError(t, db.Exec(`SELECT pg_catalog.pg_terminate_backend(pid, 5000) FROM pg_catalog.pg_locks
			WHERE locktype='advisory' AND granted AND classid=0 AND objid=?
			AND database=(SELECT oid FROM pg_catalog.pg_database WHERE datname=current_database())`, lockID).Error)
		}
		assertPostgreSQLRelation(t, db, PostgreSQLMigrationsTable, false)
		assertPostgreSQLRelation(t, db, "blade_probe", false)
	}
	applied, err := runner.Up(t.Context())
	require.NoError(t, err)
	require.Equal(t, []string{"000001"}, applied)
}

func postgresProbeMigration(sql string) fstest.MapFS {
	return fstest.MapFS{"000001_probe.up.sql": {Data: []byte(sql)}}
}

func assertPostgreSQLRelation(t *testing.T, db *gorm.DB, name string, expected bool) {
	t.Helper()
	exists, err := postgreSQLRelationExists(db, name)
	require.NoError(t, err)
	require.Equal(t, expected, exists, name)
}
