package migration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"gorm.io/gorm"
)

// PostgreSQLMigrationsTable 是只记录 PostgreSQL 版本和校验和的迁移历史表。
const PostgreSQLMigrationsTable = "blade_postgresql_schema_migrations"

const postgresMigrationLockSQL = `SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended('blade:migrate:' || ?, 0))`

func (r *Runner) upPostgreSQL(ctx context.Context) ([]string, error) {
	files, err := r.Discover()
	if err != nil {
		return nil, err
	}
	if len(files) == 0 {
		return nil, errors.New("PostgreSQL migration directory is empty")
	}
	for i, file := range files {
		if file.Version != fmt.Sprintf("%06d", i+1) {
			return nil, fmt.Errorf("PostgreSQL migration sequence has a gap at %s", file.Version)
		}
	}

	var applied []string
	err = r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var target string
		if err := tx.Raw(`SELECT current_schema()`).Row().Scan(&target); err != nil {
			return fmt.Errorf("resolve PostgreSQL migration schema: %w", err)
		}
		if strings.HasPrefix(target, "pg_") || target == "information_schema" {
			return errors.New("PostgreSQL migrations require a user schema")
		}
		if err := tx.Exec(`SELECT pg_catalog.set_config('search_path', pg_catalog.quote_ident(?), true)`, target).Error; err != nil {
			return err
		}
		if err := lockPostgreSQL(ctx, tx, target); err != nil {
			return err
		}
		records, err := checkPostgreSQLHistory(tx, files)
		if err != nil {
			return err
		}
		for _, file := range files[len(records):] {
			if err := executePostgreSQLScript(tx, file.SQL); err != nil {
				return fmt.Errorf("execute PostgreSQL migration %s: %w", file.FileName, err)
			}
			if err := tx.Exec(`INSERT INTO `+PostgreSQLMigrationsTable+` (version, description, checksum, applied_at) VALUES (?, ?, ?, CURRENT_TIMESTAMP)`,
				file.Version, file.Description, file.Checksum).Error; err != nil {
				return fmt.Errorf("record PostgreSQL migration %s: %w", file.Version, err)
			}
			applied = append(applied, file.Version)
		}
		return nil
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}
	return applied, nil
}

func lockPostgreSQL(ctx context.Context, tx *gorm.DB, schema string) error {
	lockCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := tx.WithContext(lockCtx).Exec(postgresMigrationLockSQL, schema).Error; err != nil {
		if lockCtx.Err() != nil {
			err = lockCtx.Err()
		}
		return fmt.Errorf("acquire PostgreSQL migration lock: %w", err)
	}
	return nil
}

func checkPostgreSQLHistory(tx *gorm.DB, files []MigrationFile) ([]Record, error) {
	legacy, err := postgreSQLRelationExists(tx, SchemaMigrationsTable)
	if err != nil {
		return nil, err
	}
	if legacy {
		return nil, errors.New("PostgreSQL migration refused imported MySQL migration history")
	}
	if err := tx.Exec(`CREATE TABLE IF NOT EXISTS ` + PostgreSQLMigrationsTable + ` (
		version varchar(64) PRIMARY KEY,
		description varchar(255) NOT NULL,
		checksum varchar(64) NOT NULL,
		applied_at timestamptz NOT NULL
	)`).Error; err != nil {
		return nil, err
	}
	records, err := postgreSQLRecords(tx)
	if err != nil {
		return nil, err
	}
	for i, record := range records {
		if i >= len(files) || record.Version != files[i].Version {
			return nil, errors.New("PostgreSQL migration history is not a prefix of this release")
		}
		if record.Checksum != files[i].Checksum {
			return nil, fmt.Errorf("%w: version %s", ErrChecksumMismatch, record.Version)
		}
	}
	if len(records) == 0 {
		var nonempty bool
		err := tx.Raw(`SELECT EXISTS (
			SELECT FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
			WHERE n.nspname = current_schema() AND c.relname <> ? AND c.relkind IN ('r', 'p', 'v', 'm', 'f', 'S')
		)`, PostgreSQLMigrationsTable).Row().Scan(&nonempty)
		if err != nil {
			return nil, err
		}
		if nonempty {
			return nil, errors.New("PostgreSQL schema has relations without verified migration history")
		}
	}
	return records, nil
}

func postgreSQLRelationExists(db *gorm.DB, name string) (bool, error) {
	var exists bool
	err := db.Raw(`SELECT pg_catalog.to_regclass(pg_catalog.format('%I.%I', current_schema(), ?::text)) IS NOT NULL`, name).Row().Scan(&exists)
	return exists, err
}

func postgreSQLRecords(db *gorm.DB) ([]Record, error) {
	exists, err := postgreSQLRelationExists(db, PostgreSQLMigrationsTable)
	if err != nil || !exists {
		return nil, err
	}
	var rows []Record
	err = db.Raw(`SELECT version, description, checksum, applied_at FROM ` + PostgreSQLMigrationsTable + ` ORDER BY version`).Scan(&rows).Error
	return rows, err
}

func executePostgreSQLScript(tx *gorm.DB, script string) error {
	// PL/pgSQL 将原始脚本交给 PostgreSQL 解析，保留美元引用并禁止脚本提交外层事务。
	body := postgreSQLDelimiter(script, "script")
	block := postgreSQLDelimiter(script, "block")
	return tx.Exec("DO " + block + " BEGIN EXECUTE " + body + "\n" + script + "\n" + body + "; END; " + block).Error
}

func postgreSQLDelimiter(script, purpose string) string {
	for i := 0; ; i++ {
		delimiter := fmt.Sprintf("$blade_%s_%d$", purpose, i)
		if !strings.Contains(script, delimiter) {
			return delimiter
		}
	}
}
