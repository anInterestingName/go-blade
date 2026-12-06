package job

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"regexp"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivermigrate"
)

const (
	// RiverSchemaAuth 表示认证服务（auth）使用的独立 River PostgreSQL Schema。
	RiverSchemaAuth = "river_auth"
	// RiverSchemaCommerce 表示商城服务（commerce）使用的独立 River PostgreSQL Schema。
	RiverSchemaCommerce = "river_commerce"
	// RiverSchemaSystem 表示系统服务（system）使用的独立 River PostgreSQL Schema。
	RiverSchemaSystem = "river_system"
	// RiverSchemaDesk 表示协同工作台服务（desk）使用的独立 River PostgreSQL Schema。
	RiverSchemaDesk = "river_desk"
)

// DefaultRiverSchemas 声明 go-blade 部署期统一迁移的 4 个微服务独立 River Schema。
var DefaultRiverSchemas = []string{
	RiverSchemaAuth,
	RiverSchemaCommerce,
	RiverSchemaSystem,
	RiverSchemaDesk,
}

// ErrInvalidRiverSchema 表示 River Schema 名称不合法或命中了禁止污染的保留 Schema（如 public）。
var ErrInvalidRiverSchema = errors.New("invalid river schema name")

var riverSchemaIdentRegexp = regexp.MustCompile(`^[a-z][a-z0-9_]{0,62}$`)

// ValidateRiverSchema 严格校验 River 目标 PostgreSQL Schema 名称。
// 仅允许匹配 `^[a-z][a-z0-9_]{0,62}$` 的合法标识符，并显式拒绝空串、"public"、"information_schema"
// 及任何 "pg_" 系统保留前缀，防止 SQL 注入与 River 内部表污染 public Schema。
func ValidateRiverSchema(schema string) error {
	if schema == "" || !riverSchemaIdentRegexp.MatchString(schema) {
		return fmt.Errorf("%w: %q must match ^[a-z][a-z0-9_]{0,62}$", ErrInvalidRiverSchema, schema)
	}
	if schema == "public" || schema == "information_schema" || strings.HasPrefix(schema, "pg_") {
		return fmt.Errorf("%w: reserved schema %q is forbidden for river tables", ErrInvalidRiverSchema, schema)
	}
	return nil
}

// MigrateRiverSchema 在指定独立 PostgreSQL Schema 中幂等创建 Schema 并执行 River 向上迁移。
// 本函数仅供部署期迁移工具与集成测试调用，严禁在业务微服务启动或请求处理路径中调用。
func MigrateRiverSchema(ctx context.Context, pool *pgxpool.Pool, schema string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ValidateRiverSchema(schema); err != nil {
		return err
	}
	if pool == nil {
		return errors.New("pgx pool is required for river schema migration")
	}

	createSQL := "CREATE SCHEMA IF NOT EXISTS " + pgx.Identifier{schema}.Sanitize()
	if _, err := pool.Exec(ctx, createSQL); err != nil {
		return fmt.Errorf("create river schema %q failed: %w", schema, err)
	}

	migrator, err := rivermigrate.New(riverpgxv5.New(pool), &rivermigrate.Config{
		Schema: schema,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		return fmt.Errorf("create river migrator for schema %q failed: %w", schema, err)
	}
	if _, err := migrator.Migrate(ctx, rivermigrate.DirectionUp, nil); err != nil {
		return fmt.Errorf("migrate river schema %q failed: %w", schema, err)
	}
	return nil
}

// MigrateRiverSchemas 依次幂等迁移多个独立 River PostgreSQL Schema。
// 未传入任何 Schema 时默认迁移 DefaultRiverSchemas；执行前会先全量校验所有名称并自动去重。
func MigrateRiverSchemas(ctx context.Context, pool *pgxpool.Pool, schemas ...string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	targets := schemas
	if len(targets) == 0 {
		targets = DefaultRiverSchemas
	}

	dedup := make([]string, 0, len(targets))
	seen := make(map[string]struct{}, len(targets))
	for _, s := range targets {
		if err := ValidateRiverSchema(s); err != nil {
			return err
		}
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		dedup = append(dedup, s)
	}

	if pool == nil {
		return errors.New("pgx pool is required for river schema migration")
	}

	for _, schema := range dedup {
		if err := MigrateRiverSchema(ctx, pool, schema); err != nil {
			return err
		}
	}
	return nil
}
