package database

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	// DefaultPGXPoolMaxConns 表示独立 PGX 连接池的默认最大连接数。
	DefaultPGXPoolMaxConns int32 = 8
	// DefaultPGXPoolMinConns 表示独立 PGX 连接池的默认最小保活连接数。
	DefaultPGXPoolMinConns int32 = 1
	// DefaultPGXPoolHealthCheckPeriod 表示独立 PGX 连接池的默认后台健康检查周期。
	DefaultPGXPoolHealthCheckPeriod = 30 * time.Second
)

type pgxPoolOptions struct {
	maxConns          int32
	minConns          int32
	minConnsSet       bool
	maxConnLifetime   time.Duration
	maxConnIdleTime   time.Duration
	healthCheckPeriod time.Duration
}

// PGXPoolOption 定义独立 PGX 连接池的可选配置函数。
type PGXPoolOption func(*pgxPoolOptions)

// WithPGXMaxConns 设置独立 PGX 连接池的最大连接数（仅大于 0 时生效）。
func WithPGXMaxConns(n int32) PGXPoolOption {
	return func(o *pgxPoolOptions) {
		if n > 0 {
			o.maxConns = n
		}
	}
}

// WithPGXMinConns 设置独立 PGX 连接池的最小保活连接数（仅大于等于 0 时生效）。
func WithPGXMinConns(n int32) PGXPoolOption {
	return func(o *pgxPoolOptions) {
		if n >= 0 {
			o.minConns = n
			o.minConnsSet = true
		}
	}
}

// WithPGXMaxConnLifetime 设置独立 PGX 连接池单个连接的最大存活时长（仅大于 0 时生效）。
func WithPGXMaxConnLifetime(d time.Duration) PGXPoolOption {
	return func(o *pgxPoolOptions) {
		if d > 0 {
			o.maxConnLifetime = d
		}
	}
}

// WithPGXMaxConnIdleTime 设置独立 PGX 连接池空闲连接的最大保留时长（仅大于 0 时生效）。
func WithPGXMaxConnIdleTime(d time.Duration) PGXPoolOption {
	return func(o *pgxPoolOptions) {
		if d > 0 {
			o.maxConnIdleTime = d
		}
	}
}

// WithPGXHealthCheckPeriod 设置独立 PGX 连接池后台健康检查周期（仅大于 0 时生效）。
func WithPGXHealthCheckPeriod(d time.Duration) PGXPoolOption {
	return func(o *pgxPoolOptions) {
		if d > 0 {
			o.healthCheckPeriod = d
		}
	}
}

func buildPGXPoolConfig(cfg Config, opts ...PGXPoolOption) (*pgxpool.Config, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg.applyDefaults()

	poolCfg, err := pgxpool.ParseConfig(strings.TrimSpace(cfg.DSN))
	if err != nil {
		return nil, errors.New("failed to parse PostgreSQL pgx pool configuration; check DSN")
	}

	resolved := pgxPoolOptions{
		maxConns:          DefaultPGXPoolMaxConns,
		minConns:          DefaultPGXPoolMinConns,
		maxConnLifetime:   cfg.ConnMaxLifetime,
		healthCheckPeriod: DefaultPGXPoolHealthCheckPeriod,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&resolved)
		}
	}
	if resolved.maxConns <= 0 {
		resolved.maxConns = DefaultPGXPoolMaxConns
	}
	if resolved.minConns < 0 {
		resolved.minConns = 0
	}
	if resolved.minConns > resolved.maxConns {
		resolved.minConns = resolved.maxConns
	}

	poolCfg.MaxConns = resolved.maxConns
	poolCfg.MinConns = resolved.minConns
	poolCfg.MaxConnLifetime = resolved.maxConnLifetime
	poolCfg.HealthCheckPeriod = resolved.healthCheckPeriod
	if resolved.maxConnIdleTime > 0 {
		poolCfg.MaxConnIdleTime = resolved.maxConnIdleTime
	}

	return poolCfg, nil
}

// OpenPGXPool 基于既有 database.Config 打开独立于业务 GORM 的有界 *pgxpool.Pool 连接池。
// 默认采用 MaxConns=8、MinConns=1、MaxConnLifetime=cfg.ConnMaxLifetime 与 HealthCheckPeriod=30s，
// 并在返回前执行连通性探活；所有失败路径均做脱敏收敛，绝不泄露原始 DSN、密码或主机凭据。
func OpenPGXPool(ctx context.Context, cfg Config, opts ...PGXPoolOption) (*pgxpool.Pool, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	poolCfg, err := buildPGXPoolConfig(cfg, opts...)
	if err != nil {
		return nil, err
	}

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, errors.New("failed to initialize PostgreSQL pgx pool; check DSN, TLS and connectivity")
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, fmt.Errorf("failed to connect to PostgreSQL pgx pool: %w", ctxErr)
		}
		return nil, errors.New("failed to connect to PostgreSQL pgx pool; check DSN, TLS and connectivity")
	}

	return pool, nil
}
