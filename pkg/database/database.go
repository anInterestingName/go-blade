// Package database 提供 GORM 数据库连接配置与多租户驱动支持。
package database

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/go-blade/pkg/tenant"
	"github.com/jackc/pgx/v5"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
	"gorm.io/gorm/schema"
)

// DriverPostgres 标识 PostgreSQL 驱动。
const DriverPostgres = "postgres"

// Config 数据库数据源配置结构体。
type Config struct {
	// Driver 指定数据库驱动，留空使用 PostgreSQL。
	Driver string `json:",optional"`
	// DSN 自定义数据源连接串，PostgreSQL 必须显式提供。
	DSN string `json:",optional"`
	// TablePrefix 统一数据表前缀（默认 "blade_"）
	TablePrefix string `json:",default=blade_"`
	// MaxIdleConns 连接池最大空闲连接数
	MaxIdleConns int `json:",default=32"`
	// MaxOpenConns 连接池最大允许打开的连接总数
	MaxOpenConns int `json:",default=100"`
	// ConnMaxLifetime 连接存活的最长时间
	ConnMaxLifetime time.Duration `json:",default=1h"`
	// ConnMaxIdleTime 空闲连接回收的最长空闲时间
	ConnMaxIdleTime time.Duration `json:",default=5m"`
	// SlowThreshold 慢查询记录阈值（超过该时长判定为慢 SQL）
	SlowThreshold time.Duration `json:",default=200ms"`
	// LogLevel 日志输出级别 ("silent", "error", "warn", "info")
	LogLevel string `json:",default=warn"`
	// EnableTenant 是否启用多租户数据自动物理隔离插件
	// 注意：为保证 Config 零值与默认规范一致，当为 nil 时默认视为 true。
	EnableTenant *bool `json:",default=true"`
	// EnableAudit 是否启用 GORM 自动审计与行级数据权限插件
	// 注意：为保证 Config 零值与默认规范一致，当为 nil 时默认视为 true。
	EnableAudit *bool `json:",default=true"`
}

// applyDefaults 补全 Config 的默认值，确保无论是通过反序列化还是直接代码实例化均保持行为一致。
func (c *Config) applyDefaults() {
	if c.TablePrefix == "" {
		c.TablePrefix = "blade_"
	}
	if c.MaxIdleConns == 0 {
		c.MaxIdleConns = 32
	}
	if c.MaxOpenConns == 0 {
		c.MaxOpenConns = 100
	}
	if c.ConnMaxLifetime == 0 {
		c.ConnMaxLifetime = time.Hour
	}
	if c.ConnMaxIdleTime == 0 {
		c.ConnMaxIdleTime = 5 * time.Minute
	}
	if c.SlowThreshold == 0 {
		c.SlowThreshold = 200 * time.Millisecond
	}
	if c.LogLevel == "" {
		c.LogLevel = "warn"
	}
	if c.EnableTenant == nil {
		defaultTenant := true
		c.EnableTenant = &defaultTenant
	}
	if c.EnableAudit == nil {
		defaultAudit := true
		c.EnableAudit = &defaultAudit
	}
}

// DriverName 返回规范化驱动名，未指定时返回 PostgreSQL。
func (c Config) DriverName() string {
	if name := strings.ToLower(strings.TrimSpace(c.Driver)); name != "" {
		return name
	}
	return DriverPostgres
}

// Validate 验证驱动及 PostgreSQL 连接配置，错误中不包含连接凭据。
func (c Config) Validate() error {
	if c.DriverName() != DriverPostgres {
		return errors.New("unsupported database driver; PostgreSQL is required")
	}
	dsn := strings.TrimSpace(c.DSN)
	if dsn == "" {
		return errors.New("postgres database DSN is required")
	}
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil || cfg.Database == "" {
		return errors.New("postgres database DSN must identify a valid database")
	}
	return nil
}

func newGormConfig(c Config, logger gormlogger.Interface) *gorm.Config {
	return &gorm.Config{
		Logger: logger,
		NamingStrategy: schema.NamingStrategy{
			TablePrefix:   c.TablePrefix,
			SingularTable: true, // 不自动添加复数 s
		},
		DisableForeignKeyConstraintWhenMigrating: true,
		// 统一使用 UTC，防止 GORM autoCreateTime/autoUpdateTime 在 AuditPlugin 之后写入本地时区时间。
		NowFunc: func() time.Time {
			return time.Now().UTC()
		},
	}
}

// InitGorm 初始化 GORM 数据库连接实例，挂载链路日志适配器并按需挂载租户隔离插件。
func InitGorm(c Config) (_ *gorm.DB, err error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	c.applyDefaults()

	logLevel := gormlogger.Warn
	switch c.LogLevel {
	case "silent":
		logLevel = gormlogger.Silent
	case "error":
		logLevel = gormlogger.Error
	case "warn":
		logLevel = gormlogger.Warn
	case "info":
		logLevel = gormlogger.Info
	}

	customLogger := NewGormLogger(c.SlowThreshold, logLevel)

	db, err := gorm.Open(postgres.Open(strings.TrimSpace(c.DSN)), newGormConfig(c, customLogger.LogMode(gormlogger.Silent)))
	if err != nil {
		return nil, errors.New("failed to initialize PostgreSQL database; check DSN, TLS and connectivity")
	}
	db.Logger = customLogger

	sqlDB, err := db.DB()
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			_ = sqlDB.Close()
		}
	}()

	sqlDB.SetMaxIdleConns(c.MaxIdleConns)
	sqlDB.SetMaxOpenConns(c.MaxOpenConns)
	sqlDB.SetConnMaxLifetime(c.ConnMaxLifetime)
	sqlDB.SetConnMaxIdleTime(c.ConnMaxIdleTime)

	// 如果开启多租户隔离，挂载 TenantPlugin
	if c.EnableTenant != nil && *c.EnableTenant {
		if err := db.Use(tenant.NewTenantPlugin()); err != nil {
			return nil, fmt.Errorf("failed to register tenant plugin: %w", err)
		}
	}

	// 如果开启自动审计与数据权限，挂载 AuditPlugin 与 DataScopePlugin
	if c.EnableAudit != nil && *c.EnableAudit {
		if err := db.Use(NewAuditPlugin()); err != nil {
			return nil, fmt.Errorf("failed to register audit plugin: %w", err)
		}
		if err := db.Use(NewDataScopePlugin()); err != nil {
			return nil, fmt.Errorf("failed to register datascope plugin: %w", err)
		}
	}

	// 默认挂载 OpenTelemetry 全链路追踪与 SQL Prometheus 指标采集插件
	if err := db.Use(NewTracingPlugin()); err != nil {
		return nil, fmt.Errorf("failed to register tracing plugin: %w", err)
	}

	return db, nil
}
