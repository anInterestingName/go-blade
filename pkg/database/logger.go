// Package database 提供基于 GORM 的数据库连接池管理与结构化日志适配。
// 将 GORM 执行的 SQL 日志、慢查询与错误日志统一接入 pkg/logger 结构化日志体系。
package database

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"strings"
	"time"

	"github.com/go-blade/pkg/logger"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

const gormLogComponent = "gorm"

var gormBaseLogger = logger.Component(gormLogComponent)

// GormLogger 适配器结构体：实现 GORM 的 logger.Interface 接口。
// 负责将 SQL 语句、受影响行数、慢查询与数据库错误以结构化字段接入 pkg/logger，
// 自动输出真实 WARN 级别、跳过 GORM/封装栈指向真实业务调用点，并严格遵守 WithSensitiveSQL 脱敏边界。
type GormLogger struct {
	// SlowThreshold 慢查询耗时阈值（超过该时长判定为慢 SQL 并以真实 WARN 级别打印）
	SlowThreshold time.Duration
	// LogLevel 日志打印级别阈值 (Silent, Error, Warn, Info)
	LogLevel gormlogger.LogLevel
}

// NewGormLogger 构造并初始化一个适配 pkg/logger 的 GormLogger 实例。
// slowThreshold: 慢查询阈值（缺省默认 200ms）；level: 日志过滤级别。
func NewGormLogger(slowThreshold time.Duration, level gormlogger.LogLevel) *GormLogger {
	if slowThreshold <= 0 {
		slowThreshold = 200 * time.Millisecond
	}
	return &GormLogger{
		SlowThreshold: slowThreshold,
		LogLevel:      level,
	}
}

// LogMode 调整日志记录器的级别并返回新的 logger 接口实例。
func (l *GormLogger) LogMode(level gormlogger.LogLevel) gormlogger.Interface {
	newLogger := *l
	newLogger.LogLevel = level
	return &newLogger
}

// Info 输出普通数据库信息日志至 pkg/logger（INFO 级别）。
func (l *GormLogger) Info(ctx context.Context, msg string, data ...interface{}) {
	if l.LogLevel >= gormlogger.Info {
		if gormBaseLogger.NeedsSource(slog.LevelInfo) {
			gormBaseLogger.WithCallerSkip(gormCallerSkip()).Info(
				ctx,
				formatGormMessage(msg, data...),
				logger.Event("db.info"),
			)
			return
		}
		gormBaseLogger.Info(
			ctx,
			formatGormMessage(msg, data...),
			logger.Event("db.info"),
		)
	}
}

// Warn 输出数据库警告日志至 pkg/logger（真实 WARN 级别，无文本前缀）。
func (l *GormLogger) Warn(ctx context.Context, msg string, data ...interface{}) {
	if l.LogLevel >= gormlogger.Warn {
		gormBaseLogger.WithCallerSkip(gormCallerSkip()).Warn(
			ctx,
			formatGormMessage(msg, data...),
			logger.Event("db.warn"),
		)
	}
}

// Error 输出数据库异常与错误日志至 pkg/logger（ERROR 级别）。
func (l *GormLogger) Error(ctx context.Context, msg string, data ...interface{}) {
	if l.LogLevel >= gormlogger.Error {
		gormBaseLogger.WithCallerSkip(gormCallerSkip()).Error(
			ctx,
			formatGormMessage(msg, data...),
			logger.Event("db.error"),
		)
	}
}

// Trace 捕获并记录单条 SQL 执行追踪信息。
// 自动判定错误与慢 SQL 并按语义输出 ERROR/WARN/INFO 与结构化 KV，完整保留 WithSensitiveSQL 脱敏与 ErrRecordNotFound 过滤语义。
func (l *GormLogger) Trace(ctx context.Context, begin time.Time, fc func() (sql string, rowsAffected int64), err error) {
	if l.LogLevel <= gormlogger.Silent {
		return
	}

	elapsed := time.Since(begin)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		err = nil
	}
	err = observableSQLError(ctx, err)

	isErr := err != nil && l.LogLevel >= gormlogger.Error
	isSlow := !isErr && elapsed > l.SlowThreshold && l.SlowThreshold != 0 && l.LogLevel >= gormlogger.Warn
	isInfo := !isErr && !isSlow && l.LogLevel >= gormlogger.Info
	if !(isErr || isSlow || isInfo) {
		return
	}

	sqlText, rows := "[sensitive SQL]", int64(0)
	if !sensitiveSQL(ctx) && fc != nil {
		sqlText, rows = fc()
	}

	switch {
	case isErr:
		gormBaseLogger.WithCallerSkip(gormCallerSkip()).Error(ctx, "database query failed",
			logger.Event("db.error"),
			logger.DurationMs(elapsed),
			logger.Int64(logger.FieldRows, rows),
			logger.String(logger.FieldSQL, sqlText),
			logger.Err(err),
		)
	case isSlow:
		gormBaseLogger.WithCallerSkip(gormCallerSkip()).Warn(ctx, "slow database query",
			logger.Event("db.slow_query"),
			logger.DurationMs(elapsed),
			logger.Int64(logger.FieldSlowThresholdMs, l.SlowThreshold.Milliseconds()),
			logger.Int64(logger.FieldRows, rows),
			logger.String(logger.FieldSQL, sqlText),
		)
	case isInfo:
		if gormBaseLogger.NeedsSource(slog.LevelInfo) {
			gormBaseLogger.WithCallerSkip(gormCallerSkip()).Info(ctx, "database query completed",
				logger.Event("db.query"),
				logger.DurationMs(elapsed),
				logger.Int64(logger.FieldRows, rows),
				logger.String(logger.FieldSQL, sqlText),
			)
			return
		}
		gormBaseLogger.Info(ctx, "database query completed",
			logger.Event("db.query"),
			logger.DurationMs(elapsed),
			logger.Int64(logger.FieldRows, rows),
			logger.String(logger.FieldSQL, sqlText),
		)
	}
}

func formatGormMessage(msg string, data ...interface{}) string {
	if len(data) == 0 {
		return msg
	}
	return fmt.Sprintf(msg, data...)
}

func gormCallerSkip() int {
	var pcs [24]uintptr
	// skip=2 跳过 runtime.Callers 与 gormCallerSkip，从 GormLogger 方法帧开始按物理 PC 计数。
	n := runtime.Callers(2, pcs[:])
	if n == 0 {
		return 1
	}
	frames := runtime.CallersFrames(pcs[:n])
	extraSkip := 0
	var lastPC uintptr
	for {
		frame, more := frames.Next()
		if frame.PC != lastPC {
			lastPC = frame.PC
			if !isGormOrLoggerFrame(frame.File) {
				break
			}
			extraSkip++
		}
		if !more {
			break
		}
	}
	if extraSkip < 1 {
		return 1
	}
	return extraSkip
}

func isGormOrLoggerFrame(file string) bool {
	normalized := strings.ReplaceAll(file, "\\", "/")
	if strings.HasSuffix(normalized, "_test.go") {
		return false
	}
	return strings.HasSuffix(normalized, "/pkg/database/logger.go") ||
		strings.Contains(normalized, "/gorm.io/gorm") ||
		strings.Contains(normalized, "/gorm.io/driver/")
}

var _ gormlogger.Interface = (*GormLogger)(nil)
