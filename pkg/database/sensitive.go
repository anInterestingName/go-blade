// Package database 支持对敏感 SQL 操作隐藏参数及数据库错误原文，同时保留指标与链路状态。
package database

import (
	"context"
	"errors"
)

type sensitiveSQLKey struct{}

// WithSensitiveSQL 标记当前 SQL 含敏感数据，日志和 Span 不记录 SQL 文本或数据库错误原文。
// 调用者仍收到原始错误，以便按错误类型处理唯一键或并发冲突。
func WithSensitiveSQL(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, sensitiveSQLKey{}, true)
}

func sensitiveSQL(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(sensitiveSQLKey{}).(bool)
	return v
}

func observableSQLError(ctx context.Context, err error) error {
	if err != nil && sensitiveSQL(ctx) {
		return errors.New("sensitive database operation failed")
	}
	return err
}
