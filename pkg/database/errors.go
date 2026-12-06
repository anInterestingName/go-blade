package database

import (
	"errors"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
	"gorm.io/gorm"
)

// ErrorKind 表示应用可识别的数据库约束或事务错误。
type ErrorKind uint8

const (
	// ErrorOther 表示错误未归为约束冲突或已知的事务竞争。
	ErrorOther ErrorKind = iota
	// ErrorDuplicateKey 表示唯一键冲突。
	ErrorDuplicateKey
	// ErrorDeadlock 表示数据库检测到死锁并终止操作。
	ErrorDeadlock
	// ErrorSerialization 表示事务无法按指定隔离级别串行化。
	ErrorSerialization
	// ErrorLockUnavailable 表示锁等待超时或不等待的加锁操作未获得锁。
	ErrorLockUnavailable
)

// ClassifyError 按驱动错误码识别数据库错误，供调用方决定业务映射及整事务重试策略。
func ClassifyError(err error) ErrorKind {
	if errors.Is(err, gorm.ErrDuplicatedKey) {
		return ErrorDuplicateKey
	}
	var state interface{ SQLState() string }
	if errors.As(err, &state) {
		switch state.SQLState() {
		case "23505":
			return ErrorDuplicateKey
		case "40P01":
			return ErrorDeadlock
		case "40001":
			return ErrorSerialization
		case "55P03":
			return ErrorLockUnavailable
		}
	}
	if err != nil {
		lower := strings.ToLower(err.Error())
		if strings.Contains(lower, "unique constraint failed") ||
			strings.Contains(lower, "violates unique constraint") ||
			strings.Contains(lower, "unique failed") {
			return ErrorDuplicateKey
		}
	}
	return ErrorOther
}

// DuplicateKeyName 返回唯一键或索引名，便于映射业务冲突而不检查冲突值。
func DuplicateKeyName(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return pgErr.ConstraintName
	}
	return ""
}
