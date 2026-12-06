package database

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/core/logx"
	"gorm.io/gorm"
)

// TestClassifyError 验证数据库驱动错误及包装错误保留各自的语义。
func TestClassifyError(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want ErrorKind
	}{
		{&pgconn.PgError{Code: "23505"}, ErrorDuplicateKey},
		{&pgconn.PgError{Code: "40P01"}, ErrorDeadlock},
		{&pgconn.PgError{Code: "40001"}, ErrorSerialization},
		{&pgconn.PgError{Code: "55P03"}, ErrorLockUnavailable},
		{&pgconn.PgError{Code: "57014"}, ErrorOther},
		{gorm.ErrDuplicatedKey, ErrorDuplicateKey},
		{fmt.Errorf("UNIQUE constraint failed: blade_user.email"), ErrorDuplicateKey},
		{fmt.Errorf("constraint failed: UNIQUE constraint failed: blade_tag.code (2067)"), ErrorDuplicateKey},
		{fmt.Errorf("ERROR: duplicate key value violates unique constraint \"uk_code\" (SQLSTATE 23505)"), ErrorDuplicateKey},
		{context.DeadlineExceeded, ErrorOther},
	} {
		require.Equal(t, tc.want, ClassifyError(fmt.Errorf("database operation: %w", tc.err)))
	}
	require.Equal(t, ErrorOther, ClassifyError(nil))
}

// TestDuplicateKeyName 验证唯一键冲突按实际约束识别，与碰撞值的文字无关。
func TestDuplicateKeyName(t *testing.T) {
	require.Equal(t, "uk_user_active_email_global", DuplicateKeyName(&pgconn.PgError{
		Code: "23505", ConstraintName: "uk_user_active_email_global",
	}))
	require.Empty(t, DuplicateKeyName(&pgconn.PgError{Code: "23503", ConstraintName: "foreign_key"}))
	require.Empty(t, DuplicateKeyName(nil))
}

// TestInitGormConfigErrors 验证错误驱动、错误 DSN 和 TLS 选项不会泄露凭据。
func TestInitGormConfigErrors(t *testing.T) {
	var logs bytes.Buffer
	previous := logx.Reset()
	logx.SetWriter(logx.NewWriter(&logs))
	t.Cleanup(func() { logx.SetWriter(previous) })

	for _, tc := range []Config{
		{Driver: "synthetic_secret"},
		{Driver: "mysql", DSN: "postgres://test:synthetic_secret@127.0.0.1/test"},
		{Driver: DriverPostgres},
		{Driver: DriverPostgres, DSN: "postgres://test:synthetic_secret@127.0.0.1:1/test?sslmode=invalid"},
		{Driver: DriverPostgres, DSN: "postgres://test:synthetic_secret@127.0.0.1:1/test?sslmode=disable&connect_timeout=1"},
		{DSN: "test:synthetic_secret@tcp(127.0.0.1:1)/test?timeout=1s"},
	} {
		db, err := InitGorm(tc)
		require.Nil(t, db)
		require.Error(t, err)
		require.NotContains(t, err.Error(), "synthetic_secret")
	}
	require.NotContains(t, logs.String(), "synthetic_secret")
}
