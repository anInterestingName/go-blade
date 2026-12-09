package logic

import (
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/services/auth/internal/model"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

type authSQLCountLogger struct {
	gormlogger.Interface
	count *atomic.Int32
}

func (l authSQLCountLogger) LogMode(level gormlogger.LogLevel) gormlogger.Interface {
	return authSQLCountLogger{Interface: l.Interface.LogMode(level), count: l.count}
}

func (l authSQLCountLogger) Trace(ctx context.Context, begin time.Time, fc func() (string, int64), err error) {
	l.count.Add(1)
	l.Interface.Trace(ctx, begin, fc, err)
}

func openAuthCacheTestDB(t *testing.T, name string, count *atomic.Int32) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), name)), &gorm.Config{
		Logger: authSQLCountLogger{Interface: gormlogger.Discard, count: count},
	})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	return db
}

// TestAuthHasTableCache 验证按 DB 隔离缓存、仅缓存 exists==true 及事务复用命中。
func TestAuthHasTableCache(t *testing.T) {
	var q1, q2 atomic.Int32
	db1 := openAuthCacheTestDB(t, "auth1.db", &q1)
	db2 := openAuthCacheTestDB(t, "auth2.db", &q2)

	// 1. 先构造检查、后建表：exists==false 不缓存，建表后立即命中 true。
	require.False(t, authHasTable(db1, &model.Role{}, "blade_role"))
	require.NoError(t, db1.AutoMigrate(&model.Role{}))

	q1.Store(0)
	require.True(t, authHasTable(db1, &model.Role{}, "blade_role"))
	firstCalls := q1.Load()
	require.Greater(t, firstCalls, int32(0))

	// 2. 再次查询与事务 tx 内查询均命中缓存，不再发元数据 SQL。
	require.True(t, authHasTable(db1, &model.Role{}, "blade_role"))
	require.NoError(t, db1.Transaction(func(tx *gorm.DB) error {
		require.True(t, authHasTable(tx, &model.Role{}, "blade_role"))
		return nil
	}))
	require.Equal(t, firstCalls, q1.Load())

	// 3. 多 DB 隔离：db2 未建表时仍返回 false，不被 db1 缓存污染。
	require.False(t, authHasTable(db2, &model.Role{}, "blade_role"))
}
