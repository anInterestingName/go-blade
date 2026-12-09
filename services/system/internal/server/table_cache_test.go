package server

import (
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/services/system/internal/model"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

type sysSQLCountLogger struct {
	gormlogger.Interface
	count *atomic.Int32
}

func (l sysSQLCountLogger) LogMode(level gormlogger.LogLevel) gormlogger.Interface {
	return sysSQLCountLogger{Interface: l.Interface.LogMode(level), count: l.count}
}

func (l sysSQLCountLogger) Trace(ctx context.Context, begin time.Time, fc func() (string, int64), err error) {
	l.count.Add(1)
	l.Interface.Trace(ctx, begin, fc, err)
}

func openSystemCacheTestDB(t *testing.T, name string, count *atomic.Int32) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), name)), &gorm.Config{
		Logger: sysSQLCountLogger{Interface: gormlogger.Discard, count: count},
	})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	return db
}

// TestSysHasTableCache 验证系统服务按 DB 隔离缓存、仅缓存 exists==true 及事务复用命中。
func TestSysHasTableCache(t *testing.T) {
	var q1, q2 atomic.Int32
	db1 := openSystemCacheTestDB(t, "sys1.db", &q1)
	db2 := openSystemCacheTestDB(t, "sys2.db", &q2)

	require.False(t, sysHasTable(db1, &model.TopMenu{}, "blade_top_menu"))
	require.NoError(t, db1.AutoMigrate(&model.TopMenu{}))

	q1.Store(0)
	require.True(t, sysHasTable(db1, &model.TopMenu{}, "blade_top_menu"))
	first := q1.Load()
	require.Greater(t, first, int32(0))

	require.True(t, sysHasTable(db1, &model.TopMenu{}, "blade_top_menu"))
	require.NoError(t, db1.Transaction(func(tx *gorm.DB) error {
		require.True(t, sysHasTable(tx, &model.TopMenu{}, "blade_top_menu"))
		return nil
	}))
	require.Equal(t, first, q1.Load())

	require.False(t, sysHasTable(db2, &model.TopMenu{}, "blade_top_menu"))
}
