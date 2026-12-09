package server

import (
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/pkg/mq"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

type deskSQLCountLogger struct {
	gormlogger.Interface
	count *atomic.Int32
}

func (l deskSQLCountLogger) LogMode(level gormlogger.LogLevel) gormlogger.Interface {
	return deskSQLCountLogger{Interface: l.Interface.LogMode(level), count: l.count}
}

func (l deskSQLCountLogger) Trace(ctx context.Context, begin time.Time, fc func() (string, int64), err error) {
	l.count.Add(1)
	l.Interface.Trace(ctx, begin, fc, err)
}

func openDeskCacheTestDB(t *testing.T, name string, count *atomic.Int32) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), name)), &gorm.Config{
		Logger: deskSQLCountLogger{Interface: gormlogger.Discard, count: count},
	})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	return db
}

// TestDeskHasTableCache 验证工作台服务按 DB 隔离缓存、仅缓存 exists==true 及事务复用命中。
func TestDeskHasTableCache(t *testing.T) {
	var q1, q2 atomic.Int32
	db1 := openDeskCacheTestDB(t, "desk1.db", &q1)
	db2 := openDeskCacheTestDB(t, "desk2.db", &q2)

	require.False(t, deskHasTable(db1, &mq.OutboxRecord{}, "blade_mq_outbox"))
	require.NoError(t, db1.AutoMigrate(&mq.OutboxRecord{}))

	q1.Store(0)
	require.True(t, deskHasTable(db1, &mq.OutboxRecord{}, "blade_mq_outbox"))
	first := q1.Load()
	require.Greater(t, first, int32(0))

	require.True(t, deskHasTable(db1, &mq.OutboxRecord{}, "blade_mq_outbox"))
	require.NoError(t, db1.Transaction(func(tx *gorm.DB) error {
		require.True(t, deskHasTable(tx, &mq.OutboxRecord{}, "blade_mq_outbox"))
		return nil
	}))
	require.Equal(t, first, q1.Load())

	require.False(t, deskHasTable(db2, &mq.OutboxRecord{}, "blade_mq_outbox"))
}
