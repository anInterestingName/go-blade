// Package mq 验证消息队列后台轮询的 Redis 请求行为。
package mq

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/glebarez/sqlite"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/tenant"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/core/logx"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"gorm.io/gorm"
)

const systemRelayLockKey = "blade:mq:outbox:relay:system:lock"

type slowMQLockHook struct{}

func (slowMQLockHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (slowMQLockHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (slowMQLockHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() == "set" && (cmd.Args()[1] == RedisDelayedLockKey || cmd.Args()[1] == systemRelayLockKey) {
			time.Sleep(120 * time.Millisecond)
		}
		return next(ctx, cmd)
	}
}

// TestMQIdlePollDoesNotAcquireRedisLocks 验证没有到期消息时轮询不会触发 Redis 加锁慢日志。
func TestMQIdlePollDoesNotAcquireRedisLocks(t *testing.T) {
	mr := miniredis.RunT(t)
	rds, err := zeroredis.NewRedis(zeroredis.RedisConf{
		Host: mr.Addr(), Type: zeroredis.NodeType,
	}, zeroredis.WithHook(slowMQLockHook{}))
	require.NoError(t, err)
	pkgredis.SetRedis(rds)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	broker, err := NewRedisStreamBroker(Config{Driver: DriverRedis, DelayPollInterval: time.Hour})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, broker.Close(context.Background())) })
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.AutoMigrate(&OutboxRecord{}))
	require.NoError(t, ExecuteInTx(t.Context(), db, "test.outbox", "later", nil))
	require.NoError(t, db.Model(&OutboxRecord{}).Where("topic = ?", "test.outbox").
		Update("next_retry_at", time.Now().UTC().Add(time.Hour)).Error)
	_, err = mr.ZAdd(RedisDelayedZSetKey, float64(time.Now().Add(time.Hour).UnixMilli()), "future-message")
	require.NoError(t, err)

	previous := logx.Reset()
	t.Cleanup(func() { logx.SetWriter(previous) })
	var output bytes.Buffer
	logx.SetWriter(logx.NewWriter(&output))
	relay := NewOutboxRelay(db, broker, OutboxRelayOptions{LockKey: systemRelayLockKey, BatchSize: 2})

	t.Run("delayed queue", func(t *testing.T) {
		broker.delaySched.drainRedisDue(time.Now().UTC())
		if strings.Contains(output.String(), "slowcall on executing: set "+RedisDelayedLockKey) {
			t.Error("延迟队列没有到期消息，仍然产生了 Redis 加锁慢日志")
		}
	})
	t.Run("outbox relay", func(t *testing.T) {
		sent, err := relay.ProcessPendingOnce(t.Context())
		require.NoError(t, err)
		require.Zero(t, sent)
		if strings.Contains(output.String(), "slowcall on executing: set "+systemRelayLockKey) {
			t.Error("事务发件箱没有到期消息，仍然产生了 Redis 加锁慢日志")
		}
	})
	t.Run("due outbox batch uses the lock", func(t *testing.T) {
		require.NoError(t, db.Model(&OutboxRecord{}).Where("topic = ?", "test.outbox").
			Update("next_retry_at", time.Now().UTC().Add(-time.Second)).Error)
		otherTenant := tenant.WithTenant(t.Context(), "100001")
		require.NoError(t, ExecuteInTx(otherTenant, db, "test.outbox", "now", nil))
		require.NoError(t, mr.Set(systemRelayLockKey, "other-relay"))
		sent, err := relay.ProcessPendingOnce(t.Context())
		require.NoError(t, err)
		require.Zero(t, sent)
		mr.Del(systemRelayLockKey)

		sent, err = relay.ProcessPendingOnce(t.Context())
		require.NoError(t, err)
		require.Equal(t, 2, sent)
		sent, err = relay.ProcessPendingOnce(t.Context())
		require.NoError(t, err)
		require.Zero(t, sent)
	})
}

// TestRedisStreamBrokerFallbackDoesNotPollRedis 验证内存回退队列不扫描同一个 Redis 延迟队列。
func TestRedisStreamBrokerFallbackDoesNotPollRedis(t *testing.T) {
	mr := miniredis.RunT(t)
	_, err := pkgredis.InitRedis(pkgredis.Config{Host: mr.Addr()})
	require.NoError(t, err)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })
	broker, err := NewRedisStreamBroker(Config{Driver: DriverRedis, DelayPollInterval: time.Hour})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, broker.Close(context.Background())) })
	before := mr.CommandCount()
	broker.fallback.delaySched.drainRedisDue(time.Now().UTC())
	require.Equal(t, before, mr.CommandCount(), "内存回退队列应由外层 Broker 负责 Redis 扫描")
}
