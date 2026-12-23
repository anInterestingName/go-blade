package server

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/api/events"
	deskv1 "github.com/go-blade/api/proto/desk/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/desk/internal/config"
	"github.com/go-blade/services/desk/internal/model"
	"github.com/go-blade/services/desk/internal/svc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

// pgNamedSQLiteDialector 包装 SQLite Dialector 以在单测中模拟 PostgreSQL 方言名称并真实执行 ON CONFLICT ... RETURNING SQL。
type pgNamedSQLiteDialector struct {
	gorm.Dialector
}

func (d pgNamedSQLiteDialector) Name() string {
	return database.DriverPostgres
}

func TestBuildInboxBatchInsertPostgresSQL_ShapeAndArgs(t *testing.T) {
	sqlEmpty, argsEmpty := buildInboxBatchInsertPostgresSQL(nil)
	assert.Empty(t, sqlEmpty)
	assert.Nil(t, argsEmpty)

	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	items := []model.InboxItem{
		{
			ID:              snowflake.ID(1001),
			RecipientUserID: snowflake.ID(2001),
			EventType:       model.InboxEventPaymentRefundPending,
			BizType:         model.InboxBizTypePaymentRefund,
			BizID:           snowflake.ID(3001),
			Title:           "t1",
			Summary:         "s1",
			ActionURL:       "/u1",
			ActionStatus:    model.InboxActionStatusOpen,
			ChannelMask:     model.InboxChannelMaskInbox,
			TenantID:        "100001",
			CreateTime:      now,
			UpdateTime:      now,
			Status:          1,
			IsDeleted:       0,
		},
		{
			ID:              snowflake.ID(1002),
			RecipientUserID: snowflake.ID(2002),
			EventType:       model.InboxEventPaymentRefundPending,
			BizType:         model.InboxBizTypePaymentRefund,
			BizID:           snowflake.ID(3001),
			Title:           "t1",
			Summary:         "s1",
			ActionURL:       "/u1",
			ActionStatus:    model.InboxActionStatusOpen,
			ChannelMask:     model.InboxChannelMaskInbox,
			TenantID:        "100001",
			CreateTime:      now,
			UpdateTime:      now,
			Status:          1,
			IsDeleted:       0,
		},
	}

	sqlStmt, args := buildInboxBatchInsertPostgresSQL(items)
	assert.True(t, strings.HasPrefix(sqlStmt, "INSERT INTO blade_desk_inbox ("))
	assert.Contains(t, sqlStmt, "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?), (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")
	assert.Contains(t, sqlStmt, "ON CONFLICT (tenant_id, recipient_user_id, event_type, biz_type, biz_id) DO NOTHING")
	assert.True(t, strings.HasSuffix(sqlStmt, "RETURNING id, recipient_user_id, sync_seq"))
	require.Len(t, args, 44)
	assert.Equal(t, int64(1001), args[0])
	assert.Equal(t, int64(2001), args[1])
	assert.Equal(t, int64(1002), args[22])
	assert.Equal(t, int64(2002), args[23])
}

func TestSendTargetedNotification_PostgresBatchReturningAndSQLiteFallback(t *testing.T) {
	for _, tc := range []struct {
		name       string
		usePGAlias bool
	}{
		{name: "postgres_batch_on_conflict_returning", usePGAlias: true},
		{name: "sqlite_fallback", usePGAlias: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var dialector gorm.Dialector = sqlite.Open(":memory:")
			if tc.usePGAlias {
				dialector = pgNamedSQLiteDialector{Dialector: dialector}
			}
			db, err := gorm.Open(dialector, &gorm.Config{
				Logger: gormlogger.Default.LogMode(gormlogger.Silent),
			})
			require.NoError(t, err)
			require.NoError(t, db.Use(tenant.NewTenantPlugin()))
			require.NoError(t, db.Use(database.NewAuditPlugin()))
			require.NoError(t, db.AutoMigrate(&model.InboxItem{}, &model.NotificationPreference{}, &mq.OutboxRecord{}))
			sqlDB, err := db.DB()
			require.NoError(t, err)
			t.Cleanup(func() { _ = sqlDB.Close() })

			svcCtx := svc.NewServiceContext(config.Config{})
			svcCtx.DB = db
			svcCtx.StopOutboxRelay()
			srv := NewDeskServer(svcCtx)
			if tc.usePGAlias {
				srv.syncSeqFn = func(_ *gorm.DB, count int) ([]int64, error) {
					seqs := make([]int64, count)
					for i := range seqs {
						seqs[i] = localInboxSyncSeq.Add(1)
					}
					return seqs, nil
				}
			}

			pushedCh := make(chan events.InboxPushedEvent, 8)
			require.NoError(t, svcCtx.MQBroker.Subscribe(events.TopicInboxPushed, func(_ context.Context, msg mq.Message) error {
				var ev events.InboxPushedEvent
				if err := msg.DecodeJSON(&ev); err == nil {
					pushedCh <- ev
				}
				return nil
			}, mq.WithBroadcast()))

			ctx := tenant.WithTenant(context.Background(), "100001")
			bizID := snowflake.NextID().Int64()

			// 首轮发送：2001, 2002 均成功写入
			resp1, err := srv.SendTargetedNotification(ctx, &deskv1.SendTargetedNotificationRequest{
				TenantId:         "100001",
				RecipientUserIds: []int64{2001, 2002},
				EventType:        model.InboxEventPaymentRefundPending,
				BizType:          model.InboxBizTypePaymentRefund,
				BizId:            bizID,
				Title:            "退款待审核",
				ActionStatus:     model.InboxActionStatusOpen,
			})
			require.NoError(t, err)
			assert.Equal(t, int32(2), resp1.DeliveredCount)
			assert.ElementsMatch(t, []int64{2001, 2002}, resp1.DeliveredUserIds)

			// 幂等重放 + 新增接收人 2003：仅返回 2003 且 Outbox 仅推 2003
			resp2, err := srv.SendTargetedNotification(ctx, &deskv1.SendTargetedNotificationRequest{
				TenantId:         "100001",
				RecipientUserIds: []int64{2001, 2002, 2003},
				EventType:        model.InboxEventPaymentRefundPending,
				BizType:          model.InboxBizTypePaymentRefund,
				BizId:            bizID,
				Title:            "退款待审核",
				ActionStatus:     model.InboxActionStatusOpen,
			})
			require.NoError(t, err)
			assert.Equal(t, int32(1), resp2.DeliveredCount)
			assert.Equal(t, []int64{2003}, resp2.DeliveredUserIds)

			// 全部冲突：返回 0，不写 Outbox
			var outboxBefore int64
			require.NoError(t, db.Table(mq.OutboxRecord{}.TableName()).Count(&outboxBefore).Error)
			resp3, err := srv.SendTargetedNotification(ctx, &deskv1.SendTargetedNotificationRequest{
				TenantId:         "100001",
				RecipientUserIds: []int64{2001, 2002, 2003},
				EventType:        model.InboxEventPaymentRefundPending,
				BizType:          model.InboxBizTypePaymentRefund,
				BizId:            bizID,
				Title:            "退款待审核",
				ActionStatus:     model.InboxActionStatusOpen,
			})
			require.NoError(t, err)
			assert.Equal(t, int32(0), resp3.DeliveredCount)
			assert.Empty(t, resp3.DeliveredUserIds)

			var outboxAfter int64
			require.NoError(t, db.Table(mq.OutboxRecord{}.TableName()).Count(&outboxAfter).Error)
			assert.Equal(t, outboxBefore, outboxAfter)
		})
	}
}
