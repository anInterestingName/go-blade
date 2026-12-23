package logic

import (
	"context"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/desk/internal/config"
	"github.com/go-blade/services/desk/internal/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

func TestDeskRiverQueues_FourIsolationLanes(t *testing.T) {
	queues := DeskRiverQueues(config.RiverConfig{})
	assert.Len(t, queues, 4)
	assert.Equal(t, 8, queues["notif_realtime"].MaxWorkers)
	assert.Equal(t, 4, queues["notif_email"].MaxWorkers)
	assert.Equal(t, 4, queues["notif_webhook"].MaxWorkers)
	assert.Equal(t, 2, queues["default"].MaxWorkers)
}

func TestNotifRetentionCleaner_RespectsRetentionWindows(t *testing.T) {
	db, err := gorm.Open(sqlite.Open("file:"+t.Name()+"?mode=memory&cache=shared"), &gorm.Config{
		Logger: gormlogger.Default.LogMode(gormlogger.Silent),
	})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.Use(database.NewAuditPlugin()))
	require.NoError(t, db.AutoMigrate(&model.NotifDelivery{}, &model.NotifEventRecord{}, &model.NotifDigestBucket{}))

	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	ctx := database.WithSkipAudit(tenant.WithCrossTenant(context.Background()))

	makeDelivery := func(status string, ageDays int) snowflake.ID {
		id := snowflake.NextID()
		ts := now.Add(-time.Duration(ageDays) * 24 * time.Hour)
		require.NoError(t, db.WithContext(ctx).Create(&model.NotifDelivery{
			ID:             id,
			EventRecordID:  snowflake.NextID(),
			EventCode:      "commerce.refund.result",
			Channel:        "EMAIL",
			TargetID:       1,
			DeliveryStatus: status,
			TenantID:       "100001",
			CreateTime:     ts,
			UpdateTime:     ts,
			Status:         1,
			IsDeleted:      0,
		}).Error)
		return id
	}
	makeEvent := func(state string, ageDays int) snowflake.ID {
		id := snowflake.NextID()
		ts := now.Add(-time.Duration(ageDays) * 24 * time.Hour)
		require.NoError(t, db.WithContext(ctx).Create(&model.NotifEventRecord{
			ID:             id,
			IdempotencyKey: id.String(),
			EventCode:      "commerce.refund.result",
			DispatchState:  state,
			TenantID:       "100001",
			CreateTime:     ts,
			UpdateTime:     ts,
			Status:         1,
			IsDeleted:      0,
		}).Error)
		return id
	}

	sentOld := makeDelivery(model.NotifDeliverySent, 31)
	suppressedOld := makeDelivery(model.NotifDeliverySuppressed, 35)
	sentFresh := makeDelivery(model.NotifDeliverySent, 10)
	dlKeep := makeDelivery(model.NotifDeliveryDeadLetter, 60)
	dlOld := makeDelivery(model.NotifDeliveryDeadLetter, 95)
	pendingOld := makeDelivery(model.NotifDeliveryPending, 120)

	evOld := makeEvent(model.NotifDispatchDispatched, 35)
	evFresh := makeEvent(model.NotifDispatchDispatched, 5)
	evAcceptedOld := makeEvent(model.NotifDispatchAccepted, 60)

	makeDigest := func(state string, ageDays int) snowflake.ID {
		id := snowflake.NextID()
		ts := now.Add(-time.Duration(ageDays) * 24 * time.Hour)
		require.NoError(t, db.WithContext(ctx).Create(&model.NotifDigestBucket{
			ID:          id,
			BucketKey:   id.String(),
			Channel:     "EMAIL",
			TargetType:  "USER",
			TargetID:    1,
			EventCode:   "commerce.refund.pending",
			DigestMode:  model.NotifEmailDigest5M,
			WindowEndAt: ts,
			BucketState: state,
			TenantID:    "100001",
			CreateTime:  ts,
			UpdateTime:  ts,
			Status:      1,
			IsDeleted:   0,
		}).Error)
		return id
	}
	digSentOld := makeDigest(model.DigestStateSent, 31)
	digFailOld := makeDigest(model.DigestStateFailed, 45)
	digSentFresh := makeDigest(model.DigestStateSent, 5)
	digCollectOld := makeDigest(model.DigestStateCollecting, 60)

	enabled := true
	cleaner := NewNotifRetentionCleaner(db, config.NotifRetentionCleanupConfig{
		Enabled:                 &enabled,
		SentRetentionDays:       30,
		DeadLetterRetentionDays: 90,
		EventRetentionDays:      30,
	}, func() time.Time { return now })

	res, err := cleaner.RunOnce(context.Background())
	require.NoError(t, err)
	assert.False(t, res.Skipped)
	assert.Equal(t, int64(6), res.Deleted) // sentOld + suppressedOld + dlOld + evOld + digSentOld + digFailOld

	var leftDigests []int64
	require.NoError(t, db.WithContext(ctx).Model(&model.NotifDigestBucket{}).Pluck("id", &leftDigests).Error)
	assert.ElementsMatch(t, []int64{digSentFresh.Int64(), digCollectOld.Int64()}, leftDigests)
	assert.NotContains(t, leftDigests, digSentOld.Int64())
	assert.NotContains(t, leftDigests, digFailOld.Int64())

	var leftDeliveries []int64
	require.NoError(t, db.WithContext(ctx).Model(&model.NotifDelivery{}).Pluck("id", &leftDeliveries).Error)
	assert.ElementsMatch(t, []int64{sentFresh.Int64(), dlKeep.Int64(), pendingOld.Int64()}, leftDeliveries)
	assert.NotContains(t, leftDeliveries, sentOld.Int64())
	assert.NotContains(t, leftDeliveries, suppressedOld.Int64())
	assert.NotContains(t, leftDeliveries, dlOld.Int64())

	var leftEvents []int64
	require.NoError(t, db.WithContext(ctx).Model(&model.NotifEventRecord{}).Pluck("id", &leftEvents).Error)
	assert.ElementsMatch(t, []int64{evFresh.Int64(), evAcceptedOld.Int64()}, leftEvents)
	assert.NotContains(t, leftEvents, evOld.Int64())
}
