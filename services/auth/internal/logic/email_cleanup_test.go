package logic

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/auth/internal/config"
	"github.com/go-blade/services/auth/internal/model"
	"github.com/go-blade/services/auth/internal/svc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

func openEmailTableCleanupTestDB(t *testing.T) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "auth_email_table_cleanup.db")), &gorm.Config{
		Logger: gormlogger.Default.LogMode(gormlogger.Silent),
	})
	require.NoError(t, err)
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.AutoMigrate(&model.EmailCode{}, &model.EmailRate{}, &model.EmailBinding{}, &model.EmailRecovery{}))
	return db
}

func TestEmailCodeCleaner_DeletesExpiredAndPreservesGraceAndActive(t *testing.T) {
	db := openEmailTableCleanupTestDB(t)
	now := time.Unix(1_800_000_000, 0).UTC()
	nowUnix := now.Unix()
	crossDB := db.WithContext(tenant.WithCrossTenant(context.Background()))

	var codes []model.EmailCode
	for i := 0; i < 4; i++ {
		tid := "000000"
		if i%2 == 1 {
			tid = "100002"
		}
		codes = append(codes, model.EmailCode{
			Key:             fmt.Sprintf("code-exp-%02d", i),
			TenantID:        tid,
			UserID:          snowflake.ID(100 + i),
			ProfileRevision: 1,
			Digest:          "digest",
			Nonce:           "nonce",
			ExpiresAt:       nowUnix - 7200 - int64(i*60),
		})
	}
	codes = append(codes,
		model.EmailCode{Key: "code-exp-edge", TenantID: "000000", UserID: 105, Digest: "d", Nonce: "n", ExpiresAt: nowUnix - 3600},
		model.EmailCode{Key: "code-grace-00", TenantID: "000000", UserID: 106, Digest: "d", Nonce: "n", ExpiresAt: nowUnix - 1800},
		model.EmailCode{Key: "code-live-00", TenantID: "100002", UserID: 107, Digest: "d", Nonce: "n", ExpiresAt: nowUnix + 300},
	)
	require.NoError(t, crossDB.Create(&codes).Error)
	require.NoError(t, crossDB.Create(&model.EmailBinding{ID: 5001, TenantID: "000000", UserID: 101, Email: "keep@example.test", ProfileRevision: 1}).Error)
	require.NoError(t, crossDB.Create(&model.EmailRecovery{ID: 6001, TenantID: "000000", UserID: 101, Revision: 1, Reference: "INC-1", CreatedAt: nowUnix - 90000, ExpiresAt: nowUnix - 80000}).Error)

	// 1. 关闭开关不执行清理
	disabled := false
	resOff, err := NewEmailCodeCleaner(&svc.ServiceContext{
		DB:           db,
		SessionClock: func() time.Time { return now },
		Config:       config.Config{Auth: config.AuthConfig{EmailCodeCleanup: config.EmailCodeCleanupConfig{Enabled: &disabled}}},
	}).RunOnce(context.Background())
	require.NoError(t, err)
	assert.True(t, resOff.Skipped)
	assert.Zero(t, resOff.Deleted)

	// 2. 分批与截断
	cleaner := NewEmailCodeCleaner(&svc.ServiceContext{
		DB:           db,
		SessionClock: func() time.Time { return now },
		Config: config.Config{
			Auth: config.AuthConfig{
				EmailCodeCleanup: config.EmailCodeCleanupConfig{
					BatchSize:        2,
					MaxBatchesPerRun: 2,
				},
			},
		},
	})

	res1, err := cleaner.RunOnce(tenant.WithTenant(context.Background(), "000000"))
	require.NoError(t, err)
	assert.Equal(t, int64(4), res1.Deleted)
	assert.Equal(t, 2, res1.Batches)
	assert.True(t, res1.Truncated)

	res2, err := cleaner.RunOnce(tenant.WithTenant(context.Background(), "000000"))
	require.NoError(t, err)
	assert.Equal(t, int64(1), res2.Deleted)
	assert.Equal(t, 1, res2.Batches)
	assert.False(t, res2.Truncated)

	var remaining []string
	require.NoError(t, crossDB.Table((model.EmailCode{}).TableName()).Order("key ASC").Pluck("key", &remaining).Error)
	assert.Equal(t, []string{"code-grace-00", "code-live-00"}, remaining)

	var bindingCount, recoveryCount int64
	require.NoError(t, crossDB.Table((model.EmailBinding{}).TableName()).Count(&bindingCount).Error)
	require.NoError(t, crossDB.Table((model.EmailRecovery{}).TableName()).Count(&recoveryCount).Error)
	assert.Equal(t, int64(1), bindingCount)
	assert.Equal(t, int64(1), recoveryCount)
}

func TestEmailRateCleaner_DeletesExpiredAndPreservesGraceAndActive(t *testing.T) {
	db := openEmailTableCleanupTestDB(t)
	now := time.Unix(1_800_000_000, 0).UTC()
	nowUnix := now.Unix()
	crossDB := db.WithContext(tenant.WithCrossTenant(context.Background()))

	var rates []model.EmailRate
	for i := 0; i < 4; i++ {
		tid := "000000"
		if i%2 == 1 {
			tid = "100002"
		}
		rates = append(rates, model.EmailRate{
			Key:       fmt.Sprintf("rate-exp-%02d", i),
			TenantID:  tid,
			Count:     1,
			ExpiresAt: nowUnix - 7200 - int64(i*60),
		})
	}
	rates = append(rates,
		model.EmailRate{Key: "rate-exp-edge", TenantID: "000000", Count: 1, ExpiresAt: nowUnix - 3600},
		model.EmailRate{Key: "rate-grace-00", TenantID: "000000", Count: 2, ExpiresAt: nowUnix - 1800},
		model.EmailRate{Key: "rate-live-00", TenantID: "100002", Count: 3, ExpiresAt: nowUnix + 300},
	)
	require.NoError(t, crossDB.Create(&rates).Error)

	disabled := false
	resOff, err := NewEmailRateCleaner(&svc.ServiceContext{
		DB:           db,
		SessionClock: func() time.Time { return now },
		Config:       config.Config{Auth: config.AuthConfig{EmailRateCleanup: config.EmailRateCleanupConfig{Enabled: &disabled}}},
	}).RunOnce(context.Background())
	require.NoError(t, err)
	assert.True(t, resOff.Skipped)
	assert.Zero(t, resOff.Deleted)

	cleaner := NewEmailRateCleaner(&svc.ServiceContext{
		DB:           db,
		SessionClock: func() time.Time { return now },
		Config: config.Config{
			Auth: config.AuthConfig{
				EmailRateCleanup: config.EmailRateCleanupConfig{
					BatchSize:        2,
					MaxBatchesPerRun: 2,
				},
			},
		},
	})

	res1, err := cleaner.RunOnce(tenant.WithTenant(context.Background(), "000000"))
	require.NoError(t, err)
	assert.Equal(t, int64(4), res1.Deleted)
	assert.Equal(t, 2, res1.Batches)
	assert.True(t, res1.Truncated)

	res2, err := cleaner.RunOnce(tenant.WithTenant(context.Background(), "000000"))
	require.NoError(t, err)
	assert.Equal(t, int64(1), res2.Deleted)
	assert.Equal(t, 1, res2.Batches)
	assert.False(t, res2.Truncated)

	var remaining []string
	require.NoError(t, crossDB.Table((model.EmailRate{}).TableName()).Order("key ASC").Pluck("key", &remaining).Error)
	assert.Equal(t, []string{"rate-grace-00", "rate-live-00"}, remaining)
}

func TestStartAuthBackgroundJobs_EmailCodeAndRateFallbackSwitches(t *testing.T) {
	require.Equal(t, "auth_email_code_cleanup", (EmailCodeCleanupArgs{}).Kind())
	require.Equal(t, "auth_email_rate_cleanup", (EmailRateCleanupArgs{}).Kind())

	db := openEmailTableCleanupTestDB(t)
	disabled := false
	enabled := true

	cfgCodeOnly := config.Config{
		Auth: config.AuthConfig{
			BrowserSessionCleanup: config.BrowserSessionCleanupConfig{Enabled: &disabled},
			EmailFlowCleanup:      config.EmailFlowCleanupConfig{Enabled: &disabled},
			EmailCodeCleanup:      config.EmailCodeCleanupConfig{Enabled: &enabled, IntervalSeconds: 3600},
			EmailRateCleanup:      config.EmailRateCleanupConfig{Enabled: &disabled},
		},
	}
	require.True(t, HasEnabledAuthBackgroundJobs(cfgCodeOnly))
	lc1 := lifecycle.NewManager(5 * time.Second)
	bg1, err := StartAuthBackgroundJobs(context.Background(), &svc.ServiceContext{DB: db, Config: cfgCodeOnly}, nil, lc1)
	require.NoError(t, err)
	require.NotNil(t, bg1.Fallback)
	stop1, cancel1 := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel1()
	require.NoError(t, lc1.Shutdown(stop1))

	cfgRateOnly := config.Config{
		Auth: config.AuthConfig{
			BrowserSessionCleanup: config.BrowserSessionCleanupConfig{Enabled: &disabled},
			EmailFlowCleanup:      config.EmailFlowCleanupConfig{Enabled: &disabled},
			EmailCodeCleanup:      config.EmailCodeCleanupConfig{Enabled: &disabled},
			EmailRateCleanup:      config.EmailRateCleanupConfig{Enabled: &enabled, IntervalSeconds: 3600},
		},
	}
	require.True(t, HasEnabledAuthBackgroundJobs(cfgRateOnly))
	lc2 := lifecycle.NewManager(5 * time.Second)
	bg2, err := StartAuthBackgroundJobs(context.Background(), &svc.ServiceContext{DB: db, Config: cfgRateOnly}, nil, lc2)
	require.NoError(t, err)
	require.NotNil(t, bg2.Fallback)
	stop2, cancel2 := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel2()
	require.NoError(t, lc2.Shutdown(stop2))
}
