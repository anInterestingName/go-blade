package logic

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/auth/internal/config"
	"github.com/go-blade/services/auth/internal/model"
	"github.com/go-blade/services/auth/internal/svc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func openEmailFlowCleanupSQLiteDB(t *testing.T) *gorm.DB {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "auth_email_flow_cleanup.db")
	db, err := gorm.Open(sqlite.Open(dbPath), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.AutoMigrate(&model.EmailFlow{}, &model.EmailRecovery{}))
	return db
}

func seedEmailFlowCleanupFixture(t *testing.T, db *gorm.DB, now time.Time) {
	t.Helper()
	nowUnix := now.Unix()
	crossDB := db.WithContext(tenant.WithCrossTenant(context.Background()))

	makeFlow := func(key, tenantID string, expiresAt int64) model.EmailFlow {
		return model.EmailFlow{
			Key:            key,
			Slot:           "slot-" + key,
			TenantID:       tenantID,
			UserID:         snowflake.ID(1001),
			Purpose:        "login",
			Email:          "user@example.com",
			Revision:       1,
			PasswordDigest: "pwd-digest",
			Challenge:      "",
			Digest:         "code-digest",
			ExpiresAt:      expiresAt,
			Attempts:       0,
		}
	}

	var flows []model.EmailFlow
	// 6 条已超过 1 小时宽限期的过期记录（跨两个租户）
	for i := 0; i < 6; i++ {
		tid := "000000"
		if i%2 == 1 {
			tid = "100002"
		}
		flows = append(flows, makeFlow(fmt.Sprintf("exp-%02d", i), tid, nowUnix-7200-int64(i*60)))
	}
	// 1 条刚好压在 cutoff（now - 3600）边界的过期记录
	flows = append(flows, makeFlow("exp-edge", "000000", nowUnix-3600))
	// 2 条已过期但仍在 1 小时宽限期内的记录（必须保留）
	for i := 0; i < 2; i++ {
		flows = append(flows, makeFlow(fmt.Sprintf("grace-%02d", i), "000000", nowUnix-1800+int64(i*60)))
	}
	// 3 条未过期的活跃认证事务（必须保留）
	for i := 0; i < 3; i++ {
		flows = append(flows, makeFlow(fmt.Sprintf("live-%02d", i), "100002", nowUnix+300+int64(i*60)))
	}
	require.NoError(t, crossDB.Create(&flows).Error)

	// 写入 3 条早已过期的不可变恢复审计记录（blade_auth_email_recovery），清理器绝不可触碰！
	recoveries := []model.EmailRecovery{
		{ID: 9001, TenantID: "000000", UserID: 1001, ActorID: 1, Revision: 1, Reference: "INC-001", CreatedAt: nowUnix - 90000, ExpiresAt: nowUnix - 89100},
		{ID: 9002, TenantID: "100002", UserID: 1002, ActorID: 0, Revision: 2, Reference: "INC-002", CreatedAt: nowUnix - 50000, ExpiresAt: nowUnix - 49100},
		{ID: 9003, TenantID: "000000", UserID: 1003, ActorID: 2, Revision: 1, Reference: "INC-003", CreatedAt: nowUnix - 100, ExpiresAt: nowUnix + 800},
	}
	require.NoError(t, crossDB.Create(&recoveries).Error)
}

func TestEmailFlowCleaner_DeletesOnlyExpiredBeyondGraceAndNeverTouchesRecovery(t *testing.T) {
	db := openEmailFlowCleanupSQLiteDB(t)
	now := time.Unix(1_800_000_000, 0).UTC()
	seedEmailFlowCleanupFixture(t, db, now)

	svcCtx := &svc.ServiceContext{
		DB:           db,
		SessionClock: func() time.Time { return now },
		Config:       config.Config{},
	}

	cleaner := NewEmailFlowCleaner(svcCtx)
	// 即使绑定单个租户上下文，清理器也应跨租户清理全部过期 EmailFlow
	res, err := cleaner.RunOnce(tenant.WithTenant(context.Background(), "000000"))
	require.NoError(t, err)
	assert.Equal(t, int64(7), res.Deleted, "应精确删除 6 条超宽限期 + 1 条边界过期记录")
	assert.Equal(t, 1, res.Batches)
	assert.False(t, res.Truncated)

	var remainingKeys []string
	require.NoError(t, db.WithContext(tenant.WithCrossTenant(context.Background())).
		Table((model.EmailFlow{}).TableName()).Order("key ASC").Pluck("key", &remainingKeys).Error)
	assert.Equal(t, []string{"grace-00", "grace-01", "live-00", "live-01", "live-02"}, remainingKeys)

	// 安全不变式：blade_auth_email_recovery 不可变审计表必须 100% 完整保留
	var recoveryCount int64
	require.NoError(t, db.WithContext(tenant.WithCrossTenant(context.Background())).
		Table((model.EmailRecovery{}).TableName()).Count(&recoveryCount).Error)
	assert.Equal(t, int64(3), recoveryCount, "严禁触碰不可变审计表 blade_auth_email_recovery")
}

func TestEmailFlowCleaner_MaxBatchesTruncationAndDisabled(t *testing.T) {
	db := openEmailFlowCleanupSQLiteDB(t)
	now := time.Unix(1_800_000_000, 0).UTC()
	seedEmailFlowCleanupFixture(t, db, now)

	// 1. 关闭开关时不删除任何数据
	disabled := false
	svcDisabled := &svc.ServiceContext{
		DB:           db,
		SessionClock: func() time.Time { return now },
		Config: config.Config{
			Auth: config.AuthConfig{
				EmailFlowCleanup: config.EmailFlowCleanupConfig{Enabled: &disabled},
			},
		},
	}
	resDisabled, err := NewEmailFlowCleaner(svcDisabled).RunOnce(context.Background())
	require.NoError(t, err)
	assert.Zero(t, resDisabled.Deleted)

	// 2. 开启后验证 BatchSize=2、MaxBatchesPerRun=2 截断与下一轮续清
	svcBatched := &svc.ServiceContext{
		DB:           db,
		SessionClock: func() time.Time { return now },
		Config: config.Config{
			Auth: config.AuthConfig{
				EmailFlowCleanup: config.EmailFlowCleanupConfig{
					BatchSize:        2,
					MaxBatchesPerRun: 2,
				},
			},
		},
	}
	cleaner := NewEmailFlowCleaner(svcBatched)

	res1, err := cleaner.RunOnce(context.Background())
	require.NoError(t, err)
	assert.Equal(t, int64(4), res1.Deleted)
	assert.Equal(t, 2, res1.Batches)
	assert.True(t, res1.Truncated)

	res2, err := cleaner.RunOnce(context.Background())
	require.NoError(t, err)
	assert.Equal(t, int64(3), res2.Deleted)
	assert.Equal(t, 2, res2.Batches)
	assert.False(t, res2.Truncated)

	var recoveryCount int64
	require.NoError(t, db.WithContext(tenant.WithCrossTenant(context.Background())).
		Table((model.EmailRecovery{}).TableName()).Count(&recoveryCount).Error)
	assert.Equal(t, int64(3), recoveryCount)
}
