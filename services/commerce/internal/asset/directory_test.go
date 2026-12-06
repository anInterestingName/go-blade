// Package asset 验证经营租户积分账户同步的空查询降噪与 River Worker 注册契约。
package asset

import (
	"context"
	"strings"
	"testing"

	"github.com/glebarez/sqlite"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/tenant"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

type stubUserDirectoryClient struct {
	users []*systemv1.CommerceUser
}

func (c *stubUserDirectoryClient) ListCommerceUsers(_ context.Context, req *systemv1.ListCommerceUsersRequest, _ ...grpc.CallOption) (*systemv1.ListCommerceUsersResponse, error) {
	out := &systemv1.ListCommerceUsersResponse{}
	for _, u := range c.users {
		if u.GetId() > req.GetAfterId() {
			out.Users = append(out.Users, u)
		}
	}
	return out, nil
}

// TestSyncUserAccounts_IdleSkipsTracingAndActiveWritePreservesTracing 验证无变化同步通过 SkipTracing 抑制空查询 Span，新增或变更部门仍保留写操作追踪。
func TestSyncUserAccounts_IdleSkipsTracingAndActiveWritePreservesTracing(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	prevProvider := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	defer func() {
		otel.SetTracerProvider(prevProvider)
		_ = provider.Shutdown(context.Background())
	}()

	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{
		Logger: gormlogger.Default.LogMode(gormlogger.Silent),
	})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })

	for _, plugin := range []gorm.Plugin{
		tenant.NewTenantPlugin(),
		database.NewAuditPlugin(),
		database.NewDataScopePlugin(),
		database.NewTracingPlugin(),
	} {
		require.NoError(t, db.Use(plugin))
	}

	require.NoError(t, db.Exec(`CREATE TABLE blade_commerce_asset_account (
		id INTEGER PRIMARY KEY,
		owner_id INTEGER NOT NULL,
		owner_dept_id INTEGER NOT NULL DEFAULT 0,
		asset_type TEXT NOT NULL,
		available INTEGER NOT NULL DEFAULT 0,
		lock_version INTEGER NOT NULL DEFAULT 0,
		state_revision INTEGER NOT NULL DEFAULT 1,
		tenant_id TEXT NOT NULL,
		create_user INTEGER NOT NULL DEFAULT 0,
		create_dept INTEGER NOT NULL DEFAULT 0,
		create_time DATETIME NOT NULL,
		update_user INTEGER NOT NULL DEFAULT 0,
		update_time DATETIME NOT NULL,
		status INTEGER NOT NULL DEFAULT 1,
		is_deleted INTEGER NOT NULL DEFAULT 0,
		UNIQUE (tenant_id, owner_id, asset_type)
	)`).Error)

	dir := &stubUserDirectoryClient{
		users: []*systemv1.CommerceUser{
			{Id: 101, DeptId: 10, Account: "u1", Name: "用户一", Status: 1},
		},
	}
	svc := Service{
		DB:     db,
		Tenant: "shop",
		Directory: UserDirectory{
			Client:         dir,
			BackgroundSync: true,
		},
	}

	// 1. 首次同步存在新用户：预检 SELECT 被 SkipTracing 降噪，实际写入 CREATE 必须保留 GORM Span。
	beforeCreate := len(recorder.Ended())
	require.NoError(t, svc.SyncUserAccounts(context.Background()))
	createdSpans := recorder.Ended()[beforeCreate:]
	var sawCreate, sawQuery bool
	for _, sp := range createdSpans {
		if strings.HasPrefix(sp.Name(), "gorm:create/") {
			sawCreate = true
		}
		if strings.HasPrefix(sp.Name(), "gorm:query/") {
			sawQuery = true
		}
	}
	require.True(t, sawCreate, "首次建账应保留 GORM Create Span")
	require.False(t, sawQuery, "预检存在性 SELECT 应经由 WithSkipTracing 降噪")

	// 2. 再次同步且用户无新增/无部门变化：必须产生 0 个新 GORM Span。
	beforeIdle := len(recorder.Ended())
	require.NoError(t, svc.SyncUserAccounts(context.Background()))
	require.Equal(t, beforeIdle, len(recorder.Ended()), "无变化周期同步不应产生空查询 Tracing Span")

	// 3. 未记账用户部门变化：应保留真实 UPDATE Span。
	dir.users[0].DeptId = 20
	beforeUpdate := len(recorder.Ended())
	require.NoError(t, svc.SyncUserAccounts(context.Background()))
	updatedSpans := recorder.Ended()[beforeUpdate:]
	var sawUpdate bool
	for _, sp := range updatedSpans {
		if strings.HasPrefix(sp.Name(), "gorm:update/") {
			sawUpdate = true
		}
	}
	require.True(t, sawUpdate, "部门变更同步应保留真实 GORM Update Span")
}

// TestUserAccountSyncRiverRegistrationGuards 验证作业 Kind 常量及缺少前提时安全跳过注册。
func TestUserAccountSyncRiverRegistrationGuards(t *testing.T) {
	require.Equal(t, "commerce_user_account_sync", (UserAccountSyncArgs{}).Kind())

	var empty Service
	require.False(t, empty.UserAccountSyncReady())
	require.NoError(t, empty.SyncUserAccounts(context.Background()))
	ok, err := empty.RegisterUserAccountSyncWorker(nil, 0)
	require.NoError(t, err)
	require.False(t, ok)

	disabled := Service{
		Tenant: "shop",
		Directory: UserDirectory{
			Client:         &stubUserDirectoryClient{},
			BackgroundSync: false,
		},
	}
	require.False(t, disabled.UserAccountSyncReady())
}
