package server

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/api/events"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"github.com/go-blade/services/system/internal/svc"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/bcrypt"
	"gorm.io/gorm"
)

func TestSaveUser_EmitsUserDisabledActionOnDisable(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "user_disabled_ev.db")), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.Use(database.NewDataScopePlugin()))
	require.NoError(t, db.AutoMigrate(&model.Tenant{}, &model.Dept{}, &model.Role{}, &model.Menu{}, &model.RoleMenu{}, &model.User{}))

	broker := mq.NewMemoryBroker(mq.Config{Driver: mq.DriverMemory, ServiceName: "sys-disable-ev-test"})
	t.Cleanup(func() { _ = broker.Close(context.Background()) })

	evCh := make(chan events.RBACChangedEvent, 4)
	require.NoError(t, broker.Subscribe(events.TopicRBACChanged, func(_ context.Context, msg mq.Message) error {
		var ev events.RBACChangedEvent
		if dErr := msg.DecodeJSON(&ev); dErr == nil {
			evCh <- ev
		}
		return nil
	}, mq.WithBroadcast()))

	ctx := tenant.WithTenant(t.Context(), "100001")
	require.NoError(t, db.Create(&model.Tenant{ID: 1, TenantID: "100001", TenantName: "租户A", Status: 1}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&model.Dept{ID: 10, DeptName: "总部", Status: 1}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&model.Role{ID: 100, RoleName: "超管", RoleAlias: "administrator", Status: 1}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&model.Role{ID: 101, RoleName: "成员", RoleAlias: "member", Status: 1}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&model.User{
		ID:       snowflake.ID(1000),
		Account:  "admin_a",
		Name:     "管理员",
		RoleID:   "100",
		DeptID:   10,
		Status:   1,
		TenantID: "100001",
	}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&model.User{
		ID:       snowflake.ID(2000),
		Account:  "member_a",
		Name:     "普通成员",
		Email:    "member@example.com",
		RoleID:   "101",
		DeptID:   10,
		Status:   1,
		TenantID: "100001",
	}).Error)

	s := NewSystemServer(&svc.ServiceContext{DB: db, MQBroker: broker})
	adminCtx := jwt.WithClaims(ctx, &jwt.BladeClaims{
		TenantID: "100001",
		UserID:   1000,
		DeptID:   10,
		RoleID:   "100",
		RoleName: "administrator",
		Account:  "admin_a",
	})

	// 1. 普通编辑保持 status=1 -> Action="save_user"
	_, err = s.SaveUser(adminCtx, &systemv1.SaveUserRequest{
		Id:     2000,
		Name:   "普通成员改名",
		DeptId: 10,
		RoleId: "101",
		Status: 1,
	})
	require.NoError(t, err)
	select {
	case ev := <-evCh:
		require.Equal(t, "save_user", ev.Action)
		require.Equal(t, []int64{2000}, ev.UserIDs)
	case <-time.After(time.Second):
		t.Fatal("expected save_user event")
	}

	// 2. 停用用户（1 -> 2）-> Action="user_disabled"
	_, err = s.SaveUser(adminCtx, &systemv1.SaveUserRequest{
		Id:     2000,
		Name:   "普通成员改名",
		DeptId: 10,
		RoleId: "101",
		Status: 2,
	})
	require.NoError(t, err)
	select {
	case ev := <-evCh:
		require.Equal(t, "user_disabled", ev.Action)
		require.Equal(t, "100001", ev.TenantID)
		require.Equal(t, []int64{2000}, ev.UserIDs)
	case <-time.After(time.Second):
		t.Fatal("expected user_disabled event")
	}

	// 3. 自助修改密码 -> Action="password_changed"
	oldHash, err := bcrypt.GenerateFromPassword([]byte("OldPass123!"), bcrypt.MinCost)
	require.NoError(t, err)
	require.NoError(t, db.WithContext(ctx).Model(&model.User{}).Where("id = ?", 1000).Update("password", string(oldHash)).Error)
	_, err = s.UpdatePassword(adminCtx, &systemv1.UpdatePasswordRequest{
		UserId:      1000,
		OldPassword: "OldPass123!",
		NewPassword: "NewPass456!",
	})
	require.NoError(t, err)
	select {
	case ev := <-evCh:
		require.Equal(t, "password_changed", ev.Action)
		require.Equal(t, "100001", ev.TenantID)
		require.Equal(t, []int64{1000}, ev.UserIDs)
	case <-time.After(time.Second):
		t.Fatal("expected password_changed event on UpdatePassword")
	}
}
