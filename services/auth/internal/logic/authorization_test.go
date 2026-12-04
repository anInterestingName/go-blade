// Package logic 验证认证令牌与当前账号授权保持一致。
package logic

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/auth/internal/model"
	"github.com/go-blade/services/auth/internal/svc"
	"github.com/go-blade/services/auth/internal/types"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// TestRefreshToken_ReloadsRolesAndRejectsFrozenUser 验证刷新不沿用旧角色且拒绝冻结账号。
func TestRefreshToken_ReloadsRolesAndRejectsFrozenUser(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "auth.db")), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.AutoMigrate(&model.User{}, &model.Role{}))
	ctx := tenant.WithTenant(t.Context(), "100001")
	require.NoError(t, db.WithContext(ctx).Create(&model.Role{ID: 20, RoleName: "员工", RoleAlias: "staff"}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&model.User{ID: 2, Account: "admin", RoleID: "20", DeptID: 100, Status: 1}).Error)
	handler, err := jwt.NewJWTHandler("refresh-authorization-test-secret", time.Hour, 2*time.Hour, "blade")
	require.NoError(t, err)
	svcCtx := &svc.ServiceContext{DB: db, JWTHandler: handler}
	tokens, err := handler.GenerateTokenCtx(ctx, jwt.TokenPayload{TenantID: "100001", UserID: 2, RoleID: "10", RoleName: "administrator", DeptID: 999})
	require.NoError(t, err)
	logic := NewRefreshTokenLogic(ctx, svcCtx)
	refreshed, err := logic.RefreshToken(&types.RefreshTokenReq{RefreshToken: tokens.RefreshToken})
	require.NoError(t, err)
	claims, err := handler.ParseTokenCtx(ctx, refreshed.AccessToken)
	require.NoError(t, err)
	require.Equal(t, "staff", claims.RoleName)
	require.Equal(t, "20", claims.RoleID)
	require.EqualValues(t, 100, claims.DeptID)
	_, err = logic.RefreshToken(&types.RefreshTokenReq{RefreshToken: tokens.RefreshToken})
	require.Error(t, err, "原刷新令牌仍必须单次消费")
	require.NoError(t, db.WithContext(ctx).Model(&model.User{}).Where("id = 2").Update("status", 2).Error)
	_, err = logic.RefreshToken(&types.RefreshTokenReq{RefreshToken: refreshed.RefreshToken})
	require.Error(t, err, "冻结用户不能通过刷新恢复登录态")
}

// TestRoleResolution_AdminAccountDoesNotGrantAdministrator 验证账号名称不赋予管理员身份。
func TestRoleResolution_AdminAccountDoesNotGrantAdministrator(t *testing.T) {
	role, err := NewTokenLogic(t.Context(), &svc.ServiceContext{}).resolveRoleName(t.Context(), model.User{Account: "admin"})
	require.NoError(t, err)
	require.NotEqual(t, "administrator", role)
}
