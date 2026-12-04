// Package server 验证用户维护唯一性、规范化和软删除复用规则。
package server

import (
	"testing"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"github.com/stretchr/testify/require"
)

// TestUserUnique_Maintenance 验证新增、编辑、本人资料不能占用同租户标识。
func TestUserUnique_Maintenance(t *testing.T) {
	s, db, ctx := securityServer(t)
	s.svcCtx.Config.LegacyUserIdentity = true
	admin := jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: "100001", UserID: 1, RoleID: "10", RoleName: "administrator"})
	require.NoError(t, db.WithContext(ctx).Create(&model.User{ID: 3, Account: "unique.user", Email: "taken@example.test", Name: "Taken", Status: 1}).Error)
	_, err := s.SaveUser(admin, &systemv1.SaveUserRequest{Account: "new.user", Name: "New", Email: " TAKEN@example.test ", RoleId: "20"})
	require.ErrorContains(t, err, "邮箱已被使用")
	_, err = s.SaveUser(admin, &systemv1.SaveUserRequest{Id: 3, Account: " ADMIN ", Name: "Taken", Email: "taken@example.test", RoleId: "20"})
	require.ErrorContains(t, err, "账号已被使用")
	_, err = s.UpdateUserInfo(ctx, &systemv1.UpdateUserInfoRequest{Name: "Staff", Email: "taken@example.test"})
	require.ErrorContains(t, err, "邮箱已被使用")
	require.NoError(t, s.validateUserUniqueness(ctx, 3, "unique.user", "taken@example.test"))
	foreign := tenant.WithTenant(t.Context(), "100002")
	require.NoError(t, s.validateUserUniqueness(foreign, 0, "unique.user", "taken@example.test"))
	require.NoError(t, db.WithContext(ctx).Model(&model.User{}).Where("id = ?", 3).UpdateColumn("is_deleted", 1).Error)
	require.NoError(t, s.validateUserUniqueness(ctx, 0, "unique.user", "taken@example.test"))
}

// TestUserEmailAccountMaintenance 验证后台创建派生邮箱账号，资料编辑无法绕过验证变更身份。
func TestUserEmailAccountMaintenance(t *testing.T) {
	s, db, ctx := securityServer(t)
	admin := jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: "100001", UserID: 1, RoleID: "10", RoleName: "administrator"})
	_, err := s.SaveUser(admin, &systemv1.SaveUserRequest{Account: "legacy", Name: "New", RoleId: "20"})
	require.ErrorContains(t, err, "邮箱不能为空")
	created, err := s.SaveUser(admin, &systemv1.SaveUserRequest{Account: "ignored", Name: "New", Email: " NEW@Example.Test ", RoleId: "20"})
	require.NoError(t, err)
	var user model.User
	require.NoError(t, db.WithContext(ctx).First(&user, created.Id).Error)
	require.Equal(t, "new@example.test", user.Account)
	require.Equal(t, user.Account, user.Email)
	_, err = s.SaveUser(admin, &systemv1.SaveUserRequest{Id: created.Id, Name: "New", Email: "unverified@example.test", RoleId: "20"})
	require.ErrorContains(t, err, "验证流程")
	_, err = s.UpdateUserInfo(ctx, &systemv1.UpdateUserInfoRequest{Name: "Staff", Email: "unverified@example.test"})
	require.ErrorContains(t, err, "验证流程")
	_, err = s.SaveUser(admin, &systemv1.SaveUserRequest{Id: created.Id, Name: "Renamed", RoleId: "20"})
	require.NoError(t, err)
	require.NoError(t, db.WithContext(ctx).First(&user, created.Id).Error)
	require.Equal(t, "Renamed", user.Name)
	require.Equal(t, "new@example.test", user.Email)
}
