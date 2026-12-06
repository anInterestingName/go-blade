// Package server 验证报表数据集的真实租户和DataScope过滤。
package server

import (
	"context"
	"testing"
	"time"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

// TestMonthlyReportUsesCurrentDataScope 验证报表数据不能越过部门或租户，撤权下一次生效。
func TestMonthlyReportUsesCurrentDataScope(t *testing.T) {
	s, db, ctx := securityServer(t)
	verifyMonthlyReportDataScope(t, s, db, ctx)
}

func verifyMonthlyReportDataScope(t *testing.T, s *SystemServer, db *gorm.DB, ctx context.Context) {
	t.Helper()
	require.NoError(t, db.WithContext(ctx).Create(&model.Menu{ID: 9901, Name: "预览月报", Category: 2, Action: "report:preview"}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&model.RoleMenu{ID: 9902, RoleID: 20, MenuID: 9901}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&model.Dept{ID: 100, DeptName: "本部门"}).Error)
	when := time.Date(2026, 11, 5, 0, 0, 0, 0, time.UTC)
	require.NoError(t, db.WithContext(ctx).Create(&[]model.User{{ID: 3, Account: "outside", DeptID: 200, Status: 1, CreateTime: when}, {ID: 4, Account: "inside", DeptID: 100, Status: 2, CreateTime: when}}).Error)
	require.NoError(t, db.WithContext(database.WithSkipAudit(ctx)).Model(&model.User{}).Where("id IN ?", []int64{1, 2}).UpdateColumn("create_time", when).Error)
	require.NoError(t, db.WithContext(tenant.WithTenant(ctx, "100002")).Create(&model.User{ID: 5, Account: "other-tenant", DeptID: 100, Status: 1, CreateTime: when}).Error)
	out, err := s.GetDepartmentMonthlyReport(ctx, &systemv1.DepartmentMonthlyReportRequest{Month: "2026-11"})
	require.NoError(t, err)
	require.Len(t, out.Rows, 1)
	require.Equal(t, "本部门", out.Rows[0].DeptName)
	require.EqualValues(t, 2, out.Rows[0].TotalUsers)
	require.EqualValues(t, 1, out.Rows[0].ActiveUsers)
	require.NoError(t, db.WithContext(ctx).Where("id=9902").Delete(&model.RoleMenu{}).Error)
	_, err = s.GetDepartmentMonthlyReport(ctx, &systemv1.DepartmentMonthlyReportRequest{Month: "2026-11"})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
}

// TestProfileEmailRevisionInvalidatesCredentials 验证修改资料邮箱递增修订号，普通资料编辑不能自动建立绑定。
func TestProfileEmailRevisionInvalidatesCredentials(t *testing.T) {
	s, db, ctx := securityServer(t)
	s.svcCtx.Config.LegacyUserIdentity = true
	_, err := s.UpdateUserInfo(ctx, &systemv1.UpdateUserInfoRequest{Name: "本人", Email: "first@example.test"})
	require.NoError(t, err)
	var first model.User
	require.NoError(t, db.WithContext(ctx).First(&first, 2).Error)
	require.EqualValues(t, 1, first.EmailRevision)
	_, err = s.UpdateUserInfo(ctx, &systemv1.UpdateUserInfoRequest{Name: "改名", Email: "first@example.test"})
	require.NoError(t, err)
	var renamed model.User
	require.NoError(t, db.WithContext(ctx).First(&renamed, 2).Error)
	require.Equal(t, first.EmailRevision, renamed.EmailRevision)
	_, err = s.UpdateUserInfo(ctx, &systemv1.UpdateUserInfoRequest{Name: "本人", Email: "second@example.test"})
	require.NoError(t, err)
	var second model.User
	require.NoError(t, db.WithContext(ctx).First(&second, 2).Error)
	require.EqualValues(t, 2, second.EmailRevision)
}

// TestUserDeletionInvalidatesEmailRevision 验证逻辑删除递增修订，避免恢复资料时复活旧邮箱凭据。
func TestUserDeletionInvalidatesEmailRevision(t *testing.T) {
	s, db, ctx := securityServer(t)
	require.NoError(t, db.WithContext(ctx).Create(&model.User{ID: 3, Account: "delete-mail-binding", DeptID: 100, RoleID: "20", Status: 1}).Error)
	_, err := s.DeleteUsers(ctx, &systemv1.DeleteUsersRequest{Ids: []int64{3}})
	require.NoError(t, err)
	var user model.User
	require.NoError(t, db.WithContext(ctx).First(&user, 3).Error)
	require.Equal(t, 1, user.IsDeleted)
	require.EqualValues(t, 1, user.EmailRevision)
}
