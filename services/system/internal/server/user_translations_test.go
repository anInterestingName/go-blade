// Package server 验证用户翻译的权限、租户和批量查询边界。
package server

import (
	"context"
	"errors"
	"strings"
	"testing"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

// TestManagedUserTranslations 验证默认读取、关联权限、顺序与按来源降级。
func TestManagedUserTranslations(t *testing.T) {
	s, db, ctx := securityServer(t)
	require.NoError(t, db.AutoMigrate(&model.Post{}))
	verifyManagedUserTranslations(t, s, db, ctx)
}

func verifyManagedUserTranslations(t *testing.T, s *SystemServer, db *gorm.DB, ctx context.Context) {
	t.Helper()
	foreign := tenant.WithTenant(t.Context(), "100002")
	require.NoError(t, db.WithContext(foreign).Create(&model.User{ID: 5, Account: "foreign", DeptID: 100, Status: 1}).Error)
	require.NoError(t, db.WithContext(foreign).Create(&model.Role{ID: 51, RoleAlias: "foreign", RoleName: "外租户角色"}).Error)
	require.NoError(t, db.WithContext(foreign).Create(&model.Post{ID: 79, PostCode: "foreign", PostName: "外租户岗位"}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&model.Dept{ID: 100, DeptName: "本级", Status: 2, CreateDept: 200}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&[]model.Role{
		{ID: 50, RoleAlias: "inactive", RoleName: "停用角色", Status: 2},
		{ID: 52, RoleAlias: "deleted", RoleName: "删除角色", IsDeleted: 1},
	}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&[]model.Post{
		{ID: 77, PostCode: "first", PostName: "岗位一", Status: 2},
		{ID: 78, PostCode: "removed", PostName: "删除岗位", IsDeleted: 1},
		{ID: 80, PostCode: "last", PostName: "岗位二"},
	}).Error)
	const target = 1123598814738675001
	require.NoError(t, db.WithContext(ctx).Create(&[]model.User{
		{ID: target, Account: "target", DeptID: 100, RoleID: "50,51,52,20", PostID: "80,78,77,79", Status: 2},
		{ID: 4, Account: "outside", DeptID: 200, Status: 1},
	}).Error)
	calls := map[string]int{}
	breakPost := false
	require.NoError(t, db.Callback().Query().After("gorm:query").Register("managed-translation-count", func(tx *gorm.DB) {
		if strings.Contains(tx.Statement.SQL.String(), " AS label") {
			calls[tx.Statement.Table]++
			if breakPost && tx.Statement.Table == "blade_post" {
				_ = tx.AddError(errors.New("test source failure"))
			}
		}
	}))
	response, err := s.ListUsers(ctx, &systemv1.ListUsersRequest{})
	require.NoError(t, err)
	require.Len(t, response.Records, 2)
	require.Empty(t, response.Records[0].Translations)
	require.Empty(t, calls)

	// Gateway 分别校验列表与导出动作，内网共享读路径的翻译选项只影响投影。
	translated, err := s.ListUsers(ctx, &systemv1.ListUsersRequest{IncludeTranslations: true})
	require.NoError(t, err)
	require.Len(t, translated.Records, len(response.Records))
	for i, user := range translated.Records {
		require.Equal(t, response.Records[i].Id, user.Id)
	}
	record := translated.Records[0]
	require.EqualValues(t, target, record.Id)
	require.Equal(t, "80,78,77,79", record.PostId)
	require.Equal(t, []string{"50", "20"}, translationValues(record.Translations["role_id"]))
	require.Equal(t, "本级", record.Translations["dept_id"].Items[0].Label)
	require.Equal(t, "本级", translated.Records[1].Translations["dept_id"].Items[0].Label)
	require.Equal(t, []string{"80", "77"}, translationValues(record.Translations["post_id"]))
	require.Equal(t, map[string]int{"blade_dept": 1, "blade_post": 1, "blade_role": 1}, calls)

	require.NoError(t, db.Create(&model.Menu{ID: 1000, Code: "translation_user_list", Category: 2, Action: "user:list"}).Error)
	require.NoError(t, db.Create(&model.RoleMenu{ID: 1000, RoleID: 20, MenuID: 1000}).Error)
	detail, err := s.GetUserDetail(ctx, &systemv1.GetUserDetailRequest{UserId: target, IncludeTranslations: true})
	require.NoError(t, err)
	require.Equal(t, []string{"50", "20"}, translationValues(detail.User.Translations["role_id"]))
	require.Equal(t, "停用角色", detail.User.Translations["role_id"].Items[0].Label)
	require.Equal(t, map[string]int{"blade_dept": 2, "blade_post": 2, "blade_role": 2}, calls)
	for _, id := range []int64{4, 5} {
		_, err := s.GetUserDetail(ctx, &systemv1.GetUserDetailRequest{UserId: id, IncludeTranslations: true})
		require.Equal(t, codes.NotFound, status.Code(err))
	}
	breakPost = true
	detail, err = s.GetUserDetail(ctx, &systemv1.GetUserDetailRequest{UserId: target, IncludeTranslations: true})
	require.NoError(t, err)
	require.Len(t, detail.User.Translations, 2)
	require.Nil(t, detail.User.Translations["post_id"])
}

func translationValues(field *systemv1.TranslationField) []string {
	values := make([]string, 0, len(field.GetItems()))
	for _, item := range field.GetItems() {
		values = append(values, item.GetValue())
	}
	return values
}
