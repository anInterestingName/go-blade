// Package handler 提供用户管理精确详情的标准 VO 适配。
package handler

import (
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/translation"
)

func toManagedUserVO(u *systemv1.UserInfo) *UserInfoVO {
	if u == nil {
		return nil
	}
	out := &UserInfoVO{
		ID: snowflake.ID(u.GetId()), TenantID: u.GetTenantId(), Account: u.GetAccount(),
		Name: u.GetName(), RealName: u.GetRealName(), Email: u.GetEmail(), Phone: u.GetPhone(),
		DeptID: snowflake.ID(u.GetDeptId()), PostID: u.GetPostId(), RoleID: u.GetRoleId(),
		Status: u.GetStatus(), Avatar: u.GetAvatar(),
	}
	out.Translations = translationFieldsView(u.GetTranslations())
	return out
}

func translationFieldsView(fields map[string]*systemv1.TranslationField) map[string]translation.Field {
	if len(fields) == 0 {
		return nil
	}
	out := make(map[string]translation.Field, len(fields))
	for key, field := range fields {
		items := make([]translation.Item, 0, len(field.GetItems()))
		for _, item := range field.GetItems() {
			items = append(items, translation.Item{Value: item.GetValue(), Label: item.GetLabel()})
		}
		out[key] = translation.Field{Items: items}
	}
	return out
}
