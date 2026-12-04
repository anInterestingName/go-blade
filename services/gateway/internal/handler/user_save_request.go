// Package handler 定义完整用户更新载荷，避免将部分更新的缺失字段写成零值。
package handler

import (
	"encoding/json"

	"github.com/go-blade/pkg/snowflake"
)

type userSaveRequest struct {
	ID       snowflake.ID `json:"id"`
	Account  string       `json:"account" label:"登录账号"`
	Password string       `json:"password" label:"登录密码"`
	Name     string       `json:"name" label:"用户姓名"`
	RealName string       `json:"real_name" label:"真实姓名"`
	Email    string       `json:"email" validate:"email,max=254" label:"电子邮箱" label_en:"Email"`
	Phone    string       `json:"phone" validate:"phone" label:"手机号码" label_en:"Phone number"`
	DeptID   snowflake.ID `json:"dept_id" label:"所属部门"`
	PostID   string       `json:"post_id" label:"所属岗位"`
	RoleID   string       `json:"role_id" label:"所属角色"`
	Status   int32        `json:"status" label:"用户状态"`
	Avatar   string       `json:"avatar" label:"用户头像"`
	complete bool
}

// UnmarshalJSON 记录完整更新字段是否显式出现；缺失和null不能充当清空用户资料的意图。
func (r *userSaveRequest) UnmarshalJSON(data []byte) error {
	type payload userSaveRequest
	var value payload
	if err := json.Unmarshal(data, &value); err != nil {
		return err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	*r = userSaveRequest(value)
	r.complete = true
	for _, name := range []string{"name", "real_name", "phone", "dept_id", "post_id", "role_id", "status"} {
		if field, ok := fields[name]; !ok || string(field) == "null" {
			r.complete = false
			break
		}
	}
	return nil
}
