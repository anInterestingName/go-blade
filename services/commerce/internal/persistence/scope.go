// Package persistence 显式为无模型查询补齐数据范围，不依赖插件推断别名。
package persistence

import (
	"context"
	"strings"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
)

func catalogScope(ctx context.Context, alias string) (string, []any, error) {
	s, ok := database.FromDataScope(ctx)
	if !ok {
		return "", nil, ErrIdentity
	}
	claims := jwt.FromClaims(ctx)
	if claims == nil {
		return "", nil, ErrIdentity
	}
	if s.DeptID <= 0 {
		s.DeptID = claims.DeptID
	}
	if s.UserID <= 0 {
		s.UserID = claims.UserID
	}
	prefix := ""
	if alias != "" {
		prefix = alias + "."
	}
	dept, user := prefix+"create_dept", prefix+"create_user"
	switch s.Type {
	case database.DataScopeAll:
		return "1 = 1", nil, nil
	case database.DataScopeNone:
		return "1 = 0", nil, nil
	case database.DataScopeSelf:
		if s.UserID > 0 {
			return user + " = ?", []any{s.UserID}, nil
		}
	case database.DataScopeDept:
		if s.DeptID > 0 {
			return dept + " = ?", []any{s.DeptID}, nil
		}
	case database.DataScopeCustom, database.DataScopeDeptAndChild, database.DataScopeUnion:
		parts := []string{}
		args := []any{}
		ids := []int64{}
		for _, id := range s.DeptIDs {
			if id > 0 {
				ids = append(ids, id)
			}
		}
		if len(ids) > 0 {
			parts = append(parts, dept+" IN ?")
			args = append(args, ids)
		}
		if s.Type == database.DataScopeUnion && s.IncludeSelf && s.UserID > 0 {
			parts = append(parts, user+" = ?")
			args = append(args, s.UserID)
		}
		if len(parts) > 0 {
			return "(" + strings.Join(parts, " OR ") + ")", args, nil
		}
	}
	return "1 = 0", nil, nil
}
