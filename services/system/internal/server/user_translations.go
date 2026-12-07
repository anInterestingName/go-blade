// Package server 装配用户管理读模型的关联名称。
package server

import (
	"context"
	"strconv"
	"strings"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/translation"
	"github.com/go-blade/services/system/internal/model"
	"google.golang.org/grpc/status"
)

type userRelationFields struct {
	// DeptID 为部门主键字符串，零值在管理读模型中归为空引用。
	DeptID string `json:"dept_id" translate:"department"`
	// RoleIDs 为用户关联的角色主键。
	RoleIDs []string `json:"role_id" translate:"role"`
	// PostIDs 为用户关联的岗位主键。
	PostIDs []string `json:"post_id" translate:"post"`
}

func newUserTranslations(s *SystemServer) *translation.Resolver[userRelationFields] {
	resolver, err := translation.New[userRelationFields](map[string]translation.Source{
		"department": s.relationSource(&model.Dept{}, "dept_name"),
		"post":       s.relationSource(&model.Post{}, "post_name"),
		"role":       s.relationSource(&model.Role{}, "role_name"),
	})
	if err != nil {
		panic(err)
	}
	return resolver
}

func (s *SystemServer) relationSource(entity any, column string) translation.Source {
	return func(ctx context.Context, values []string) (map[string]string, error) {
		return s.readRelationNames(ctx, entity, column, values)
	}
}

func (s *SystemServer) readRelationNames(ctx context.Context, entity any, column string, values []string) (map[string]string, error) {
	keys := make(map[int64][]string, len(values))
	ids := make([]int64, 0, len(values))
	for _, value := range values {
		id, err := strconv.ParseInt(value, 10, 64)
		if err == nil && id > 0 {
			if _, seen := keys[id]; !seen {
				ids = append(ids, id)
			}
			keys[id] = append(keys[id], value)
		}
	}
	if len(ids) == 0 {
		return nil, nil
	}
	var rows []struct {
		ID    int64
		Label string
	}
	// 查询只使用已授权用户的引用。用户数据范围已应用于主查询，目录创建部门不参与授权。
	directoryCtx := database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})
	err := s.svcCtx.DB.WithContext(directoryCtx).Model(entity).
		Select("id, "+column+" AS label").
		Where("tenant_id = ? AND is_deleted = 0 AND id IN ?", tenant.FromTenant(ctx), ids).
		Find(&rows).Error
	if err != nil {
		return nil, err
	}
	labels := make(map[string]string, len(rows))
	for _, row := range rows {
		for _, key := range keys[row.ID] {
			labels[key] = row.Label
		}
	}
	return labels, nil
}

func (s *SystemServer) attachUserTranslations(ctx context.Context, records []*systemv1.UserInfo) error {
	if len(records) == 0 {
		return nil
	}
	rows := make([]userRelationFields, len(records))
	for i, record := range records {
		if record.GetTenantId() != tenant.FromTenant(ctx) {
			continue
		}
		if id := record.GetDeptId(); id != 0 {
			rows[i].DeptID = strconv.FormatInt(id, 10)
		}
		rows[i].RoleIDs = splitRelationIDs(record.GetRoleId())
		rows[i].PostIDs = splitRelationIDs(record.GetPostId())
	}
	fields, err := s.userTranslations.Resolve(ctx, rows, func(source string, err error) {
		logger.Component("system.user_translations").Error(ctx, "user translation source resolve failed",
			logger.Event("system.user_translations.resolve.failed"),
			logger.String("source", source),
			logger.Err(err),
		)
	})
	if err != nil {
		return status.FromContextError(err).Err()
	}
	for i, row := range fields {
		if len(row) == 0 {
			continue
		}
		translations := make(map[string]*systemv1.TranslationField, len(row))
		for key, field := range row {
			items := make([]*systemv1.TranslationItem, 0, len(field.Items))
			for _, item := range field.Items {
				items = append(items, &systemv1.TranslationItem{Value: item.Value, Label: item.Label})
			}
			translations[key] = &systemv1.TranslationField{Items: items}
		}
		records[i].Translations = translations
	}
	return nil
}

func splitRelationIDs(raw string) []string {
	var values []string
	for part := range strings.SplitSeq(raw, ",") {
		if value := strings.TrimSpace(part); value != "" {
			values = append(values, value)
		}
	}
	return values
}
