// Package server 校验全局菜单、租户和行政区划管理的完整性约束。
package server

import (
	"context"
	"regexp"
	"strings"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/services/system/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var menuActionPattern = regexp.MustCompile(`^[a-z][a-z0-9-]*(?::[a-z][a-z0-9-]*){1,2}$`)

func (s *SystemServer) validateMenu(ctx context.Context, req *systemv1.SaveMenuRequest) error {
	if strings.TrimSpace(req.Name) == "" || strings.TrimSpace(req.Code) == "" {
		return status.Error(codes.InvalidArgument, "菜单名称和编号不能为空")
	}
	if req.Category != 0 && req.Category != 1 && req.Category != 2 {
		return status.Error(codes.InvalidArgument, "菜单类型必须为1或2")
	}
	if req.Category == 2 {
		if !menuActionPattern.MatchString(req.Action) {
			return status.Error(codes.InvalidArgument, "按钮权限标识格式无效")
		}
	} else if strings.TrimSpace(req.Path) == "" || strings.TrimSpace(req.Component) == "" {
		return status.Error(codes.InvalidArgument, "菜单路由和组件不能为空")
	}
	if req.ParentId < 0 {
		return status.Error(codes.InvalidArgument, "父菜单ID无效")
	}
	visited := map[int64]bool{}
	for id := req.ParentId; id > 0; {
		if id == req.Id || visited[id] {
			return status.Error(codes.InvalidArgument, "菜单上级不能是自身或后代")
		}
		visited[id] = true
		var parent model.Menu
		if err := s.svcCtx.DB.WithContext(ctx).Where("id = ? AND is_deleted = 0", id).First(&parent).Error; err != nil {
			return status.Error(codes.InvalidArgument, "上级菜单不存在")
		}
		if parent.Category != 1 {
			return status.Error(codes.InvalidArgument, "按钮不能作为上级菜单")
		}
		id = parent.ParentID.Int64()
	}
	return nil
}

func (s *SystemServer) validateRegionParent(ctx context.Context, code, parentCode string) error {
	visited := map[string]bool{}
	for current := parentCode; current != "" && current != "00"; {
		if current == code || visited[current] {
			return status.Error(codes.InvalidArgument, "区划上级不能是自身或后代")
		}
		visited[current] = true
		var parent model.Region
		if err := s.svcCtx.DB.WithContext(ctx).Where("code = ? AND is_deleted = 0", current).First(&parent).Error; err != nil {
			return status.Error(codes.InvalidArgument, "上级区划不存在")
		}
		current = parent.ParentCode
	}
	return nil
}
