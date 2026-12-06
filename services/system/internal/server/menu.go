package server

import (
	"context"
	"errors"
	"strings"

	"github.com/go-blade/api/events"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"github.com/zeromicro/go-zero/core/logx"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

// GetMenuTree 查询菜单与权限按钮列表。
func (s *SystemServer) GetMenuTree(ctx context.Context, req *systemv1.GetMenuTreeRequest) (*systemv1.GetMenuTreeResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}

	query := s.svcCtx.DB.WithContext(ctx).Model(&model.Menu{}).Where("is_deleted = 0")
	if name := strings.TrimSpace(req.GetName()); name != "" {
		query = query.Where("name LIKE ?", "%"+name+"%")
	}
	if req.GetCategory() > 0 {
		query = query.Where("category = ?", req.GetCategory())
	}

	var menus []model.Menu
	if err := query.Order("sort asc, id asc").Find(&menus).Error; err != nil {
		logx.WithContext(ctx).Errorf("query menus failed: %v", err)
		return nil, status.Error(codes.Internal, "query menus failed")
	}

	list := make([]*systemv1.MenuInfo, 0, len(menus))
	for i := range menus {
		list = append(list, toMenuInfo(&menus[i]))
	}

	return &systemv1.GetMenuTreeResponse{
		List: list,
	}, nil
}

// SaveMenu 新增或更新菜单/按钮。
func (s *SystemServer) SaveMenu(ctx context.Context, req *systemv1.SaveMenuRequest) (*systemv1.SaveMenuResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request cannot be nil")
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	actor, actorErr := s.currentActor(ctx)
	if actorErr != nil {
		return nil, actorErr
	}
	if !isSuperAdmin(strings.Join(actor.Roles, ",")) || tenant.FromTenant(ctx) != tenant.DefaultTenantID {
		// 菜单为全局定义，只有管理员可以修改权限码，防止借助菜单编辑间接提权。
		return nil, status.Error(codes.PermissionDenied, "仅管理租户管理员可修改全局菜单与权限定义")
	}

	if err := s.validateMenu(ctx, req); err != nil {
		return nil, err
	}

	category := int(req.Category)
	if category == 0 {
		category = 1
	}

	if req.Id == 0 {
		name := strings.TrimSpace(req.Name)
		if name == "" {
			return nil, status.Error(codes.InvalidArgument, "menu name cannot be empty")
		}
		menu := model.Menu{
			ID:        snowflake.ID(snowflake.GenID()),
			ParentID:  snowflake.ID(req.ParentId),
			Code:      strings.TrimSpace(req.Code),
			Name:      name,
			Path:      strings.TrimSpace(req.Path),
			Component: strings.TrimSpace(req.Component),
			Icon:      strings.TrimSpace(req.Icon),
			Sort:      int(req.Sort),
			Category:  category,
			Action:    strings.TrimSpace(req.Action),
		}
		if err := s.executeWithRBACOutbox(ctx, "save_menu", nil, nil, func(tx *gorm.DB) error {
			return tx.Create(&menu).Error
		}); err != nil {
			logx.WithContext(ctx).Errorf("create menu failed: %v", err)
			return nil, status.Error(codes.Internal, "create menu failed")
		}
		return &systemv1.SaveMenuResponse{Id: menu.ID.Int64()}, nil
	}

	var existing model.Menu
	if err := s.svcCtx.DB.WithContext(ctx).Where("id = ? AND is_deleted = 0", req.Id).First(&existing).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, i18n.Text(ctx, "菜单不存在", "Menu item not found"))
		}
		logx.WithContext(ctx).Errorf("query menu for update failed: %v", err)
		return nil, status.Error(codes.Internal, "query menu failed")
	}

	updates := map[string]any{
		"parent_id": snowflake.ID(req.ParentId),
		"code":      strings.TrimSpace(req.Code),
		"name":      strings.TrimSpace(req.Name),
		"path":      strings.TrimSpace(req.Path),
		"component": strings.TrimSpace(req.Component),
		"icon":      strings.TrimSpace(req.Icon),
		"sort":      int(req.Sort),
		"category":  category,
		"action":    strings.TrimSpace(req.Action),
	}
	if err := s.executeWithRBACOutbox(ctx, "save_menu", nil, nil, func(tx *gorm.DB) error {
		return tx.Model(&model.Menu{}).Where("id = ? AND is_deleted = 0", req.Id).Updates(updates).Error
	}); err != nil {
		logx.WithContext(ctx).Errorf("update menu failed: %v", err)
		return nil, status.Error(codes.Internal, "update menu failed")
	}

	return &systemv1.SaveMenuResponse{Id: req.Id}, nil
}

// DeleteMenus 批量逻辑删除菜单/按钮。
func (s *SystemServer) DeleteMenus(ctx context.Context, req *systemv1.DeleteMenusRequest) (*systemv1.DeleteMenusResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	actor, actorErr := s.currentActor(ctx)
	if actorErr != nil {
		return nil, actorErr
	}
	if !isSuperAdmin(strings.Join(actor.Roles, ",")) || tenant.FromTenant(ctx) != tenant.DefaultTenantID {
		return nil, status.Error(codes.PermissionDenied, "仅管理租户管理员可删除全局菜单与权限定义")
	}
	if req == nil || len(req.Ids) == 0 {
		return &systemv1.DeleteMenusResponse{Affected: 0}, nil
	}

	var children int64
	if err := s.svcCtx.DB.WithContext(ctx).Model(&model.Menu{}).Where("parent_id IN ? AND is_deleted = 0", req.Ids).Count(&children).Error; err != nil {
		return nil, status.Error(codes.Internal, "查询子菜单失败")
	}
	if children > 0 {
		return nil, status.Error(codes.InvalidArgument, "存在子菜单或按钮，请先处理子项")
	}
	var affected int64
	hasOutbox := s.svcCtx.MQBroker != nil && s.svcCtx.DB.Migrator().HasTable(&mq.OutboxRecord{})
	err := s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		res := tx.Model(&model.Menu{}).Where("id IN ? AND is_deleted = 0", req.Ids).Update("is_deleted", 1)
		if res.Error != nil {
			return res.Error
		}
		affected = res.RowsAffected
		if affected > 0 && tx.Migrator().HasTable(&model.TopMenuSetting{}) {
			if err := tx.Session(&gorm.Session{NewDB: true}).WithContext(context.Background()).
				Where("menu_id IN ?", req.Ids).
				Delete(&model.TopMenuSetting{}).Error; err != nil {
				return err
			}
		}
		if affected > 0 && hasOutbox {
			tenantID := tenant.FromTenant(ctx)
			ev := events.RBACChangedEvent{TenantID: "", Action: "delete_menus"}
			return mq.PublishInTx(ctx, tx, events.TopicRBACChanged, ev, mq.WithKey(tenantID))
		}
		return nil
	})
	if err != nil {
		logx.WithContext(ctx).Errorf("delete menus failed: %v", err)
		return nil, status.Error(codes.Internal, "delete menus failed")
	}
	if affected > 0 {
		if hasOutbox {
			s.flushOutboxOnce(ctx)
		} else {
			s.publishRBACChanged(ctx, "delete_menus", nil, nil)
		}
	}
	return &systemv1.DeleteMenusResponse{Affected: affected}, nil
}

func toMenuInfo(m *model.Menu) *systemv1.MenuInfo {
	return &systemv1.MenuInfo{
		Id:        m.ID.Int64(),
		ParentId:  m.ParentID.Int64(),
		Code:      m.Code,
		Name:      m.Name,
		Path:      m.Path,
		Component: m.Component,
		Icon:      m.Icon,
		Sort:      int32(m.Sort),
		Category:  int32(m.Category),
		Action:    m.Action,
	}
}
