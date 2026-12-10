package server

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/go-blade/api/events"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/cache"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"github.com/go-blade/services/system/internal/svc"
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
		logger.Component("system.menu").Error(ctx, "query menus failed",
			logger.Event("system.menu.list.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "query menus failed")
	}

	isPlatformTenant := tenant.FromTenant(ctx) == tenant.DefaultTenantID
	var excludedMenus, emptyBaseMenus map[int64]bool
	if !isPlatformTenant {
		var exErr error
		excludedMenus, emptyBaseMenus, exErr = s.loadPlatformExclusiveMenuFilter(ctx)
		if exErr != nil {
			return nil, exErr
		}
	}

	list := make([]*systemv1.MenuInfo, 0, len(menus))
	for i := range menus {
		if !isPlatformTenant && (excludedMenus[menus[i].ID.Int64()] || emptyBaseMenus[menus[i].ID.Int64()] || isPlatformExclusiveMenuItem(menus[i])) {
			continue
		}
		list = append(list, toMenuInfo(&menus[i]))
	}
	if !isPlatformTenant {
		list = pruneEmptyBaseMenuGroup(list)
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
			logger.Component("system.menu").Error(ctx, "create menu failed",
				logger.Event("system.menu.create.failed"),
				logger.Err(err),
			)
			return nil, status.Error(codes.Internal, "create menu failed")
		}
		s.invalidatePlatformMenusCache(ctx)
		s.invalidateRBACActorAll(ctx)
		return &systemv1.SaveMenuResponse{Id: menu.ID.Int64()}, nil
	}

	var existing model.Menu
	if err := s.svcCtx.DB.WithContext(ctx).Where("id = ? AND is_deleted = 0", req.Id).First(&existing).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, i18n.Text(ctx, "菜单不存在", "Menu item not found"))
		}
		logger.Component("system.menu").Error(ctx, "query menu for update failed",
			logger.Event("system.menu.update_query.failed"),
			logger.Err(err),
		)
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
		logger.Component("system.menu").Error(ctx, "update menu failed",
			logger.Event("system.menu.update.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "update menu failed")
	}

	s.invalidatePlatformMenusCache(ctx)
	s.invalidateRBACActorAll(ctx)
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
	hasOutbox := s.svcCtx.MQBroker != nil && sysHasTable(s.svcCtx.DB, &mq.OutboxRecord{}, "blade_mq_outbox")
	err := s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		res := tx.Model(&model.Menu{}).Where("id IN ? AND is_deleted = 0", req.Ids).Update("is_deleted", 1)
		if res.Error != nil {
			return res.Error
		}
		affected = res.RowsAffected
		if affected > 0 && sysHasTable(tx, &model.TopMenuSetting{}, "blade_top_menu_setting") {
			if err := tx.Session(&gorm.Session{NewDB: true}).WithContext(tenant.WithCrossTenant(ctx)).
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
		logger.Component("system.menu").Error(ctx, "delete menus failed",
			logger.Event("system.menu.delete.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "delete menus failed")
	}
	if affected > 0 {
		s.invalidatePlatformMenusCache(ctx)
		s.invalidateRBACActorAll(ctx)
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

const baseMenuGroupPath = "/base"

var (
	platformExclusiveMenuPaths = []string{
		"/system/tenant",
		"/system/dict",
		"/base/region",
		"/system/menu",
	}
	platformExclusiveActionPrefixes = []string{
		"tenant:",
		"system:tenant:",
		"dict:",
		"system:dict:",
		"region:",
		"system:region:",
		"menu:",
		"system:menu:",
	}
)

func isPlatformExclusiveMenuPath(path string) bool {
	p := strings.ToLower(strings.TrimSpace(path))
	if len(p) > 1 {
		p = strings.TrimRight(p, "/")
	}
	for _, target := range platformExclusiveMenuPaths {
		if p == target || strings.HasPrefix(p, target+"/") {
			return true
		}
	}
	return false
}

func isPlatformExclusiveAction(action string) bool {
	act := strings.ToLower(strings.TrimSpace(action))
	if act == "" {
		return false
	}
	for _, prefix := range platformExclusiveActionPrefixes {
		if strings.HasPrefix(act, prefix) {
			return true
		}
	}
	return false
}

func isPlatformExclusiveMenuItem(m model.Menu) bool {
	return isPlatformExclusiveMenuPath(m.Path) || isPlatformExclusiveAction(m.Action)
}

func collectPlatformExclusiveMenuIDs(menus []model.Menu) map[int64]bool {
	excluded := make(map[int64]bool)
	for _, m := range menus {
		if isPlatformExclusiveMenuItem(m) {
			excluded[m.ID.Int64()] = true
		}
	}
	for changed := true; changed; {
		changed = false
		for _, m := range menus {
			id := m.ID.Int64()
			pid := m.ParentID.Int64()
			if id > 0 && pid > 0 && !excluded[id] && excluded[pid] {
				excluded[id] = true
				changed = true
			}
		}
	}
	return excluded
}

var platformMenusCacheKey = func() string {
	key, err := cache.FormatKey("system", "platform_menus", "global", "ids")
	if err != nil {
		panic(err)
	}
	return key
}()

func (s *SystemServer) invalidatePlatformMenusCache(ctx context.Context) {
	if s == nil || s.platformMenusCache == nil {
		return
	}
	_ = s.platformMenusCache.InvalidateKey(ctx, platformMenusCacheKey)
}

func (s *SystemServer) loadPlatformExclusiveMenuFilter(ctx context.Context) (map[int64]bool, map[int64]bool, error) {
	load := func(loadCtx context.Context) (svc.PlatformExclusiveMenus, error) {
		loadCtx = database.WithDataScope(loadCtx, database.DataScope{Type: database.DataScopeAll})
		var allMenus []model.Menu
		if err := s.svcCtx.DB.WithContext(loadCtx).
			Select("id", "parent_id", "path", "category", "action").
			Where("is_deleted = 0").
			Find(&allMenus).Error; err != nil {
			return svc.PlatformExclusiveMenus{}, status.Error(codes.Internal, "查询菜单权限配置失败")
		}
		excluded := collectPlatformExclusiveMenuIDs(allMenus)
		baseIDs := make(map[int64]bool)
		for _, m := range allMenus {
			p := strings.TrimRight(strings.TrimSpace(m.Path), "/")
			if p == baseMenuGroupPath && m.ParentID == 0 {
				baseIDs[m.ID.Int64()] = true
			}
		}
		emptyBase := make(map[int64]bool)
		if len(baseIDs) > 0 {
			hasChild := make(map[int64]bool, len(baseIDs))
			for _, m := range allMenus {
				if !excluded[m.ID.Int64()] && baseIDs[m.ParentID.Int64()] {
					hasChild[m.ParentID.Int64()] = true
				}
			}
			for id := range baseIDs {
				if !hasChild[id] {
					emptyBase[id] = true
				}
			}
		}
		out := svc.PlatformExclusiveMenus{
			Excluded:  make([]int64, 0, len(excluded)),
			EmptyBase: make([]int64, 0, len(emptyBase)),
		}
		for id := range excluded {
			out.Excluded = append(out.Excluded, id)
		}
		for id := range emptyBase {
			out.EmptyBase = append(out.EmptyBase, id)
		}
		return out, nil
	}

	var data svc.PlatformExclusiveMenus
	var err error
	if s.platformMenusCache != nil {
		data, err = s.platformMenusCache.GetOrLoadWithGeneration(ctx, platformMenusCacheKey, 5*time.Minute, load)
	} else {
		data, err = load(ctx)
	}
	if err != nil {
		return nil, nil, err
	}
	excluded := make(map[int64]bool, len(data.Excluded))
	for _, id := range data.Excluded {
		excluded[id] = true
	}
	emptyBase := make(map[int64]bool, len(data.EmptyBase))
	for _, id := range data.EmptyBase {
		emptyBase[id] = true
	}
	return excluded, emptyBase, nil
}

func (s *SystemServer) loadPlatformExclusiveMenuIDs(ctx context.Context) (map[int64]bool, error) {
	excluded, _, err := s.loadPlatformExclusiveMenuFilter(ctx)
	return excluded, err
}

func pruneEmptyBaseMenuGroup(routes []*systemv1.MenuInfo) []*systemv1.MenuInfo {
	if len(routes) == 0 {
		return routes
	}
	baseIDs := make(map[int64]bool)
	for _, r := range routes {
		if r == nil {
			continue
		}
		p := strings.TrimRight(strings.TrimSpace(r.GetPath()), "/")
		if p == baseMenuGroupPath && r.GetParentId() == 0 {
			baseIDs[r.GetId()] = true
		}
	}
	if len(baseIDs) == 0 {
		return routes
	}
	hasChild := make(map[int64]bool, len(baseIDs))
	for _, r := range routes {
		if r != nil && baseIDs[r.GetParentId()] {
			hasChild[r.GetParentId()] = true
		}
	}
	if len(hasChild) == len(baseIDs) {
		return routes
	}
	filtered := make([]*systemv1.MenuInfo, 0, len(routes))
	for _, r := range routes {
		if r != nil && baseIDs[r.GetId()] && !hasChild[r.GetId()] {
			continue
		}
		filtered = append(filtered, r)
	}
	return filtered
}
