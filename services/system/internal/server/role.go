package server

import (
	"context"
	"database/sql/driver"
	"errors"
	"slices"
	"strconv"
	"strings"

	"github.com/go-blade/api/events"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

// ListRoles 分页查询角色列表。
func (s *SystemServer) ListRoles(ctx context.Context, req *systemv1.ListRolesRequest) (*systemv1.ListRolesResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	current, size := normalizePage(req.GetCurrent(), req.GetSize())

	query := s.svcCtx.DB.WithContext(ctx).Model(&model.Role{}).Where("is_deleted = 0")
	if rn := strings.TrimSpace(req.GetRoleName()); rn != "" {
		query = query.Where("role_name LIKE ?", "%"+rn+"%")
	}
	if ra := strings.TrimSpace(req.GetRoleAlias()); ra != "" {
		query = query.Where("role_alias LIKE ?", "%"+ra+"%")
	}

	var total int64
	if err := query.Count(&total).Error; err != nil {
		logger.Component("system.role").Error(ctx, "count roles failed",
			logger.Event("system.role.count.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "count roles failed")
	}

	var roles []model.Role
	offset := int((current - 1) * size)
	if err := query.Order("sort asc, id asc").Offset(offset).Limit(int(size)).Find(&roles).Error; err != nil {
		logger.Component("system.role").Error(ctx, "list roles failed",
			logger.Event("system.role.list.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "list roles failed")
	}

	records := make([]*systemv1.RoleInfo, 0, len(roles))
	for i := range roles {
		r := roles[i]
		records = append(records, &systemv1.RoleInfo{
			Id:               r.ID.Int64(),
			TenantId:         r.TenantID,
			ParentId:         r.ParentID.Int64(),
			RoleName:         r.RoleName,
			RoleAlias:        r.RoleAlias,
			Sort:             int32(r.Sort),
			DataScopeType:    int32(r.DataScopeType),
			DataScopeDeptIds: r.DataScopeDeptIDs,
		})
	}

	return &systemv1.ListRolesResponse{
		Records: records,
		Total:   total,
		Size:    size,
		Current: current,
	}, nil
}

// SaveRole 新增或更新角色。
func (s *SystemServer) SaveRole(ctx context.Context, req *systemv1.SaveRoleRequest) (*systemv1.SaveRoleResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request cannot be nil")
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if req.ParentId < 0 {
		return nil, status.Error(codes.InvalidArgument, "父角色ID无效")
	}
	if err := s.validateRoleChange(ctx, req); err != nil {
		return nil, err
	}
	if err := s.validateRoleParent(ctx, req.Id, req.ParentId); err != nil {
		return nil, err
	}

	if req.Id == 0 {
		roleName := strings.TrimSpace(req.RoleName)
		if roleName == "" {
			return nil, status.Error(codes.InvalidArgument, "role_name cannot be empty")
		}
		dsType := int(req.DataScopeType)
		if dsType <= 0 {
			dsType = int(database.DataScopeSelf)
		}
		role := model.Role{
			ID:               snowflake.ID(snowflake.GenID()),
			ParentID:         snowflake.ID(req.ParentId),
			RoleName:         roleName,
			RoleAlias:        strings.TrimSpace(req.RoleAlias),
			DataScopeType:    dsType,
			DataScopeDeptIDs: normalizeCSVWhitespace(req.DataScopeDeptIds),
			Sort:             int(req.Sort),
		}
		if err := s.executeWithRBACOutbox(ctx, "save_role", []int64{role.ID.Int64()}, nil, func(tx *gorm.DB) error {
			return tx.Create(&role).Error
		}); err != nil {
			logger.Component("system.role").Error(ctx, "create role failed",
				logger.Event("system.role.create.failed"),
				logger.Err(err),
			)
			return nil, status.Error(codes.Internal, "create role failed")
		}
		s.invalidateRBACActorScope(ctx, tenant.FromTenant(ctx))
		return &systemv1.SaveRoleResponse{Id: role.ID.Int64()}, nil
	}

	roleName := strings.TrimSpace(req.RoleName)
	if roleName == "" {
		return nil, status.Error(codes.InvalidArgument, "role_name cannot be empty")
	}
	var existing model.Role
	if err := s.svcCtx.DB.WithContext(ctx).Where("id = ? AND is_deleted = 0", req.Id).First(&existing).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, i18n.Text(ctx, "角色不存在", "Role not found"))
		}
		logger.Component("system.role").Error(ctx, "query role for update failed",
			logger.Event("system.role.update_query.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "query role failed")
	}

	updates := map[string]any{
		"parent_id":  snowflake.ID(req.ParentId),
		"role_name":  roleName,
		"role_alias": strings.TrimSpace(req.RoleAlias),
		"sort":       int(req.Sort),
	}
	if req.DataScopeType > 0 {
		updates["data_scope_type"] = int(req.DataScopeType)
		if req.DataScopeType == int32(database.DataScopeCustom) {
			updates["data_scope_dept_ids"] = normalizeCSVWhitespace(req.DataScopeDeptIds)
		} else {
			updates["data_scope_dept_ids"] = ""
		}
	}
	if err := s.executeWithRBACOutbox(ctx, "save_role", []int64{req.Id}, nil, func(tx *gorm.DB) error {
		return tx.Model(&model.Role{}).Where("id = ? AND is_deleted = 0", req.Id).Updates(updates).Error
	}); err != nil {
		logger.Component("system.role").Error(ctx, "update role failed",
			logger.Event("system.role.update.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "update role failed")
	}

	s.invalidateRBACActorScope(ctx, tenant.FromTenant(ctx))
	return &systemv1.SaveRoleResponse{Id: req.Id}, nil
}

// DeleteRoles 批量逻辑删除角色。
func (s *SystemServer) DeleteRoles(ctx context.Context, req *systemv1.DeleteRolesRequest) (*systemv1.DeleteRolesResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if req == nil || len(req.Ids) == 0 {
		return &systemv1.DeleteRolesResponse{Affected: 0}, nil
	}
	actor, actorErr := s.currentActor(ctx)
	if actorErr != nil {
		return nil, actorErr
	}
	if !isSuperAdmin(strings.Join(actor.Roles, ",")) {
		var roles []model.Role
		if err := s.svcCtx.DB.WithContext(ctx).Where("id IN ? AND is_deleted = 0", req.Ids).Find(&roles).Error; err != nil {
			return nil, status.Error(codes.Internal, "查询角色失败")
		}
		for _, role := range roles {
			if isSuperAdmin(role.RoleAlias) {
				return nil, status.Error(codes.PermissionDenied, "无权删除管理员角色")
			}
		}
	}

	var childCount int64
	if err := s.svcCtx.DB.WithContext(ctx).Model(&model.Role{}).
		Where("parent_id IN ? AND is_deleted = 0", req.Ids).
		Count(&childCount).Error; err != nil {
		logger.Component("system.role").Error(ctx, "check child roles failed",
			logger.Event("system.role.child_check.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "查询下级角色失败")
	}
	if childCount > 0 {
		return nil, status.Error(codes.InvalidArgument, "存在下级角色，无法直接删除")
	}

	targetRoleSet := make(map[int64]struct{}, len(req.Ids))
	targetRoleIDs := make([]int64, 0, len(req.Ids))
	for _, rid := range req.Ids {
		if rid > 0 {
			if _, ok := targetRoleSet[rid]; !ok {
				targetRoleSet[rid] = struct{}{}
				targetRoleIDs = append(targetRoleIDs, rid)
			}
		}
	}
	if len(targetRoleIDs) > 0 {
		slices.Sort(targetRoleIDs)
		if isPostgresDB(s.svcCtx.DB) {
			var boundUsers []model.User
			if err := s.svcCtx.DB.WithContext(ctx).Model(&model.User{}).
				Select("id").
				Where("is_deleted = 0 AND role_id IS NOT NULL AND TRIM(role_id) <> ''").
				Where("string_to_array(role_id, ',') && ?::text[]", pgTextArray(targetRoleIDs)).
				Limit(1).
				Find(&boundUsers).Error; err != nil {
				logger.Component("system.role").Error(ctx, "check bound users for delete roles failed",
					logger.Event("system.role.bound_users_check.failed"),
					logger.Err(err),
				)
				return nil, status.Error(codes.Internal, "查询关联用户失败")
			}
			if len(boundUsers) > 0 {
				return nil, status.Error(codes.InvalidArgument, "角色已分配给用户，无法直接删除")
			}
		} else {
			var users []model.User
			if err := s.svcCtx.DB.WithContext(ctx).Model(&model.User{}).
				Select("id", "role_id").
				Where("is_deleted = 0 AND role_id IS NOT NULL AND TRIM(role_id) <> ''").
				Find(&users).Error; err != nil {
				logger.Component("system.role").Error(ctx, "check bound users for delete roles failed",
					logger.Event("system.role.bound_users_check.failed"),
					logger.Err(err),
				)
				return nil, status.Error(codes.Internal, "查询关联用户失败")
			}
			for _, u := range users {
				for _, assignedRoleID := range parseRoleIDList(u.RoleID) {
					if _, hit := targetRoleSet[assignedRoleID]; hit {
						return nil, status.Error(codes.InvalidArgument, "角色已分配给用户，无法直接删除")
					}
				}
			}
		}
	}

	var affected int64
	hasOutbox := s.svcCtx.MQBroker != nil && sysHasTable(s.svcCtx.DB, &mq.OutboxRecord{}, "blade_mq_outbox")
	err := s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		res := tx.Model(&model.Role{}).Where("id IN ? AND is_deleted = 0", req.Ids).Update("is_deleted", 1)
		if res.Error != nil {
			return res.Error
		}
		affected = res.RowsAffected
		if affected > 0 && hasOutbox {
			tenantID := tenant.FromTenant(ctx)
			ev := events.RBACChangedEvent{TenantID: tenantID, Action: "delete_roles", RoleIDs: req.Ids}
			return mq.PublishInTx(ctx, tx, events.TopicRBACChanged, ev, mq.WithKey(tenantID))
		}
		return nil
	})
	if err != nil {
		logger.Component("system.role").Error(ctx, "delete roles failed",
			logger.Event("system.role.delete.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "delete roles failed")
	}
	if affected > 0 {
		s.invalidateRBACActorScope(ctx, tenant.FromTenant(ctx))
		if hasOutbox {
			s.flushOutboxOnce(ctx)
		} else {
			s.publishRBACChanged(ctx, "delete_roles", req.Ids, nil)
		}
	}
	return &systemv1.DeleteRolesResponse{Affected: affected}, nil
}

// GrantRoleMenus 为角色分配菜单与按钮权限。
func (s *SystemServer) GrantRoleMenus(ctx context.Context, req *systemv1.GrantRoleMenusRequest) (*systemv1.GrantRoleMenusResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if req == nil || len(req.RoleIds) == 0 {
		return nil, status.Error(codes.InvalidArgument, "role_ids cannot be empty")
	}
	if err := s.validateMenuGrant(ctx, req.RoleIds, req.MenuIds); err != nil {
		return nil, err
	}

	// 校验当前租户下可授权的有效角色 ID
	var validRoles []model.Role
	if err := s.svcCtx.DB.WithContext(ctx).Where("id IN ? AND is_deleted = 0", req.RoleIds).Find(&validRoles).Error; err != nil {
		logger.Component("system.role").Error(ctx, "query valid roles for grant failed",
			logger.Event("system.role.grant_query.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "query roles failed")
	}
	validRoleIDs := make([]int64, 0, len(validRoles))
	for _, r := range validRoles {
		validRoleIDs = append(validRoleIDs, r.ID.Int64())
	}
	if len(validRoleIDs) == 0 {
		return &systemv1.GrantRoleMenusResponse{Success: false}, nil
	}

	err := s.executeWithRBACOutbox(ctx, "grant_role_menus", validRoleIDs, nil, func(tx *gorm.DB) error {
		if err := tx.Where("role_id IN ?", validRoleIDs).Delete(&model.RoleMenu{}).Error; err != nil {
			return err
		}
		if len(req.MenuIds) == 0 {
			return nil
		}

		seenMenus := make(map[int64]struct{}, len(req.MenuIds))
		uniqueMenus := make([]int64, 0, len(req.MenuIds))
		for _, mid := range req.MenuIds {
			if mid > 0 {
				if _, ok := seenMenus[mid]; !ok {
					seenMenus[mid] = struct{}{}
					uniqueMenus = append(uniqueMenus, mid)
				}
			}
		}
		if len(uniqueMenus) == 0 {
			return nil
		}

		records := make([]model.RoleMenu, 0, len(validRoleIDs)*len(uniqueMenus))
		for _, rid := range validRoleIDs {
			for _, mid := range uniqueMenus {
				records = append(records, model.RoleMenu{
					ID:     snowflake.ID(snowflake.GenID()),
					RoleID: snowflake.ID(rid),
					MenuID: snowflake.ID(mid),
				})
			}
		}
		return tx.Create(&records).Error
	})
	if err != nil {
		logger.Component("system.role").Error(ctx, "grant role menus failed",
			logger.Event("system.role.grant_menus.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "grant role menus failed")
	}

	s.invalidateRBACActorScope(ctx, tenant.FromTenant(ctx))
	return &systemv1.GrantRoleMenusResponse{Success: true}, nil
}

// GetRoleMenuIds 查询指定角色已分配的菜单与按钮主键 ID 列表。
func (s *SystemServer) GetRoleMenuIds(ctx context.Context, req *systemv1.GetRoleMenuIdsRequest) (*systemv1.GetRoleMenuIdsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if req == nil || req.RoleId <= 0 {
		return nil, status.Error(codes.InvalidArgument, "role_id must be greater than 0")
	}
	actor, err := s.currentActor(ctx)
	if err != nil {
		return nil, err
	}
	admin := isSuperAdmin(strings.Join(actor.Roles, ","))
	if !admin && !hasPermission(actor.Permissions, "role:grant") {
		return nil, status.Error(codes.PermissionDenied, "无权查询角色授权菜单")
	}

	var role model.Role
	if err := s.svcCtx.DB.WithContext(ctx).Where("id = ? AND is_deleted = 0", req.RoleId).First(&role).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, i18n.Text(ctx, "角色不存在", "Role not found"))
		}
		logger.Component("system.role").Error(ctx, "query role for menu ids failed",
			logger.Event("system.role.menu_ids_role_query.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "查询角色失败")
	}

	var roleMenus []model.RoleMenu
	if err := s.svcCtx.DB.WithContext(ctx).Where("role_id = ?", req.RoleId).Find(&roleMenus).Error; err != nil {
		logger.Component("system.role").Error(ctx, "query role_menu failed",
			logger.Event("system.role.role_menu_query.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "查询角色菜单关联失败")
	}
	rawMenuIDs := extractMenuIDs(roleMenus)
	if len(rawMenuIDs) == 0 {
		return &systemv1.GetRoleMenuIdsResponse{MenuIds: []int64{}}, nil
	}

	var validMenus []model.Menu
	if err := s.svcCtx.DB.WithContext(ctx).Model(&model.Menu{}).
		Select("id").
		Where("id IN ? AND is_deleted = 0", rawMenuIDs).
		Order("id asc").
		Find(&validMenus).Error; err != nil {
		logger.Component("system.role").Error(ctx, "query valid menus for role failed",
			logger.Event("system.role.valid_menus_query.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "查询有效菜单失败")
	}

	menuIDs := make([]int64, 0, len(validMenus))
	seen := make(map[int64]struct{}, len(validMenus))
	for _, m := range validMenus {
		id := m.ID.Int64()
		if id > 0 {
			if _, ok := seen[id]; !ok {
				seen[id] = struct{}{}
				menuIDs = append(menuIDs, id)
			}
		}
	}
	return &systemv1.GetRoleMenuIdsResponse{MenuIds: menuIDs}, nil
}

// GrantRoleDataScope 为指定角色设置行级数据权限类型与自定义部门 ID 集合。
func (s *SystemServer) GrantRoleDataScope(ctx context.Context, req *systemv1.GrantRoleDataScopeRequest) (*systemv1.GrantRoleDataScopeResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if req == nil || req.RoleId <= 0 {
		return nil, status.Error(codes.InvalidArgument, "role_id must be greater than 0")
	}
	actor, err := s.currentActor(ctx)
	if err != nil {
		return nil, err
	}
	if !isSuperAdmin(strings.Join(actor.Roles, ",")) {
		return nil, status.Error(codes.PermissionDenied, "仅管理员可修改角色数据范围")
	}
	if req.DataScopeType < 1 || req.DataScopeType > 5 {
		return nil, status.Error(codes.InvalidArgument, "数据权限类型必须为 1 到 5")
	}

	var existing model.Role
	if err := s.svcCtx.DB.WithContext(ctx).Where("id = ? AND is_deleted = 0", req.RoleId).First(&existing).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, i18n.Text(ctx, "角色不存在", "Role not found"))
		}
		return nil, status.Error(codes.Internal, "query role failed")
	}

	dsType := int(req.DataScopeType)
	deptIDsStr := ""
	if req.DataScopeType == int32(database.DataScopeCustom) {
		uniqueDeptIDs := make([]int64, 0, len(req.DeptIds))
		deptStrParts := make([]string, 0, len(req.DeptIds))
		seen := make(map[int64]struct{}, len(req.DeptIds))
		for _, did := range req.DeptIds {
			if did <= 0 {
				return nil, status.Error(codes.InvalidArgument, "自定义部门ID无效")
			}
			if _, ok := seen[did]; !ok {
				seen[did] = struct{}{}
				uniqueDeptIDs = append(uniqueDeptIDs, did)
				deptStrParts = append(deptStrParts, strconv.FormatInt(did, 10))
			}
		}
		if len(uniqueDeptIDs) == 0 {
			return nil, status.Error(codes.InvalidArgument, "自定义数据权限必须至少选择一个有效部门")
		}
		var deptCount int64
		if err := s.svcCtx.DB.WithContext(ctx).Model(&model.Dept{}).
			Where("id IN ? AND is_deleted = 0", uniqueDeptIDs).
			Count(&deptCount).Error; err != nil {
			logger.Component("system.role").Error(ctx, "check custom datascope depts failed",
				logger.Event("system.role.datascope_depts_check.failed"),
				logger.Err(err),
			)
			return nil, status.Error(codes.Internal, "查询部门失败")
		}
		if deptCount != int64(len(uniqueDeptIDs)) {
			return nil, status.Error(codes.InvalidArgument, "自定义数据权限包含不存在或非当前租户的部门")
		}
		deptIDsStr = strings.Join(deptStrParts, ",")
	}

	updates := map[string]any{
		"data_scope_type":     dsType,
		"data_scope_dept_ids": deptIDsStr,
	}
	if err := s.executeWithRBACOutbox(ctx, "grant_role_datascope", []int64{req.RoleId}, nil, func(tx *gorm.DB) error {
		return tx.Model(&model.Role{}).Where("id = ? AND is_deleted = 0", req.RoleId).Updates(updates).Error
	}); err != nil {
		logger.Component("system.role").Error(ctx, "grant role data scope failed",
			logger.Event("system.role.grant_datascope.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "grant role data scope failed")
	}

	s.invalidateRBACActorScope(ctx, tenant.FromTenant(ctx))
	return &systemv1.GrantRoleDataScopeResponse{Success: true}, nil
}

func parseRoleIDList(raw string) []int64 {
	ids, _ := snowflake.ParseIDList(raw, snowflake.WithDedup(), snowflake.WithSkipInvalid())
	return snowflake.IDsToInt64(ids)
}

func normalizeCSVWhitespace(raw string) string {
	if strings.TrimSpace(raw) == "" {
		return ""
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return strings.Join(out, ",")
}

func isPostgresDB(db *gorm.DB) bool {
	return db != nil && db.Dialector != nil && db.Dialector.Name() == database.DriverPostgres
}

// pgTextArray 构造 PostgreSQL text[] 字面量参数，匹配 string_to_array(role_id, ',') GIN 索引。
type pgTextArray []int64

func (a pgTextArray) Value() (driver.Value, error) {
	if len(a) == 0 {
		return "{}", nil
	}
	var b strings.Builder
	b.WriteByte('{')
	for i, id := range a {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.FormatInt(id, 10))
	}
	b.WriteByte('}')
	return b.String(), nil
}

func extractMenuIDs(roleMenus []model.RoleMenu) []int64 {
	ids := make([]int64, 0, len(roleMenus))
	seen := make(map[int64]struct{}, len(roleMenus))
	for _, rm := range roleMenus {
		id := rm.MenuID.Int64()
		if id > 0 {
			if _, exists := seen[id]; !exists {
				seen[id] = struct{}{}
				ids = append(ids, id)
			}
		}
	}
	return ids
}

// validateRoleParent 校验父角色在当前租户存在且未删除，并防止将父角色设为自身或后代角色形成环。
func (s *SystemServer) validateRoleParent(ctx context.Context, selfID, parentID int64) error {
	if parentID <= 0 {
		return nil
	}
	if selfID > 0 && parentID == selfID {
		return status.Error(codes.InvalidArgument, "上级角色不能选择当前角色自身")
	}
	var roles []model.Role
	if err := s.svcCtx.DB.WithContext(ctx).
		Select("id", "parent_id").
		Where("is_deleted = 0").
		Find(&roles).Error; err != nil {
		logger.Component("system.role").Error(ctx, "query roles for parent check failed",
			logger.Event("system.role.parent_check.failed"),
			logger.Err(err),
		)
		return status.Error(codes.Internal, "查询上级角色失败")
	}
	parentMap := make(map[int64]int64, len(roles))
	for _, r := range roles {
		parentMap[r.ID.Int64()] = r.ParentID.Int64()
	}
	if _, ok := parentMap[parentID]; !ok {
		return status.Error(codes.InvalidArgument, "上级角色不存在或不属于当前租户")
	}
	if selfID > 0 {
		visited := make(map[int64]struct{}, len(roles))
		curr := parentID
		for curr > 0 {
			if curr == selfID {
				return status.Error(codes.InvalidArgument, "上级角色不能为当前角色或其下级角色")
			}
			if _, seen := visited[curr]; seen {
				return status.Error(codes.InvalidArgument, "角色层级存在循环引用")
			}
			visited[curr] = struct{}{}
			next, exists := parentMap[curr]
			if !exists {
				break
			}
			curr = next
		}
	}
	return nil
}
