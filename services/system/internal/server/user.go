package server

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/go-blade/api/events"
	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	vpnv1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/cache"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/mq"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/system/internal/model"
	"github.com/go-blade/services/system/internal/svc"
	"golang.org/x/crypto/bcrypt"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

const (
	vpnMenuGroupPath         = "/vpn"
	commerceMenuGroupPath    = "/commerce"
	commerceOpsMenuGroupPath = "/commerce-ops"
)

// GetUser 查询用户详情及关联的权限信息。
func (s *SystemServer) GetUser(ctx context.Context, req *systemv1.GetUserRequest) (*systemv1.GetUserResponse, error) {
	if req == nil || req.UserId <= 0 {
		return nil, status.Errorf(codes.InvalidArgument, "user_id must be greater than 0")
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if pkgrpc.MachineCaller(ctx) == "vpn" && jwt.FromClaims(ctx) == nil {
		if !req.IdentityOnly {
			return nil, status.Error(codes.PermissionDenied, "机器身份仅可核验买家归属")
		}
		var user model.User
		err := s.svcCtx.DB.WithContext(ctx).Select("id", "tenant_id", "dept_id", "status").
			Where("id = ? AND tenant_id = ? AND status = 1 AND is_deleted = 0", req.UserId, tenant.FromTenant(ctx)).Take(&user).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "买家不存在")
		}
		if err != nil {
			return nil, status.Error(codes.Unavailable, "买家归属暂不可核验")
		}
		return &systemv1.GetUserResponse{User: &systemv1.UserInfo{Id: user.ID.Int64(), DeptId: user.DeptID.Int64(), TenantId: user.TenantID, Status: int32(user.Status)}}, nil
	}

	snap, err := s.getUserSnapshot(ctx, req.UserId, req.IdentityOnly)
	if err != nil {
		return nil, err
	}
	return &systemv1.GetUserResponse{
		User:           snap.User,
		Roles:          snap.Roles,
		Permissions:    snap.Permissions,
		DataScopeTypes: snap.DataScopeTypes,
	}, nil
}

func (s *SystemServer) getUserSnapshot(ctx context.Context, userID int64, identityOnly bool) (svc.RBACActorSnapshot, error) {
	tid := tenant.FromTenant(ctx)
	uidKey := strconv.FormatInt(userID, 10)
	var snap svc.RBACActorSnapshot
	var err error
	if s.rbacActorCache != nil && tid != "" {
		if identityOnly {
			var hit bool
			snap, hit, err = s.rbacActorCache.GetInScope(ctx, tid, uidKey)
			if err == nil && hit {
				snap = svc.CloneRBACActorSnapshot(snap)
				if snap.User == nil || snap.User.GetStatus() != 1 {
					return svc.RBACActorSnapshot{}, status.Error(codes.PermissionDenied, "账号已被冻结")
				}
				snap.Permissions = nil
				return snap, nil
			}
			if !errors.Is(err, cache.ErrNotFound) {
				snap, err = s.loadUserSnapshotFromDB(ctx, userID, true)
			}
		} else {
			snap, err = s.rbacActorCache.GetOrLoadInScopeWithGeneration(ctx, tid, uidKey, 45*time.Second, func(loadCtx context.Context) (svc.RBACActorSnapshot, error) {
				return s.loadUserSnapshotFromDB(loadCtx, userID, false)
			})
			if err == nil {
				snap = svc.CloneRBACActorSnapshot(snap)
			}
		}
	} else {
		snap, err = s.loadUserSnapshotFromDB(ctx, userID, identityOnly)
	}
	if errors.Is(err, cache.ErrNotFound) {
		return svc.RBACActorSnapshot{}, status.Error(codes.NotFound, i18n.Text(ctx, "用户不存在", "User not found"))
	}
	if err != nil {
		return svc.RBACActorSnapshot{}, err
	}
	if snap.User == nil || snap.User.GetStatus() != 1 {
		return svc.RBACActorSnapshot{}, status.Error(codes.PermissionDenied, "账号已被冻结")
	}
	if identityOnly {
		snap.Permissions = nil
	}
	return snap, nil
}

func (s *SystemServer) loadUserSnapshotFromDB(ctx context.Context, userID int64, identityOnly bool) (svc.RBACActorSnapshot, error) {
	ctx = database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})
	var user model.User
	err := s.svcCtx.DB.WithContext(ctx).Where("id = ? AND is_deleted = 0", userID).First(&user).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return svc.RBACActorSnapshot{}, cache.ErrNotFound
		}
		logger.Component("system.user").Error(ctx, "query user failed",
			logger.Event("system.user.get.failed"),
			logger.Err(err),
		)
		return svc.RBACActorSnapshot{}, status.Error(codes.Internal, "query user failed")
	}

	if user.Status != 1 {
		return svc.RBACActorSnapshot{
			User: &systemv1.UserInfo{
				Id:       user.ID.Int64(),
				TenantId: user.TenantID,
				Status:   int32(user.Status),
			},
		}, nil
	}

	roleIDs := parseRoleIDList(user.RoleID)
	var roles []string
	var permissions []string
	var dataScopeTypes []int32
	var customScopeDeptIDs []int64

	if len(roleIDs) > 0 {
		var roleModels []model.Role
		if err := s.svcCtx.DB.WithContext(ctx).Where("tenant_id = ? AND id IN ? AND status = 1 AND is_deleted = 0", user.TenantID, roleIDs).Order("sort asc, id asc").Find(&roleModels).Error; err != nil {
			logger.Component("system.user").Error(ctx, "query user roles failed",
				logger.Event("system.user.roles_query.failed"),
				logger.Err(err),
			)
			return svc.RBACActorSnapshot{}, status.Error(codes.Internal, "query roles failed")
		}
		validRoleIDs := make([]int64, 0, len(roleModels))
		for _, r := range roleModels {
			validRoleIDs = append(validRoleIDs, r.ID.Int64())
			dataScopeTypes = append(dataScopeTypes, int32(r.DataScopeType))
			if r.DataScopeType == int(database.DataScopeCustom) {
				customScopeDeptIDs = append(customScopeDeptIDs, parseRoleIDList(r.DataScopeDeptIDs)...)
			}
			if alias := strings.TrimSpace(r.RoleAlias); alias != "" {
				roles = append(roles, alias)
			}
		}
		if identityOnly {
			return svc.RBACActorSnapshot{
				User:               toUserInfo(&user),
				Roles:              roles,
				DataScopeTypes:     dataScopeTypes,
				CustomScopeDeptIDs: customScopeDeptIDs,
			}, nil
		}

		if len(validRoleIDs) > 0 {
			var btnMenus []model.Menu
			roleMenuSubQuery := s.svcCtx.DB.Model(&model.RoleMenu{}).Select("menu_id").Where("role_id IN ?", validRoleIDs)
			if err := s.svcCtx.DB.WithContext(ctx).
				Where("id IN (?) AND category = 2 AND status = 1 AND is_deleted = 0", roleMenuSubQuery).
				Order("sort asc, id asc").
				Find(&btnMenus).Error; err != nil {
				logger.Component("system.user").Error(ctx, "query button permissions failed",
					logger.Event("system.user.permissions_query.failed"),
					logger.Err(err),
				)
				return svc.RBACActorSnapshot{}, status.Error(codes.Internal, "query permissions failed")
			}
			var excludedMenus map[int64]bool
			if len(btnMenus) > 0 && user.TenantID != tenant.DefaultTenantID {
				var exErr error
				excludedMenus, exErr = s.loadPlatformExclusiveMenuIDs(ctx)
				if exErr != nil {
					return svc.RBACActorSnapshot{}, exErr
				}
			}
			seen := make(map[string]struct{}, len(btnMenus))
			for _, m := range btnMenus {
				if user.TenantID != tenant.DefaultTenantID && (excludedMenus[m.ID.Int64()] || isPlatformExclusiveMenuItem(m)) {
					continue
				}
				act := strings.TrimSpace(m.Action)
				if act != "" && (act != vpnv1.PermissionAccountBind || user.TenantID == tenant.DefaultTenantID) {
					if _, exists := seen[act]; !exists {
						seen[act] = struct{}{}
						permissions = append(permissions, act)
					}
				}
			}
		}
	}

	return svc.RBACActorSnapshot{
		User:               toUserInfo(&user),
		Roles:              roles,
		Permissions:        permissions,
		DataScopeTypes:     dataScopeTypes,
		CustomScopeDeptIDs: customScopeDeptIDs,
	}, nil
}

func (s *SystemServer) invalidateRBACActorUsers(ctx context.Context, tenantID string, userIDs ...int64) {
	if s == nil || s.rbacActorCache == nil || strings.TrimSpace(tenantID) == "" || len(userIDs) == 0 {
		return
	}
	if len(userIDs) > 20 {
		_ = s.rbacActorCache.InvalidateScope(ctx, tenantID)
		return
	}
	seen := make(map[int64]struct{}, len(userIDs))
	for _, uid := range userIDs {
		if uid <= 0 {
			continue
		}
		if _, ok := seen[uid]; ok {
			continue
		}
		seen[uid] = struct{}{}
		_ = s.rbacActorCache.InvalidateKeyInScope(ctx, tenantID, strconv.FormatInt(uid, 10))
	}
}

func (s *SystemServer) invalidateRBACActorScope(ctx context.Context, tenantID string) {
	if s == nil || s.rbacActorCache == nil || strings.TrimSpace(tenantID) == "" {
		return
	}
	_ = s.rbacActorCache.InvalidateScope(ctx, tenantID)
}

func (s *SystemServer) invalidateRBACActorAll(ctx context.Context) {
	if s == nil || s.rbacActorCache == nil {
		return
	}
	_ = s.rbacActorCache.InvalidateAll(ctx)
}

// GetUserRoutes 获取当前用户的菜单树与按钮权限列表。
func (s *SystemServer) GetUserRoutes(ctx context.Context, req *systemv1.GetUserRoutesRequest) (*systemv1.GetUserRoutesResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if req == nil {
		return &systemv1.GetUserRoutesResponse{}, nil
	}

	roleIDStr := ""
	if req.UserId > 0 {
		var user model.User
		if err := s.svcCtx.DB.WithContext(ctx).Where("id = ? AND is_deleted = 0", req.UserId).First(&user).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return &systemv1.GetUserRoutesResponse{}, nil
			}
			logger.Component("system.user").Error(ctx, "query user for routes failed",
				logger.Event("system.user.routes_user_query.failed"),
				logger.Err(err),
			)
			return nil, status.Error(codes.Internal, "query user routes failed")
		}
		if user.Status != 1 {
			return nil, status.Error(codes.PermissionDenied, "账号已被冻结")
		}
		roleIDStr = user.RoleID
	} else {
		roleIDStr = strings.TrimSpace(req.RoleIds)
	}

	roleIDs := parseRoleIDList(roleIDStr)
	if len(roleIDs) == 0 {
		return &systemv1.GetUserRoutesResponse{}, nil
	}

	// 先过滤出当前租户下未删除的有效角色 ID，确保多租户角色边界严密
	var validRoles []model.Role
	if err := s.svcCtx.DB.WithContext(ctx).Where("id IN ? AND status = 1 AND is_deleted = 0", roleIDs).Find(&validRoles).Error; err != nil {
		logger.Component("system.user").Error(ctx, "query valid roles for routes failed",
			logger.Event("system.user.routes_roles_query.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "query valid roles failed")
	}
	validRoleIDs := make([]int64, 0, len(validRoles))
	admin := false
	for _, r := range validRoles {
		validRoleIDs = append(validRoleIDs, r.ID.Int64())
		admin = admin || isSuperAdmin(r.RoleAlias)
	}
	if len(validRoleIDs) == 0 {
		return &systemv1.GetUserRoutesResponse{}, nil
	}

	var roleMenus []model.RoleMenu
	if err := s.svcCtx.DB.WithContext(ctx).Where("role_id IN ?", validRoleIDs).Find(&roleMenus).Error; err != nil {
		logger.Component("system.user").Error(ctx, "query role_menu for routes failed",
			logger.Event("system.user.routes_role_menu_query.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "query role menus failed")
	}

	menuIDs := extractMenuIDs(roleMenus)
	if len(menuIDs) == 0 {
		return &systemv1.GetUserRoutesResponse{}, nil
	}

	var menus []model.Menu
	if err := s.svcCtx.DB.WithContext(ctx).Where("id IN ? AND status = 1 AND is_deleted = 0", menuIDs).Order("sort asc, id asc").Find(&menus).Error; err != nil {
		logger.Component("system.user").Error(ctx, "query menus for routes failed",
			logger.Event("system.user.routes_menus_query.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "query menus failed")
	}

	isPlatformTenant := tenant.FromTenant(ctx) == tenant.DefaultTenantID
	var excludedMenus map[int64]bool
	if !isPlatformTenant {
		var exErr error
		excludedMenus, exErr = s.loadPlatformExclusiveMenuIDs(ctx)
		if exErr != nil {
			return nil, exErr
		}
	}

	var protoRoutes []*systemv1.MenuInfo
	var buttons []string
	seenBtn := make(map[string]struct{})
	for _, m := range menus {
		if m.Category == 2 {
			if !isPlatformTenant && (excludedMenus[m.ID.Int64()] || isPlatformExclusiveMenuItem(m)) {
				continue
			}
			act := strings.TrimSpace(m.Action)
			if act != "" && (act != vpnv1.PermissionAccountBind || isPlatformTenant) {
				if _, exists := seenBtn[act]; !exists {
					seenBtn[act] = struct{}{}
					buttons = append(buttons, act)
				}
			}
		}
	}
	for _, menu := range menus {
		if menu.Category != 1 {
			continue
		}
		if !isPlatformTenant && (excludedMenus[menu.ID.Int64()] || isPlatformExclusiveMenuItem(menu)) {
			continue
		}
		if menu.Path == vpnMenuGroupPath && menu.ParentID == 0 && menu.Component == "Layout" && menu.Action == "" {
			continue
		}
		if isCommerceMenuGroupPath(menu.Path) && menu.ParentID == 0 && menu.Component == "Layout" && menu.Action == "" {
			continue
		}
		if action := commercev1.SelfServiceMenuPermission(menu.Path); action != "" && !admin && !hasPermission(buttons, action) {
			continue
		}
		if menu.Path == vpnv1.PanelMenuPath && (!isPlatformTenant || !slices.Contains(buttons, vpnv1.PermissionPanelView)) {
			continue
		}
		if menu.Path == vpnv1.AccountMenuPath && !slices.Contains(buttons, vpnv1.PermissionAccountView) && !slices.Contains(buttons, vpnv1.PermissionAccountBind) &&
			!slices.ContainsFunc(buttons, vpnv1.IsAccountManagementPermission) {
			continue
		}
		if menu.Path == vpnv1.PlanMenuPath && !slices.Contains(buttons, vpnv1.PermissionPlanView) && !slices.Contains(buttons, vpnv1.PermissionPlanCreate) {
			continue
		}
		if (menu.Path == vpnv1.SettingsMenuPath && !slices.Contains(buttons, vpnv1.PermissionSettingsView)) ||
			(menu.Path == commercev1.SettingsMenuPath && !slices.Contains(buttons, commercev1.PermissionSettingsView)) ||
			(menu.Path == commercev1.PaymentSettingsMenuPath && !slices.Contains(buttons, commercev1.PermissionPaymentSettingsView)) {
			continue
		}
		protoRoutes = append(protoRoutes, toMenuInfo(&menu))
	}
	if !isPlatformTenant {
		protoRoutes = pruneEmptyBaseMenuGroup(protoRoutes)
	}

	protoRoutes, err := s.includeVPNMenuGroup(ctx, protoRoutes)
	if err != nil {
		return nil, err
	}
	protoRoutes, err = s.includeCommerceMenuGroups(ctx, protoRoutes)
	if err != nil {
		return nil, err
	}
	if req.GetTopMenuId() > 0 {
		filteredRoutes, err := s.filterRoutesByTopMenu(ctx, req.GetTopMenuId(), protoRoutes)
		if err != nil {
			return nil, err
		}
		protoRoutes = filteredRoutes
	}

	return &systemv1.GetUserRoutesResponse{
		Routes:  protoRoutes,
		Buttons: buttons,
	}, nil
}

// includeVPNMenuGroup 为已通过权限过滤的 VPN 子菜单补齐导航目录。
func (s *SystemServer) includeVPNMenuGroup(ctx context.Context, routes []*systemv1.MenuInfo) ([]*systemv1.MenuInfo, error) {
	var parents []int64
	for _, route := range routes {
		if route.GetParentId() > 0 && strings.HasPrefix(route.GetPath(), vpnMenuGroupPath+"/") {
			parents = append(parents, route.GetParentId())
		}
	}
	if len(parents) == 0 {
		return routes, nil
	}

	var group model.Menu
	result := s.svcCtx.DB.WithContext(ctx).
		Where("id IN ? AND path = ? AND parent_id = 0 AND component = 'Layout' AND category = 1 AND action = '' AND status = 1 AND is_deleted = 0", parents, vpnMenuGroupPath).
		Limit(1).Find(&group)
	if result.Error != nil {
		logger.Component("system.user").Error(ctx, "query VPN menu group failed",
			logger.Event("system.user.vpn_menu_group.failed"),
			logger.Err(result.Error),
		)
		return nil, status.Error(codes.Internal, "query VPN menu group failed")
	}
	if result.RowsAffected == 0 {
		return routes, nil
	}
	routes = append(routes, toMenuInfo(&group))
	sortMenuInfos(routes)
	return routes, nil
}

func isCommerceMenuGroupPath(path string) bool {
	return path == commerceMenuGroupPath || path == commerceOpsMenuGroupPath
}

func sortMenuInfos(routes []*systemv1.MenuInfo) {
	slices.SortFunc(routes, func(a, b *systemv1.MenuInfo) int {
		if order := cmp.Compare(a.GetSort(), b.GetSort()); order != 0 {
			return order
		}
		return cmp.Compare(a.GetId(), b.GetId())
	})
}

// includeCommerceMenuGroups 为已通过权限过滤的商城与商城运营子菜单按需补齐顶级导航目录，避免暴露空分组。
func (s *SystemServer) includeCommerceMenuGroups(ctx context.Context, routes []*systemv1.MenuInfo) ([]*systemv1.MenuInfo, error) {
	seenParent := make(map[int64]struct{})
	seenRoute := make(map[int64]struct{}, len(routes))
	parents := make([]int64, 0, 2)
	for _, route := range routes {
		if route == nil {
			continue
		}
		seenRoute[route.GetId()] = struct{}{}
		pid := route.GetParentId()
		if pid > 0 {
			if _, ok := seenParent[pid]; !ok {
				seenParent[pid] = struct{}{}
				parents = append(parents, pid)
			}
		}
	}
	if len(parents) == 0 {
		return routes, nil
	}

	var groups []model.Menu
	if err := s.svcCtx.DB.WithContext(ctx).
		Where(
			"id IN ? AND path IN ? AND parent_id = 0 AND component = 'Layout' AND category = 1 AND (action = '' OR action IS NULL) AND status = 1 AND is_deleted = 0",
			parents,
			[]string{commerceMenuGroupPath, commerceOpsMenuGroupPath},
		).
		Order("sort asc, id asc").
		Find(&groups).Error; err != nil {
		logger.Component("system.user").Error(ctx, "query commerce menu groups failed",
			logger.Event("system.user.commerce_menu_groups.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "query commerce menu groups failed")
	}
	if len(groups) == 0 {
		return routes, nil
	}
	for i := range groups {
		gid := groups[i].ID.Int64()
		if _, exists := seenRoute[gid]; exists {
			continue
		}
		seenRoute[gid] = struct{}{}
		routes = append(routes, toMenuInfo(&groups[i]))
	}
	sortMenuInfos(routes)
	return routes, nil
}

// ListUsers 分页查询系统用户列表。
func (s *SystemServer) ListUsers(ctx context.Context, req *systemv1.ListUsersRequest) (*systemv1.ListUsersResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	current, size := normalizePage(req.GetCurrent(), req.GetSize())

	actor, actorCtx, err := s.currentIdentityActorWithScope(ctx)
	if err != nil {
		return nil, err
	}
	scopedCtx, scopeErr := s.resolveUserDataScopeForActor(actorCtx, actor)
	if scopeErr != nil {
		return nil, scopeErr
	}
	query := s.svcCtx.DB.WithContext(scopedCtx).Model(&model.User{}).Where("tenant_id = ? AND is_deleted = 0", actor.GetUser().GetTenantId())
	if acc := strings.TrimSpace(req.GetAccount()); acc != "" {
		query = query.Where("account LIKE ?", "%"+acc+"%")
	}
	if rn := strings.TrimSpace(req.GetRealName()); rn != "" {
		query = query.Where("real_name LIKE ?", "%"+rn+"%")
	}
	if req.GetDeptId() > 0 {
		query = query.Where("dept_id = ?", req.GetDeptId())
	}

	var total int64
	if err := query.Count(&total).Error; err != nil {
		logger.Component("system.user").Error(ctx, "count users failed",
			logger.Event("system.user.count.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "count users failed")
	}

	var users []model.User
	offset := int((current - 1) * size)
	if err := query.Order("id desc").Offset(offset).Limit(int(size)).Find(&users).Error; err != nil {
		logger.Component("system.user").Error(ctx, "list users failed",
			logger.Event("system.user.list.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "list users failed")
	}

	records := make([]*systemv1.UserInfo, 0, len(users))
	for i := range users {
		records = append(records, toUserInfo(&users[i]))
	}
	if req.GetIncludeTranslations() {
		if err := s.attachUserTranslations(scopedCtx, records); err != nil {
			return nil, err
		}
	}

	return &systemv1.ListUsersResponse{
		Records: records,
		Total:   total,
		Size:    size,
		Current: current,
	}, nil
}

// SaveUser 新增或更新系统用户。
func (s *SystemServer) SaveUser(ctx context.Context, req *systemv1.SaveUserRequest) (*systemv1.SaveUserResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request cannot be nil")
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	actor, actorCtx, actorErr := s.currentActorWithScope(ctx)
	if actorErr != nil {
		return nil, actorErr
	}
	action := "user:add"
	if req.Id > 0 {
		action = "user:edit"
	}
	if !isSuperAdmin(strings.Join(actor.Roles, ",")) && !hasPermission(actor.Permissions, action) {
		return nil, status.Error(codes.PermissionDenied, "无权维护用户")
	}
	roleIDs, err := s.validateUserRolesWithActor(ctx, actor, req.Id, req.RoleId)
	if err != nil {
		return nil, err
	}
	if err := s.validateUserRelations(ctx, req); err != nil {
		return nil, err
	}

	if req.Id == 0 {
		email, err := normalizeUserEmail(req.Email)
		if err != nil {
			return nil, err
		}
		account := strings.TrimSpace(req.Account)
		if !s.svcCtx.Config.LegacyUserIdentity {
			if email == "" {
				return nil, status.Error(codes.InvalidArgument, "邮箱不能为空")
			}
			account = email
		}
		if account == "" {
			return nil, status.Error(codes.InvalidArgument, "account cannot be empty")
		}
		if err := s.validateUserUniqueness(ctx, 0, account, email); err != nil {
			return nil, err
		}
		scopedCtx, scopeErr := s.resolveUserDataScopeForActor(actorCtx, actor)
		if scopeErr != nil {
			return nil, scopeErr
		}
		if err := validateUserDestination(scopedCtx, 0, 0, req.DeptId); err != nil {
			return nil, err
		}
		var dupCount int64
		if err := s.svcCtx.DB.WithContext(ctx).Model(&model.User{}).Where("account = ? AND is_deleted = 0", account).Count(&dupCount).Error; err != nil {
			logger.Component("system.user").Error(ctx, "check duplicate user account failed",
				logger.Event("system.user.dup_account_check.failed"),
				logger.Err(err),
			)
			return nil, status.Error(codes.Internal, "check user account failed")
		}
		if dupCount > 0 {
			return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.DataAlreadyExist, "该登录账号已存在，请勿重复创建"))
		}
		rawPwd := strings.TrimSpace(req.Password)
		if rawPwd == "" {
			rawPwd = s.resolveTenantInitPassword(ctx)
		}
		hashed, err := bcrypt.GenerateFromPassword([]byte(rawPwd), bcrypt.DefaultCost)
		if err != nil {
			logger.Component("system.user").Error(ctx, "bcrypt password failed",
				logger.Event("system.user.hash_password.failed"),
				logger.Err(err),
			)
			return nil, status.Error(codes.Internal, "hash password failed")
		}

		userStatus := int(req.Status)
		if userStatus == 0 {
			userStatus = 1
		}

		user := model.User{
			ID:       snowflake.ID(snowflake.GenID()),
			Account:  account,
			Password: string(hashed),
			Name:     strings.TrimSpace(req.Name),
			RealName: strings.TrimSpace(req.RealName),
			Avatar:   strings.TrimSpace(req.Avatar),
			Email:    email,
			Phone:    strings.TrimSpace(req.Phone),
			DeptID:   snowflake.ID(req.DeptId),
			PostID:   normalizeCSVWhitespace(req.PostId),
			RoleID:   roleIDs,
			Status:   userStatus,
		}
		if err := s.executeWithRBACOutbox(ctx, "save_user", nil, []int64{user.ID.Int64()}, func(tx *gorm.DB) error {
			return tx.Create(&user).Error
		}); err != nil {
			if isUniqueConstraintErr(err) {
				return nil, userUniqueWriteError(err)
			}
			logger.Component("system.user").Error(ctx, "create user failed",
				logger.Event("system.user.create.failed"),
				logger.Err(err),
			)
			return nil, status.Error(codes.Internal, "create user failed")
		}
		s.invalidateRBACActorUsers(ctx, tenant.FromTenant(ctx), user.ID.Int64())
		return &systemv1.SaveUserResponse{Id: user.ID.Int64()}, nil
	}

	var existing model.User
	if err := s.svcCtx.DB.WithContext(ctx).Where("id = ? AND is_deleted = 0", req.Id).First(&existing).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, i18n.Text(ctx, "用户不存在", "User not found"))
		}
		logger.Component("system.user").Error(ctx, "query user for update failed",
			logger.Event("system.user.update_query.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "query user failed")
	}
	if err := s.protectAdminUsersWithActor(ctx, actor, []int64{existing.ID.Int64()}); err != nil {
		return nil, err
	}
	scopedCtx, scopeErr := s.resolveUserDataScopeForActor(actorCtx, actor)
	if scopeErr != nil {
		return nil, scopeErr
	}
	if err := validateUserDestination(scopedCtx, req.Id, existing.DeptID.Int64(), req.DeptId); err != nil {
		return nil, err
	}
	account := strings.TrimSpace(req.Account)
	if !isSuperAdmin(jwt.FromClaims(scopedCtx).RoleName) && (strings.TrimSpace(req.Password) != "" || (account != "" && account != existing.Account)) {
		return nil, status.Error(codes.PermissionDenied, "修改登录账号需管理员权限，改密请使用专用接口")
	}

	email, err := normalizeUserEmail(req.Email)
	if err != nil {
		return nil, err
	}
	if s.svcCtx.Config.LegacyUserIdentity {
		if err := s.validateUserUniqueness(ctx, req.Id, account, email); err != nil {
			return nil, err
		}
	} else {
		if (account != "" && account != existing.Account) || (email != "" && email != existing.Email) {
			return nil, status.Error(codes.FailedPrecondition, "请通过验证流程修改登录邮箱")
		}
		email = existing.Email
	}
	updates := map[string]any{
		"name":      strings.TrimSpace(req.Name),
		"real_name": strings.TrimSpace(req.RealName),
		"phone":     strings.TrimSpace(req.Phone),
		"dept_id":   snowflake.ID(req.DeptId),
		"post_id":   normalizeCSVWhitespace(req.PostId),
		"role_id":   roleIDs,
	}
	if existing.Email != email {
		updates["email"] = email
		updates["email_revision"] = gorm.Expr("email_revision + 1")
	}
	if av := strings.TrimSpace(req.Avatar); av != "" {
		updates["avatar"] = av
	}
	if acc := account; acc != "" && acc != existing.Account {
		var dupCount int64
		if err := s.svcCtx.DB.WithContext(ctx).Model(&model.User{}).Where("account = ? AND id <> ? AND is_deleted = 0", acc, req.Id).Count(&dupCount).Error; err != nil {
			logger.Component("system.user").Error(ctx, "check duplicate user account on update failed",
				logger.Event("system.user.dup_account_update_check.failed"),
				logger.Err(err),
			)
			return nil, status.Error(codes.Internal, "check user account failed")
		}
		if dupCount > 0 {
			return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.DataAlreadyExist, "该登录账号已存在，请勿重复使用"))
		}
		updates["account"] = acc
	}
	if req.Status > 0 {
		updates["status"] = int(req.Status)
	}
	if rawPwd := strings.TrimSpace(req.Password); rawPwd != "" {
		hashed, err := bcrypt.GenerateFromPassword([]byte(rawPwd), bcrypt.DefaultCost)
		if err != nil {
			logger.Component("system.user").Error(ctx, "bcrypt password on update failed",
				logger.Event("system.user.hash_password.failed"),
				logger.Err(err),
			)
			return nil, status.Error(codes.Internal, "hash password failed")
		}
		updates["password"] = string(hashed)
	}
	if _, passwordChanged := updates["password"]; passwordChanged || (req.Status > 0 && int(req.Status) != existing.Status) || (strings.TrimSpace(req.Account) != "" && strings.TrimSpace(req.Account) != existing.Account) || existing.Email != email {
		updates["security_revision"] = gorm.Expr("security_revision + 1")
	}

	rbacAction := "save_user"
	if existing.Status == 1 && req.Status > 0 && int(req.Status) != 1 {
		rbacAction = "user_disabled"
	}
	if err := s.executeWithRBACOutbox(ctx, rbacAction, nil, []int64{req.Id}, func(tx *gorm.DB) error {
		result := tx.WithContext(scopedCtx).Model(&model.User{}).Where("id = ? AND is_deleted = 0 AND email_revision = ?", req.Id, existing.EmailRevision).Updates(updates)
		if result.Error != nil {
			return userUniqueWriteError(result.Error)
		}
		if result.RowsAffected == 0 {
			return status.Error(codes.PermissionDenied, "目标用户不在可操作范围内")
		}
		return nil
	}); err != nil {
		if code := status.Code(err); code == codes.Unknown || code == codes.Internal || code == codes.Unavailable {
			logger.Component("system.user").Error(ctx, "update user failed",
				logger.Event("system.user.update.failed"),
				logger.Err(err),
			)
		}
		return nil, err
	}

	s.invalidateRBACActorUsers(ctx, tenant.FromTenant(ctx), req.Id)
	return &systemv1.SaveUserResponse{Id: req.Id}, nil
}

// DeleteUsers 批量逻辑删除系统用户。
func (s *SystemServer) DeleteUsers(ctx context.Context, req *systemv1.DeleteUsersRequest) (*systemv1.DeleteUsersResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if req == nil || len(req.Ids) == 0 {
		return &systemv1.DeleteUsersResponse{Affected: 0}, nil
	}
	actor, actorCtx, actorErr := s.currentIdentityActorWithScope(ctx)
	if actorErr != nil {
		return nil, actorErr
	}
	if err := s.protectAdminUsersWithActor(ctx, actor, req.Ids); err != nil {
		return nil, err
	}
	scopedCtx, scopeErr := s.resolveUserDataScopeForActor(actorCtx, actor)
	if scopeErr != nil {
		return nil, scopeErr
	}

	var affected int64
	hasOutbox := s.svcCtx.MQBroker != nil && sysHasTable(s.svcCtx.DB, &mq.OutboxRecord{}, "blade_mq_outbox")
	err := s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		res := tx.WithContext(scopedCtx).Model(&model.User{}).Where("id IN ? AND is_deleted = 0", req.Ids).Updates(map[string]any{"is_deleted": 1, "email_revision": gorm.Expr("email_revision + 1"), "security_revision": gorm.Expr("security_revision + 1")})
		if res.Error != nil {
			return res.Error
		}
		affected = res.RowsAffected
		if affected > 0 && hasOutbox {
			tenantID := tenant.FromTenant(ctx)
			ev := events.RBACChangedEvent{TenantID: tenantID, Action: "delete_users", UserIDs: req.Ids}
			return mq.PublishInTx(ctx, tx, events.TopicRBACChanged, ev, mq.WithKey(tenantID))
		}
		return nil
	})
	if err != nil {
		logger.Component("system.user").Error(ctx, "delete users failed",
			logger.Event("system.user.delete.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "delete users failed")
	}
	if affected > 0 {
		s.invalidateRBACActorUsers(ctx, tenant.FromTenant(ctx), req.Ids...)
		if hasOutbox {
			s.flushOutboxOnce(ctx)
		} else {
			s.publishRBACChanged(ctx, "delete_users", nil, req.Ids)
		}
	}
	return &systemv1.DeleteUsersResponse{Affected: affected}, nil
}

// resolveTenantInitPassword 读取当前租户的系统动态参数 `account.initPassword`，未配置或为空时安全回退默认密码 `"123456"`。
func (s *SystemServer) resolveTenantInitPassword(ctx context.Context) string {
	const paramKey = "account.initPassword"
	const fallbackPwd = "123456"
	if s == nil || s.svcCtx == nil {
		return fallbackPwd
	}
	tid := tenant.FromTenant(ctx)
	loadFromDB := func(loadCtx context.Context) (string, error) {
		loadCtx = database.WithDataScope(loadCtx, database.DataScope{Type: database.DataScopeAll})
		if !sysHasTable(s.svcCtx.DB, &model.Param{}, "blade_param") {
			return "", cache.ErrNotFound
		}
		var p model.Param
		if err := s.svcCtx.DB.WithContext(loadCtx).
			Where("param_key = ? AND is_deleted = 0", paramKey).
			Order("id desc").
			First(&p).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return "", cache.ErrNotFound
			}
			return "", err
		}
		resolved := strings.TrimSpace(p.ParamValue)
		if resolved == "" {
			return "", cache.ErrNotFound
		}
		return resolved, nil
	}
	if s.svcCtx.ParamCache != nil && tid != "" {
		val, err := s.svcCtx.ParamCache.GetOrLoadInScopeWithGeneration(ctx, tid, paramKey, 0, loadFromDB)
		if err == nil && strings.TrimSpace(val) != "" {
			return strings.TrimSpace(val)
		}
		return fallbackPwd
	}
	if val, err := loadFromDB(ctx); err == nil && strings.TrimSpace(val) != "" {
		return strings.TrimSpace(val)
	}
	return fallbackPwd
}

// UpdatePassword 校验旧密码并修改当前登录用户的密码。
func (s *SystemServer) UpdatePassword(ctx context.Context, req *systemv1.UpdatePasswordRequest) (*systemv1.UpdatePasswordResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if req == nil {
		return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.RequestParamError, "请求参数不能为空"))
	}

	userID := req.GetUserId()
	if claims := jwt.FromClaims(ctx); claims != nil && claims.UserID > 0 {
		if userID <= 0 {
			userID = claims.UserID
		} else if userID != claims.UserID {
			return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.Forbidden, "仅允许修改本人登录密码"))
		}
	}
	if userID <= 0 {
		return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.RequestParamError, "用户标识不能为空"))
	}

	oldPwd := strings.TrimSpace(req.GetOldPassword())
	newPwd := strings.TrimSpace(req.GetNewPassword())
	if oldPwd == "" || newPwd == "" {
		return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.RequestParamError, "原密码与新密码不能为空"))
	}
	if len(newPwd) < 6 {
		return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.RequestParamError, "新密码长度不能少于 6 位"))
	}

	var user model.User
	if err := s.svcCtx.DB.WithContext(ctx).Where("id = ? AND is_deleted = 0", userID).First(&user).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, xerr.ToGrpcError(xerr.NewLocalizedCodeError(ctx, xerr.UserNotFound, "用户不存在", "User not found"))
		}
		logger.Component("system.user").Error(ctx, "query user for update password failed",
			logger.Event("system.user.password_query.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "query user failed")
	}

	if err := bcrypt.CompareHashAndPassword([]byte(user.Password), []byte(oldPwd)); err != nil {
		return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.PasswordError, "原密码输入错误"))
	}

	hashed, err := bcrypt.GenerateFromPassword([]byte(newPwd), bcrypt.DefaultCost)
	if err != nil {
		logger.Component("system.user").Error(ctx, "bcrypt hash new password failed",
			logger.Event("system.user.hash_password.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "hash password failed")
	}

	updated := s.svcCtx.DB.WithContext(ctx).
		Model(&model.User{}).
		Where("id = ? AND is_deleted = 0 AND password = ?", userID, user.Password).
		Updates(map[string]any{"password": string(hashed), "security_revision": gorm.Expr("security_revision + 1")})
	if updated.Error != nil {
		logger.Component("system.user").Error(ctx, "update user password failed",
			logger.Event("system.user.update_password.failed"),
			logger.Err(updated.Error),
		)
		return nil, status.Error(codes.Internal, "update password failed")
	}
	if updated.RowsAffected != 1 {
		return nil, status.Error(codes.Aborted, "密码已变化，请重新认证")
	}

	s.invalidateRBACActorUsers(ctx, tenant.FromTenant(ctx), userID)
	s.publishRBACChanged(ctx, "password_changed", nil, []int64{userID})
	return &systemv1.UpdatePasswordResponse{Success: true}, nil
}

// ResetPassword 管理员按当前租户 `account.initPassword` 动态参数（缺省 `"123456"`）批量重置用户密码。
func (s *SystemServer) ResetPassword(ctx context.Context, req *systemv1.ResetPasswordRequest) (*systemv1.ResetPasswordResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if req == nil || len(req.GetUserIds()) == 0 {
		return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.RequestParamError, "待重置的用户 ID 列表不能为空"))
	}
	actor, actorCtx, actorErr := s.currentIdentityActorWithScope(ctx)
	if actorErr != nil {
		return nil, actorErr
	}
	if err := s.protectAdminUsersWithActor(ctx, actor, req.UserIds); err != nil {
		return nil, err
	}
	scopedCtx, scopeErr := s.resolveUserDataScopeForActor(actorCtx, actor)
	if scopeErr != nil {
		return nil, scopeErr
	}

	validIDs := make([]int64, 0, len(req.GetUserIds()))
	for _, id := range req.GetUserIds() {
		if id > 0 {
			validIDs = append(validIDs, id)
		}
	}
	if len(validIDs) == 0 {
		return &systemv1.ResetPasswordResponse{Affected: 0}, nil
	}

	initPwd := s.resolveTenantInitPassword(ctx)
	hashed, err := bcrypt.GenerateFromPassword([]byte(initPwd), bcrypt.DefaultCost)
	if err != nil {
		logger.Component("system.user").Error(ctx, "bcrypt hash init password failed",
			logger.Event("system.user.hash_init_password.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "hash init password failed")
	}

	var affected int64
	hasOutbox := s.svcCtx.MQBroker != nil && sysHasTable(s.svcCtx.DB, &mq.OutboxRecord{}, "blade_mq_outbox")
	txErr := s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		res := tx.WithContext(scopedCtx).Model(&model.User{}).
			Where("id IN ? AND is_deleted = 0", validIDs).
			Updates(map[string]any{"password": string(hashed), "security_revision": gorm.Expr("security_revision + 1")})
		if res.Error != nil {
			return res.Error
		}
		affected = res.RowsAffected
		if affected > 0 && hasOutbox {
			tenantID := tenant.FromTenant(ctx)
			ev := events.RBACChangedEvent{TenantID: tenantID, Action: "reset_password", UserIDs: validIDs}
			return mq.PublishInTx(ctx, tx, events.TopicRBACChanged, ev, mq.WithKey(tenantID))
		}
		return nil
	})
	if txErr != nil {
		logger.Component("system.user").Error(ctx, "reset user passwords failed",
			logger.Event("system.user.reset_password.failed"),
			logger.Err(txErr),
		)
		return nil, status.Error(codes.Internal, "reset password failed")
	}
	if affected > 0 {
		s.invalidateRBACActorUsers(ctx, tenant.FromTenant(ctx), validIDs...)
		if hasOutbox {
			s.flushOutboxOnce(ctx)
		} else {
			s.publishRBACChanged(ctx, "reset_password", nil, validIDs)
		}
	}

	return &systemv1.ResetPasswordResponse{Affected: affected}, nil
}

func toUserInfo(u *model.User) *systemv1.UserInfo {
	return &systemv1.UserInfo{
		Id:       u.ID.Int64(),
		TenantId: u.TenantID,
		Account:  u.Account,
		Name:     u.Name,
		RealName: u.RealName,
		Email:    u.Email,
		Phone:    u.Phone,
		DeptId:   u.DeptID.Int64(),
		RoleId:   u.RoleID,
		Status:   int32(u.Status),
		PostId:   u.PostID,
		Avatar:   u.Avatar,
	}
}
