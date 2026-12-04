// Package server 实现 SystemService gRPC 服务契约。
package server

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	vpnv1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/event"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/mq"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/translation"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/system/internal/model"
	"github.com/go-blade/services/system/internal/svc"
	"github.com/zeromicro/go-zero/core/logx"
	"golang.org/x/crypto/bcrypt"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const vpnMenuGroupPath = "/vpn"
const maxPageSize = 500

// SystemServer 实现 systemv1.SystemServiceServer 与 settingsv1.SettingsServiceServer 接口契约。
type SystemServer struct {
	systemv1.UnimplementedSystemServiceServer
	settingsv1.UnimplementedSettingsServiceServer
	svcCtx              *svc.ServiceContext
	settingsReg         *settings.Registry
	settingsCallers     map[string]pkgrpc.ServiceCallerPolicy
	settingsRedis       settingRedisStore
	settingsTTL         time.Duration
	settingsInvAttempts int
	settingsInvBackoff  time.Duration
	settingsStore       managedSettingStore
	settingsCache       *settingCache
	userTranslations    *translation.Resolver[userRelationFields]
	dictCache           *dictGroupCache
}

// NewSystemServer 构造 SystemServer 实例。
func NewSystemServer(svcCtx *svc.ServiceContext, opts ...SystemServerOption) *SystemServer {
	s := &SystemServer{
		svcCtx: svcCtx,
	}
	s.initSettingsComponents(opts...)
	s.userTranslations = newUserTranslations(s)
	if svcCtx.Redis != nil {
		s.dictCache = newDictGroupCache(svcCtx.Redis)
	}
	return s
}

// GetTenant 查询指定租户的配置与元数据。
func (s *SystemServer) GetTenant(ctx context.Context, req *systemv1.GetTenantRequest) (*systemv1.GetTenantResponse, error) {
	if req == nil || strings.TrimSpace(req.TenantId) == "" {
		return nil, status.Errorf(codes.InvalidArgument, "tenant_id cannot be empty")
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	requestedTenant := strings.TrimSpace(req.TenantId)
	if caller := pkgrpc.MachineCaller(ctx); caller != "" && requestedTenant != tenant.FromTenant(ctx) {
		actor, err := s.currentActor(ctx)
		if err != nil {
			return nil, err
		}
		authPlatform := caller == "auth" && tenant.FromTenant(ctx) == tenant.DefaultTenantID && slices.Contains(actor.Roles, "administrator")
		gatewayAdmin := caller == "gateway" && actorCanRead(actor, "tenant:list")
		if !authPlatform && !gatewayAdmin {
			return nil, status.Error(codes.PermissionDenied, "无权查询其他租户信息")
		}
	}

	var t model.Tenant
	err := s.svcCtx.DB.WithContext(ctx).Where("tenant_id = ? AND is_deleted = 0", requestedTenant).First(&t).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "租户不存在")
		}
		logx.WithContext(ctx).Errorf("query tenant failed: %v", err)
		return nil, status.Error(codes.Internal, "query tenant failed")
	}

	return &systemv1.GetTenantResponse{
		Tenant: &systemv1.TenantInfo{
			Id:            t.ID.Int64(),
			TenantId:      t.TenantID,
			TenantName:    t.TenantName,
			Linkman:       t.Linkman,
			ContactNumber: t.ContactNumber,
			Address:       t.Address,
			Status:        int32(t.Status),
		},
	}, nil
}

// ListTenants 分页查询系统租户列表。
func (s *SystemServer) ListTenants(ctx context.Context, req *systemv1.ListTenantsRequest) (*systemv1.ListTenantsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	current, size := normalizePage(req.GetCurrent(), req.GetSize())

	query := s.svcCtx.DB.WithContext(ctx).Model(&model.Tenant{}).Where("is_deleted = 0")
	if tid := strings.TrimSpace(req.GetTenantId()); tid != "" {
		query = query.Where("tenant_id LIKE ?", "%"+tid+"%")
	}
	if tname := strings.TrimSpace(req.GetTenantName()); tname != "" {
		query = query.Where("tenant_name LIKE ?", "%"+tname+"%")
	}

	var total int64
	if err := query.Count(&total).Error; err != nil {
		logx.WithContext(ctx).Errorf("count tenants failed: %v", err)
		return nil, status.Error(codes.Internal, "count tenants failed")
	}

	var tenants []model.Tenant
	offset := int((current - 1) * size)
	if err := query.Order("id asc").Offset(offset).Limit(int(size)).Find(&tenants).Error; err != nil {
		logx.WithContext(ctx).Errorf("list tenants failed: %v", err)
		return nil, status.Error(codes.Internal, "list tenants failed")
	}

	records := make([]*systemv1.TenantInfo, 0, len(tenants))
	for _, t := range tenants {
		records = append(records, &systemv1.TenantInfo{
			Id:            t.ID.Int64(),
			TenantId:      t.TenantID,
			TenantName:    t.TenantName,
			Linkman:       t.Linkman,
			ContactNumber: t.ContactNumber,
			Address:       t.Address,
			Status:        int32(t.Status),
		})
	}

	return &systemv1.ListTenantsResponse{
		Records: records,
		Total:   total,
		Size:    size,
		Current: current,
	}, nil
}

// SaveTenant 新增或更新系统租户（未指定 tenant_id 时自动生成 6 位数字租户编号）。
func (s *SystemServer) SaveTenant(ctx context.Context, req *systemv1.SaveTenantRequest) (*systemv1.SaveTenantResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request cannot be nil")
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	tenantName := strings.TrimSpace(req.TenantName)
	if tenantName == "" {
		return nil, status.Error(codes.InvalidArgument, "tenant_name cannot be empty")
	}

	tenantStatus := int(req.Status)
	if tenantStatus <= 0 {
		tenantStatus = 1
	}

	if req.Status != 0 && req.Status != 1 && req.Status != 2 {
		return nil, status.Error(codes.InvalidArgument, "租户状态必须为1或2")
	}
	if req.Id == 0 {
		newID := snowflake.NextID()
		tenantCode := strings.TrimSpace(req.TenantId)
		if tenantCode == "" {
			tenantCode = fmt.Sprintf("%06d", (newID.Int64()%900000)+100000)
		}
		var duplicate int64
		if err := s.svcCtx.DB.WithContext(ctx).Model(&model.Tenant{}).Where("tenant_id = ?", tenantCode).Count(&duplicate).Error; err != nil {
			return nil, status.Error(codes.Internal, "查询租户编码失败")
		}
		if duplicate > 0 {
			return nil, status.Error(codes.InvalidArgument, "租户编码已存在")
		}
		t := model.Tenant{
			ID:            newID,
			TenantID:      tenantCode,
			TenantName:    tenantName,
			Linkman:       strings.TrimSpace(req.Linkman),
			ContactNumber: strings.TrimSpace(req.ContactNumber),
			Address:       strings.TrimSpace(req.Address),
			Status:        tenantStatus,
		}
		if err := s.svcCtx.DB.WithContext(ctx).Create(&t).Error; err != nil {
			logx.WithContext(ctx).Errorf("create tenant failed: %v", err)
			return nil, status.Error(codes.Internal, "create tenant failed")
		}
		return &systemv1.SaveTenantResponse{
			Id:       t.ID.Int64(),
			TenantId: t.TenantID,
		}, nil
	}

	var existing model.Tenant
	if err := s.svcCtx.DB.WithContext(ctx).Where("id = ? AND is_deleted = 0", req.Id).First(&existing).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "租户不存在")
		}
		return nil, status.Error(codes.Internal, "query tenant failed")
	}

	if existing.TenantID == tenant.DefaultTenantID && tenantStatus != 1 {
		return nil, status.Error(codes.InvalidArgument, "管理租户不可冻结")
	}
	if req.TenantId != "" && req.TenantId != existing.TenantID {
		return nil, status.Error(codes.InvalidArgument, "租户编码不可修改")
	}
	updates := map[string]any{
		"tenant_name":       tenantName,
		"linkman":           strings.TrimSpace(req.Linkman),
		"contact_number":    strings.TrimSpace(req.ContactNumber),
		"address":           strings.TrimSpace(req.Address),
		"status":            tenantStatus,
		"security_revision": gorm.Expr("security_revision + 1"),
	}
	if err := s.svcCtx.DB.WithContext(ctx).Model(&model.Tenant{}).Where("id = ? AND is_deleted = 0", req.Id).Updates(updates).Error; err != nil {
		logx.WithContext(ctx).Errorf("update tenant failed: %v", err)
		return nil, status.Error(codes.Internal, "update tenant failed")
	}

	return &systemv1.SaveTenantResponse{
		Id:       existing.ID.Int64(),
		TenantId: existing.TenantID,
	}, nil
}

// DeleteTenants 批量逻辑删除系统租户（强制保护顶级管理租户 "000000" 不可被删除）。
func (s *SystemServer) DeleteTenants(ctx context.Context, req *systemv1.DeleteTenantsRequest) (*systemv1.DeleteTenantsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if req == nil || len(req.Ids) == 0 {
		return &systemv1.DeleteTenantsResponse{Affected: 0}, nil
	}

	var protected int64
	if err := s.svcCtx.DB.WithContext(ctx).Model(&model.Tenant{}).Where("id IN ? AND tenant_id = ?", req.Ids, tenant.DefaultTenantID).Count(&protected).Error; err != nil {
		return nil, status.Error(codes.Internal, "查询管理租户失败")
	}
	if protected > 0 {
		return nil, status.Error(codes.InvalidArgument, "管理租户不可删除")
	}
	res := s.svcCtx.DB.WithContext(ctx).
		Model(&model.Tenant{}).
		Where("id IN ? AND tenant_id <> ? AND is_deleted = 0", req.Ids, tenant.DefaultTenantID).
		Updates(map[string]any{"is_deleted": 1, "security_revision": gorm.Expr("security_revision + 1")})
	if res.Error != nil {
		logx.WithContext(ctx).Errorf("delete tenants failed: %v", res.Error)
		return nil, status.Error(codes.Internal, "delete tenants failed")
	}

	return &systemv1.DeleteTenantsResponse{Affected: res.RowsAffected}, nil
}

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

	var user model.User
	err := s.svcCtx.DB.WithContext(ctx).Where("id = ? AND is_deleted = 0", req.UserId).First(&user).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, i18n.Text(ctx, "用户不存在", "User not found"))
		}
		logx.WithContext(ctx).Errorf("query user failed: %v", err)
		return nil, status.Error(codes.Internal, "query user failed")
	}

	if user.Status != 1 {
		return nil, status.Error(codes.PermissionDenied, "账号已被冻结")
	}

	roleIDs := parseRoleIDList(user.RoleID)
	var roles []string
	var permissions []string
	var dataScopeTypes []int32

	if len(roleIDs) > 0 {
		var roleModels []model.Role
		if err := s.svcCtx.DB.WithContext(ctx).Where("tenant_id = ? AND id IN ? AND status = 1 AND is_deleted = 0", user.TenantID, roleIDs).Order("sort asc, id asc").Find(&roleModels).Error; err != nil {
			logx.WithContext(ctx).Errorf("query roles failed: %v", err)
			return nil, status.Error(codes.Internal, "query roles failed")
		}
		validRoleIDs := make([]int64, 0, len(roleModels))
		for _, r := range roleModels {
			validRoleIDs = append(validRoleIDs, r.ID.Int64())
			dataScopeTypes = append(dataScopeTypes, int32(r.DataScopeType))
			if alias := strings.TrimSpace(r.RoleAlias); alias != "" {
				roles = append(roles, alias)
			}
		}
		if req.IdentityOnly {
			return &systemv1.GetUserResponse{User: toUserInfo(&user), Roles: roles, DataScopeTypes: dataScopeTypes}, nil
		}

		if len(validRoleIDs) > 0 {
			var roleMenus []model.RoleMenu
			if err := s.svcCtx.DB.WithContext(ctx).Where("role_id IN ?", validRoleIDs).Find(&roleMenus).Error; err != nil {
				logx.WithContext(ctx).Errorf("query role_menu failed: %v", err)
				return nil, status.Error(codes.Internal, "query role menus failed")
			}

			menuIDs := extractMenuIDs(roleMenus)
			if len(menuIDs) > 0 {
				var btnMenus []model.Menu
				if err := s.svcCtx.DB.WithContext(ctx).Where("id IN ? AND category = 2 AND status = 1 AND is_deleted = 0", menuIDs).Order("sort asc, id asc").Find(&btnMenus).Error; err != nil {
					logx.WithContext(ctx).Errorf("query button permissions failed: %v", err)
					return nil, status.Error(codes.Internal, "query permissions failed")
				}
				seen := make(map[string]struct{}, len(btnMenus))
				for _, m := range btnMenus {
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
	}

	return &systemv1.GetUserResponse{
		User:           toUserInfo(&user),
		Roles:          roles,
		Permissions:    permissions,
		DataScopeTypes: dataScopeTypes,
	}, nil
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
			logx.WithContext(ctx).Errorf("query user for routes failed: %v", err)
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
		logx.WithContext(ctx).Errorf("query valid roles for routes failed: %v", err)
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
		logx.WithContext(ctx).Errorf("query role_menu for routes failed: %v", err)
		return nil, status.Error(codes.Internal, "query role menus failed")
	}

	menuIDs := extractMenuIDs(roleMenus)
	if len(menuIDs) == 0 {
		return &systemv1.GetUserRoutesResponse{}, nil
	}

	var menus []model.Menu
	if err := s.svcCtx.DB.WithContext(ctx).Where("id IN ? AND status = 1 AND is_deleted = 0", menuIDs).Order("sort asc, id asc").Find(&menus).Error; err != nil {
		logx.WithContext(ctx).Errorf("query menus failed: %v", err)
		return nil, status.Error(codes.Internal, "query menus failed")
	}

	var protoRoutes []*systemv1.MenuInfo
	var buttons []string
	seenBtn := make(map[string]struct{})
	for _, m := range menus {
		if m.Category == 2 {
			act := strings.TrimSpace(m.Action)
			if act != "" && (act != vpnv1.PermissionAccountBind || tenant.FromTenant(ctx) == tenant.DefaultTenantID) {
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
		if menu.Path == vpnMenuGroupPath && menu.ParentID == 0 && menu.Component == "Layout" && menu.Action == "" {
			continue
		}
		if action := commercev1.SelfServiceMenuPermission(menu.Path); action != "" && !admin && !hasPermission(buttons, action) {
			continue
		}
		if menu.Path == vpnv1.PanelMenuPath && (tenant.FromTenant(ctx) != tenant.DefaultTenantID || !slices.Contains(buttons, vpnv1.PermissionPanelView)) {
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
			(menu.Path == commercev1.SettingsMenuPath &&
				!slices.Contains(buttons, commercev1.PermissionSettingsView) &&
				!slices.Contains(buttons, commercev1.PermissionPaymentSettingsView)) {
			continue
		}
		protoRoutes = append(protoRoutes, toMenuInfo(&menu))
	}

	protoRoutes, err := s.includeVPNMenuGroup(ctx, protoRoutes)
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
		logx.WithContext(ctx).Errorf("query VPN menu group failed: %v", result.Error)
		return nil, status.Error(codes.Internal, "query VPN menu group failed")
	}
	if result.RowsAffected == 0 {
		return routes, nil
	}
	routes = append(routes, toMenuInfo(&group))
	slices.SortFunc(routes, func(a, b *systemv1.MenuInfo) int {
		if order := cmp.Compare(a.GetSort(), b.GetSort()); order != 0 {
			return order
		}
		return cmp.Compare(a.GetId(), b.GetId())
	})
	return routes, nil
}

// ListUsers 分页查询系统用户列表。
func (s *SystemServer) ListUsers(ctx context.Context, req *systemv1.ListUsersRequest) (*systemv1.ListUsersResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	current, size := normalizePage(req.GetCurrent(), req.GetSize())

	actor, err := s.currentActor(ctx)
	if err != nil {
		return nil, err
	}
	scopedCtx, scopeErr := s.resolveUserDataScopeForActor(ctx, actor)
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
		logx.WithContext(ctx).Errorf("count users failed: %v", err)
		return nil, status.Error(codes.Internal, "count users failed")
	}

	var users []model.User
	offset := int((current - 1) * size)
	if err := query.Order("id desc").Offset(offset).Limit(int(size)).Find(&users).Error; err != nil {
		logx.WithContext(ctx).Errorf("list users failed: %v", err)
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
	actor, actorErr := s.currentActor(ctx)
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
	roleIDs, err := s.validateUserRoles(ctx, req.Id, req.RoleId)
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
		scopedCtx, scopeErr := s.resolveUserDataScope(ctx)
		if scopeErr != nil {
			return nil, scopeErr
		}
		if err := validateUserDestination(scopedCtx, 0, 0, req.DeptId); err != nil {
			return nil, err
		}
		var dupCount int64
		if err := s.svcCtx.DB.WithContext(ctx).Model(&model.User{}).Where("account = ? AND is_deleted = 0", account).Count(&dupCount).Error; err != nil {
			logx.WithContext(ctx).Errorf("check duplicate user account failed: %v", err)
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
			logx.WithContext(ctx).Errorf("bcrypt password failed: %v", err)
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
			PostID:   strings.TrimSpace(req.PostId),
			RoleID:   roleIDs,
			Status:   userStatus,
		}
		if err := s.executeWithRBACOutbox(ctx, "save_user", nil, []int64{user.ID.Int64()}, func(tx *gorm.DB) error {
			return tx.Create(&user).Error
		}); err != nil {
			logx.WithContext(ctx).Errorf("create user failed: %v", err)
			if isUniqueConstraintErr(err) {
				return nil, userUniqueWriteError(err)
			}
			return nil, status.Error(codes.Internal, "create user failed")
		}
		return &systemv1.SaveUserResponse{Id: user.ID.Int64()}, nil
	}

	var existing model.User
	if err := s.svcCtx.DB.WithContext(ctx).Where("id = ? AND is_deleted = 0", req.Id).First(&existing).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, i18n.Text(ctx, "用户不存在", "User not found"))
		}
		logx.WithContext(ctx).Errorf("query user for update failed: %v", err)
		return nil, status.Error(codes.Internal, "query user failed")
	}
	scopedCtx, scopeErr := s.resolveUserDataScope(ctx)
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
		"post_id":   strings.TrimSpace(req.PostId),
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
			logx.WithContext(ctx).Errorf("check duplicate user account on update failed: %v", err)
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
			logx.WithContext(ctx).Errorf("bcrypt password failed: %v", err)
			return nil, status.Error(codes.Internal, "hash password failed")
		}
		updates["password"] = string(hashed)
	}
	if _, passwordChanged := updates["password"]; passwordChanged || (req.Status > 0 && int(req.Status) != existing.Status) || (strings.TrimSpace(req.Account) != "" && strings.TrimSpace(req.Account) != existing.Account) || existing.Email != email {
		updates["security_revision"] = gorm.Expr("security_revision + 1")
	}

	if err := s.executeWithRBACOutbox(ctx, "save_user", nil, []int64{req.Id}, func(tx *gorm.DB) error {
		result := tx.WithContext(scopedCtx).Model(&model.User{}).Where("id = ? AND is_deleted = 0 AND email_revision = ?", req.Id, existing.EmailRevision).Updates(updates)
		if result.Error != nil {
			return userUniqueWriteError(result.Error)
		}
		if result.RowsAffected == 0 {
			return status.Error(codes.PermissionDenied, "目标用户不在可操作范围内")
		}
		return nil
	}); err != nil {
		logx.WithContext(ctx).Errorf("update user failed: %v", err)
		return nil, err
	}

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
	if err := s.protectAdminUsers(ctx, req.Ids); err != nil {
		return nil, err
	}
	scopedCtx, scopeErr := s.resolveUserDataScope(ctx)
	if scopeErr != nil {
		return nil, scopeErr
	}

	var affected int64
	hasOutbox := s.svcCtx.MQBroker != nil && s.svcCtx.DB.Migrator().HasTable(&mq.OutboxRecord{})
	err := s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		res := tx.WithContext(scopedCtx).Model(&model.User{}).Where("id IN ? AND is_deleted = 0", req.Ids).Updates(map[string]any{"is_deleted": 1, "email_revision": gorm.Expr("email_revision + 1"), "security_revision": gorm.Expr("security_revision + 1")})
		if res.Error != nil {
			return res.Error
		}
		affected = res.RowsAffected
		if affected > 0 && hasOutbox {
			tenantID := tenant.FromTenant(ctx)
			ev := event.RBACChangedEvent{TenantID: tenantID, Action: "delete_users", UserIDs: req.Ids}
			return mq.PublishInTx(ctx, tx, event.TopicRBACChanged, ev, mq.WithKey(tenantID))
		}
		return nil
	})
	if err != nil {
		logx.WithContext(ctx).Errorf("delete users failed: %v", err)
		return nil, status.Error(codes.Internal, "delete users failed")
	}
	if affected > 0 {
		if hasOutbox {
			s.flushOutboxOnce(ctx)
		} else {
			s.publishRBACChanged(ctx, "delete_users", nil, req.Ids)
		}
	}
	return &systemv1.DeleteUsersResponse{Affected: affected}, nil
}

// GetDeptTree 获取系统部门树形结构。
func (s *SystemServer) GetDeptTree(ctx context.Context, req *systemv1.GetDeptTreeRequest) (*systemv1.GetDeptTreeResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}

	query := s.svcCtx.DB.WithContext(ctx).Model(&model.Dept{}).Where("is_deleted = 0")
	if name := strings.TrimSpace(req.GetDeptName()); name != "" {
		query = query.Where("dept_name LIKE ?", "%"+name+"%")
	}

	var depts []model.Dept
	if err := query.Order("sort asc, id asc").Find(&depts).Error; err != nil {
		logx.WithContext(ctx).Errorf("query depts failed: %v", err)
		return nil, status.Error(codes.Internal, "query depts failed")
	}

	return &systemv1.GetDeptTreeResponse{
		Tree: buildDeptTree(depts),
	}, nil
}

// SaveDept 新增或更新部门信息。
func (s *SystemServer) SaveDept(ctx context.Context, req *systemv1.SaveDeptRequest) (*systemv1.SaveDeptResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request cannot be nil")
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if req.ParentId < 0 {
		return nil, status.Error(codes.InvalidArgument, "父部门ID无效")
	}
	if err := s.validateDeptParent(ctx, req.Id, req.ParentId); err != nil {
		return nil, err
	}

	if req.Id == 0 {
		deptName := strings.TrimSpace(req.DeptName)
		if deptName == "" {
			return nil, status.Error(codes.InvalidArgument, "dept_name cannot be empty")
		}
		fullName := strings.TrimSpace(req.FullName)
		if fullName == "" {
			fullName = deptName
		}
		dept := model.Dept{
			ID:       snowflake.ID(snowflake.GenID()),
			ParentID: snowflake.ID(req.ParentId),
			DeptName: deptName,
			FullName: fullName,
			Sort:     int(req.Sort),
			Remark:   strings.TrimSpace(req.Remark),
		}
		if err := s.svcCtx.DB.WithContext(ctx).Create(&dept).Error; err != nil {
			logx.WithContext(ctx).Errorf("create dept failed: %v", err)
			return nil, status.Error(codes.Internal, "create dept failed")
		}
		return &systemv1.SaveDeptResponse{Id: dept.ID.Int64()}, nil
	}

	deptName := strings.TrimSpace(req.DeptName)
	if deptName == "" {
		return nil, status.Error(codes.InvalidArgument, "dept_name cannot be empty")
	}
	var existing model.Dept
	if err := s.svcCtx.DB.WithContext(ctx).Where("id = ? AND is_deleted = 0", req.Id).First(&existing).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "部门不存在")
		}
		logx.WithContext(ctx).Errorf("query dept for update failed: %v", err)
		return nil, status.Error(codes.Internal, "query dept failed")
	}

	fullName := strings.TrimSpace(req.FullName)
	if fullName == "" {
		fullName = deptName
	}
	updates := map[string]any{
		"parent_id": snowflake.ID(req.ParentId),
		"dept_name": deptName,
		"full_name": fullName,
		"sort":      int(req.Sort),
		"remark":    strings.TrimSpace(req.Remark),
	}
	if err := s.svcCtx.DB.WithContext(ctx).Model(&model.Dept{}).Where("id = ? AND is_deleted = 0", req.Id).Updates(updates).Error; err != nil {
		logx.WithContext(ctx).Errorf("update dept failed: %v", err)
		return nil, status.Error(codes.Internal, "update dept failed")
	}

	return &systemv1.SaveDeptResponse{Id: req.Id}, nil
}

// DeleteDepts 批量逻辑删除部门。
func (s *SystemServer) DeleteDepts(ctx context.Context, req *systemv1.DeleteDeptsRequest) (*systemv1.DeleteDeptsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if req == nil || len(req.Ids) == 0 {
		return &systemv1.DeleteDeptsResponse{Affected: 0}, nil
	}

	var childCount int64
	if err := s.svcCtx.DB.WithContext(ctx).Model(&model.Dept{}).
		Where("parent_id IN ? AND is_deleted = 0", req.Ids).
		Count(&childCount).Error; err != nil {
		logx.WithContext(ctx).Errorf("check child depts failed: %v", err)
		return nil, status.Error(codes.Internal, "check child depts failed")
	}
	if childCount > 0 {
		return nil, status.Error(codes.InvalidArgument, "存在子部门，无法直接删除")
	}

	res := s.svcCtx.DB.WithContext(ctx).Model(&model.Dept{}).Where("id IN ? AND is_deleted = 0", req.Ids).Update("is_deleted", 1)
	if res.Error != nil {
		logx.WithContext(ctx).Errorf("delete depts failed: %v", res.Error)
		return nil, status.Error(codes.Internal, "delete depts failed")
	}

	return &systemv1.DeleteDeptsResponse{Affected: res.RowsAffected}, nil
}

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
		logx.WithContext(ctx).Errorf("count roles failed: %v", err)
		return nil, status.Error(codes.Internal, "count roles failed")
	}

	var roles []model.Role
	offset := int((current - 1) * size)
	if err := query.Order("sort asc, id asc").Offset(offset).Limit(int(size)).Find(&roles).Error; err != nil {
		logx.WithContext(ctx).Errorf("list roles failed: %v", err)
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
			DataScopeDeptIDs: strings.TrimSpace(req.DataScopeDeptIds),
			Sort:             int(req.Sort),
		}
		if err := s.executeWithRBACOutbox(ctx, "save_role", []int64{role.ID.Int64()}, nil, func(tx *gorm.DB) error {
			return tx.Create(&role).Error
		}); err != nil {
			logx.WithContext(ctx).Errorf("create role failed: %v", err)
			return nil, status.Error(codes.Internal, "create role failed")
		}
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
		logx.WithContext(ctx).Errorf("query role for update failed: %v", err)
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
			updates["data_scope_dept_ids"] = strings.TrimSpace(req.DataScopeDeptIds)
		} else {
			updates["data_scope_dept_ids"] = ""
		}
	}
	if err := s.executeWithRBACOutbox(ctx, "save_role", []int64{req.Id}, nil, func(tx *gorm.DB) error {
		return tx.Model(&model.Role{}).Where("id = ? AND is_deleted = 0", req.Id).Updates(updates).Error
	}); err != nil {
		logx.WithContext(ctx).Errorf("update role failed: %v", err)
		return nil, status.Error(codes.Internal, "update role failed")
	}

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
		logx.WithContext(ctx).Errorf("check child roles failed: %v", err)
		return nil, status.Error(codes.Internal, "查询下级角色失败")
	}
	if childCount > 0 {
		return nil, status.Error(codes.InvalidArgument, "存在下级角色，无法直接删除")
	}

	targetRoleSet := make(map[int64]struct{}, len(req.Ids))
	for _, rid := range req.Ids {
		if rid > 0 {
			targetRoleSet[rid] = struct{}{}
		}
	}
	if len(targetRoleSet) > 0 {
		var users []model.User
		if err := s.svcCtx.DB.WithContext(ctx).Model(&model.User{}).
			Select("id", "role_id").
			Where("is_deleted = 0 AND role_id <> ''").
			Find(&users).Error; err != nil {
			logx.WithContext(ctx).Errorf("check bound users for delete roles failed: %v", err)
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

	var affected int64
	hasOutbox := s.svcCtx.MQBroker != nil && s.svcCtx.DB.Migrator().HasTable(&mq.OutboxRecord{})
	err := s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		res := tx.Model(&model.Role{}).Where("id IN ? AND is_deleted = 0", req.Ids).Update("is_deleted", 1)
		if res.Error != nil {
			return res.Error
		}
		affected = res.RowsAffected
		if affected > 0 && hasOutbox {
			tenantID := tenant.FromTenant(ctx)
			ev := event.RBACChangedEvent{TenantID: tenantID, Action: "delete_roles", RoleIDs: req.Ids}
			return mq.PublishInTx(ctx, tx, event.TopicRBACChanged, ev, mq.WithKey(tenantID))
		}
		return nil
	})
	if err != nil {
		logx.WithContext(ctx).Errorf("delete roles failed: %v", err)
		return nil, status.Error(codes.Internal, "delete roles failed")
	}
	if affected > 0 {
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
		logx.WithContext(ctx).Errorf("query valid roles for grant failed: %v", err)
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
		logx.WithContext(ctx).Errorf("grant role menus failed: %v", err)
		return nil, status.Error(codes.Internal, "grant role menus failed")
	}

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
		logx.WithContext(ctx).Errorf("query role for menu ids failed: %v", err)
		return nil, status.Error(codes.Internal, "查询角色失败")
	}

	var roleMenus []model.RoleMenu
	if err := s.svcCtx.DB.WithContext(ctx).Where("role_id = ?", req.RoleId).Find(&roleMenus).Error; err != nil {
		logx.WithContext(ctx).Errorf("query role_menu failed: %v", err)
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
		logx.WithContext(ctx).Errorf("query valid menus for role failed: %v", err)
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
			logx.WithContext(ctx).Errorf("check custom datascope depts failed: %v", err)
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
		logx.WithContext(ctx).Errorf("grant role data scope failed: %v", err)
		return nil, status.Error(codes.Internal, "grant role data scope failed")
	}

	return &systemv1.GrantRoleDataScopeResponse{Success: true}, nil
}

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
			ev := event.RBACChangedEvent{TenantID: "", Action: "delete_menus"}
			return mq.PublishInTx(ctx, tx, event.TopicRBACChanged, ev, mq.WithKey(tenantID))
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

// ListDicts 分页查询字典列表。
func (s *SystemServer) ListDicts(ctx context.Context, req *systemv1.ListDictsRequest) (*systemv1.ListDictsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	current, size := normalizePage(req.GetCurrent(), req.GetSize())
	code := strings.TrimSpace(req.GetCode())
	value := strings.TrimSpace(req.GetDictValue())
	exact := req.GetExactCode()
	if exact && code == "" {
		return nil, xerr.ToGrpcError(xerr.NewCode(xerr.RequestParamError))
	}
	if exact && value == "" && req.GetParentId() <= 0 && s.dictCache != nil {
		rows, err := s.dictCache.read(ctx, code, func(loadCtx context.Context) ([]model.Dict, error) {
			var group []model.Dict
			err := s.dictQuery(loadCtx, code, true).Order("sort asc, id asc").Limit(maxPageSize + 1).Find(&group).Error
			return group, err
		})
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		if err != nil {
			logx.WithContext(ctx).Errorf("load dictionary group failed: %v", err)
		}
		if len(rows) > 0 {
			total := int64(len(rows))
			if current-1 > (total-1)/size {
				return dictPage(nil, total, current, size), nil
			}
			start := (current - 1) * size
			return dictPage(rows[start:min(start+size, total)], total, current, size), nil
		}
	}

	query := s.dictQuery(ctx, code, exact)
	if value != "" {
		pattern := "%" + value + "%"
		query = query.Where("(dict_value LIKE ? OR LOWER(dict_value_en) LIKE LOWER(?))", pattern, pattern)
	}
	if req.GetParentId() > 0 {
		query = query.Where("parent_id = ?", req.GetParentId())
	}

	var total int64
	if err := query.Count(&total).Error; err != nil {
		logx.WithContext(ctx).Errorf("count dicts failed: %v", err)
		return nil, status.Error(codes.Internal, "count dicts failed")
	}
	if total == 0 || current-1 > (total-1)/size {
		return dictPage(nil, total, current, size), nil
	}

	var dicts []model.Dict
	offset := int((current - 1) * size)
	if err := query.Order("sort asc, id asc").Offset(offset).Limit(int(size)).Find(&dicts).Error; err != nil {
		logx.WithContext(ctx).Errorf("list dicts failed: %v", err)
		return nil, status.Error(codes.Internal, "list dicts failed")
	}
	return dictPage(dicts, total, current, size), nil
}

func (s *SystemServer) dictQuery(ctx context.Context, code string, exact bool) *gorm.DB {
	query := s.svcCtx.DB.WithContext(ctx).Model(&model.Dict{}).Where("is_deleted = 0")
	if exact {
		if query.Dialector.Name() == "postgres" {
			return query.Where(`code COLLATE "C" = ?`, code)
		}
		return query.Where("code = ?", code)
	}
	if code != "" {
		query = query.Where("code LIKE ?", "%"+code+"%")
	}
	return query
}

func dictPage(dicts []model.Dict, total, current, size int64) *systemv1.ListDictsResponse {
	records := make([]*systemv1.DictInfo, 0, len(dicts))
	for i := range dicts {
		d := dicts[i]
		records = append(records, &systemv1.DictInfo{
			Id:          d.ID.Int64(),
			ParentId:    d.ParentID.Int64(),
			Code:        d.Code,
			DictKey:     d.DictKey,
			DictValue:   d.DictValue,
			DictValueEn: d.DictValueEn,
			Sort:        int32(d.Sort),
			Remark:      d.Remark,
		})
	}

	return &systemv1.ListDictsResponse{
		Records: records,
		Total:   total,
		Size:    size,
		Current: current,
	}
}

// SaveDict 新增或更新字典项。
func (s *SystemServer) SaveDict(ctx context.Context, req *systemv1.SaveDictRequest) (*systemv1.SaveDictResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request cannot be nil")
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if req.ParentId < 0 {
		return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "父字典ID无效", "Invalid parent dictionary ID"))
	}
	dictValueEn := strings.TrimSpace(req.GetDictValueEn())
	if len([]rune(dictValueEn)) > 255 {
		return nil, xerr.ToGrpcError(xerr.NewCode(xerr.RequestParamError))
	}
	if err := s.validateDictParent(ctx, req.Id, req.ParentId); err != nil {
		return nil, err
	}

	if req.Id == 0 {
		code := strings.TrimSpace(req.Code)
		if code == "" {
			return nil, status.Error(codes.InvalidArgument, "dict code cannot be empty")
		}
		dict := model.Dict{
			ID:          snowflake.ID(snowflake.GenID()),
			ParentID:    snowflake.ID(req.ParentId),
			Code:        code,
			DictKey:     strings.TrimSpace(req.DictKey),
			DictValue:   strings.TrimSpace(req.DictValue),
			DictValueEn: dictValueEn,
			Sort:        int(req.Sort),
			Remark:      strings.TrimSpace(req.Remark),
		}
		if err := s.svcCtx.DB.WithContext(ctx).Create(&dict).Error; err != nil {
			logx.WithContext(ctx).Errorf("create dict failed: %v", err)
			return nil, status.Error(codes.Internal, "create dict failed")
		}
		s.dictCache.invalidate(ctx, code)
		return &systemv1.SaveDictResponse{Id: dict.ID.Int64()}, nil
	}

	code := strings.TrimSpace(req.Code)
	if code == "" {
		return nil, status.Error(codes.InvalidArgument, "dict code cannot be empty")
	}
	var existing model.Dict
	var previousCode string
	updates := map[string]any{
		"parent_id":  snowflake.ID(req.ParentId),
		"code":       code,
		"dict_key":   strings.TrimSpace(req.DictKey),
		"dict_value": strings.TrimSpace(req.DictValue),
		"sort":       int(req.Sort),
		"remark":     strings.TrimSpace(req.Remark),
	}
	if req.DictValueEn != nil {
		updates["dict_value_en"] = dictValueEn
	}
	err := s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("id = ? AND is_deleted = 0", req.Id).First(&existing).Error; err != nil {
			return err
		}
		previousCode = existing.Code
		return tx.Model(&existing).Updates(updates).Error
	})
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, i18n.Text(ctx, "字典不存在", "Dictionary entry not found"))
		}
		logx.WithContext(ctx).Errorf("update dict failed: %v", err)
		return nil, status.Error(codes.Internal, "update dict failed")
	}

	s.dictCache.invalidate(ctx, previousCode, code)
	return &systemv1.SaveDictResponse{Id: req.Id}, nil
}

// DeleteDicts 批量逻辑删除字典项。
func (s *SystemServer) DeleteDicts(ctx context.Context, req *systemv1.DeleteDictsRequest) (*systemv1.DeleteDictsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if req == nil || len(req.Ids) == 0 {
		return &systemv1.DeleteDictsResponse{Affected: 0}, nil
	}

	var affected int64
	var groups []string
	err := s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var rows []model.Dict
		if err := tx.Select("id", "code").Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("id IN ? AND is_deleted = 0", req.Ids).Order("id asc").Find(&rows).Error; err != nil {
			return err
		}
		var childCount int64
		if err := tx.Model(&model.Dict{}).Where("parent_id IN ? AND is_deleted = 0", req.Ids).Count(&childCount).Error; err != nil {
			return err
		}
		if childCount > 0 {
			return status.Error(codes.InvalidArgument, "存在子字典项，无法直接删除")
		}
		if len(rows) == 0 {
			return nil
		}
		ids := make([]snowflake.ID, 0, len(rows))
		for _, row := range rows {
			ids = append(ids, row.ID)
			groups = append(groups, row.Code)
		}
		res := tx.Model(&model.Dict{}).Where("id IN ? AND is_deleted = 0", ids).Update("is_deleted", 1)
		affected = res.RowsAffected
		return res.Error
	})
	if err != nil {
		if status.Code(err) == codes.InvalidArgument {
			return nil, err
		}
		logx.WithContext(ctx).Errorf("delete dicts failed: %v", err)
		return nil, status.Error(codes.Internal, "delete dicts failed")
	}

	s.dictCache.invalidate(ctx, groups...)
	return &systemv1.DeleteDictsResponse{Affected: affected}, nil
}

// ListAuditLogs 分页查询 API 操作审计日志列表（自动遵循多租户隔离）。
func (s *SystemServer) ListAuditLogs(ctx context.Context, req *systemv1.ListAuditLogsRequest) (*systemv1.ListAuditLogsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	current, size := normalizePage(req.GetCurrent(), req.GetSize())

	query := s.svcCtx.DB.WithContext(ctx).Model(&model.AuditLog{})
	if acc := strings.TrimSpace(req.GetAccount()); acc != "" {
		query = query.Where("account LIKE ?", "%"+acc+"%")
	}
	if m := strings.TrimSpace(req.GetMethod()); m != "" {
		query = query.Where("method = ?", strings.ToUpper(m))
	}
	if p := strings.TrimSpace(req.GetPath()); p != "" {
		query = query.Where("path LIKE ?", "%"+p+"%")
	}
	if req.GetStatusCode() > 0 {
		query = query.Where("status_code = ?", req.GetStatusCode())
	}
	if tid := strings.TrimSpace(req.GetTraceId()); tid != "" {
		query = query.Where("trace_id = ?", tid)
	}

	var total int64
	if err := query.Count(&total).Error; err != nil {
		logx.WithContext(ctx).Errorf("count audit logs failed: %v", err)
		return nil, status.Error(codes.Internal, "count audit logs failed")
	}

	var logs []model.AuditLog
	offset := int((current - 1) * size)
	if err := query.Order("id desc").Offset(offset).Limit(int(size)).Find(&logs).Error; err != nil {
		logx.WithContext(ctx).Errorf("list audit logs failed: %v", err)
		return nil, status.Error(codes.Internal, "list audit logs failed")
	}

	records := make([]*systemv1.AuditLogInfo, 0, len(logs))
	for _, item := range logs {
		createdAtStr := ""
		if !item.CreatedAt.IsZero() {
			createdAtStr = item.CreatedAt.Format("2006-01-02 15:04:05")
		}
		records = append(records, &systemv1.AuditLogInfo{
			Id:          item.ID.Int64(),
			TenantId:    item.TenantID,
			ServiceName: item.ServiceName,
			UserId:      item.UserID.Int64(),
			Account:     item.Account,
			Method:      item.Method,
			Path:        item.Path,
			QueryParams: item.QueryParams,
			RequestBody: item.RequestBody,
			StatusCode:  int32(item.StatusCode),
			DurationMs:  item.DurationMs,
			ClientIp:    item.ClientIP,
			TraceId:     item.TraceID,
			CreatedAt:   createdAtStr,
		})
	}

	return &systemv1.ListAuditLogsResponse{
		Records: records,
		Total:   total,
		Size:    size,
		Current: current,
	}, nil
}

// ListErrorLogs 分页查询系统全局异常日志列表（自动遵循多租户隔离）。
func (s *SystemServer) ListErrorLogs(ctx context.Context, req *systemv1.ListErrorLogsRequest) (*systemv1.ListErrorLogsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	current, size := normalizePage(req.GetCurrent(), req.GetSize())

	query := s.svcCtx.DB.WithContext(ctx).Model(&model.ErrorLog{})
	if svcName := strings.TrimSpace(req.GetServiceName()); svcName != "" {
		query = query.Where("service_name LIKE ?", "%"+svcName+"%")
	}
	if m := strings.TrimSpace(req.GetMethod()); m != "" {
		query = query.Where("method = ?", strings.ToUpper(m))
	}
	if p := strings.TrimSpace(req.GetPath()); p != "" {
		query = query.Where("path LIKE ?", "%"+p+"%")
	}
	if tid := strings.TrimSpace(req.GetTraceId()); tid != "" {
		query = query.Where("trace_id = ?", tid)
	}

	var total int64
	if err := query.Count(&total).Error; err != nil {
		logx.WithContext(ctx).Errorf("count error logs failed: %v", err)
		return nil, status.Error(codes.Internal, "count error logs failed")
	}

	var logs []model.ErrorLog
	offset := int((current - 1) * size)
	if err := query.Order("id desc").Offset(offset).Limit(int(size)).Find(&logs).Error; err != nil {
		logx.WithContext(ctx).Errorf("list error logs failed: %v", err)
		return nil, status.Error(codes.Internal, "list error logs failed")
	}

	records := make([]*systemv1.ErrorLogInfo, 0, len(logs))
	for _, item := range logs {
		createdAtStr := ""
		if !item.CreatedAt.IsZero() {
			createdAtStr = item.CreatedAt.Format("2006-01-02 15:04:05")
		}
		records = append(records, &systemv1.ErrorLogInfo{
			Id:          item.ID.Int64(),
			TenantId:    item.TenantID,
			ServiceName: item.ServiceName,
			UserId:      item.UserID.Int64(),
			Account:     item.Account,
			Method:      item.Method,
			Path:        item.Path,
			QueryParams: item.QueryParams,
			RequestBody: item.RequestBody,
			StatusCode:  int32(item.StatusCode),
			ErrorType:   item.ErrorType,
			ErrorMsg:    item.ErrorMsg,
			StackTrace:  item.StackTrace,
			ClientIp:    item.ClientIP,
			TraceId:     item.TraceID,
			CreatedAt:   createdAtStr,
		})
	}

	return &systemv1.ListErrorLogsResponse{
		Records: records,
		Total:   total,
		Size:    size,
		Current: current,
	}, nil
}

// ListParams 分页查询系统动态参数列表，默认排除受管配置保留键。
func (s *SystemServer) ListParams(ctx context.Context, req *systemv1.ListParamsRequest) (*systemv1.ListParamsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	current, size := normalizePage(req.GetCurrent(), req.GetSize())
	tid := tenant.FromTenant(ctx)

	query := paramTenantFilter(s.svcCtx.DB, s.svcCtx.DB.WithContext(ctx).Model(&model.Param{}), tid).Where("is_deleted = 0")
	query = excludeManagedParamRows(s.svcCtx.DB, query)
	if name := strings.TrimSpace(req.GetParamName()); name != "" {
		query = query.Where("param_name LIKE ?", "%"+name+"%")
	}
	if key := strings.TrimSpace(req.GetParamKey()); key != "" {
		query = query.Where("param_key LIKE ?", "%"+key+"%")
	}

	var total int64
	if err := query.Count(&total).Error; err != nil {
		logx.WithContext(ctx).Errorf("count params failed: %v", err)
		return nil, status.Error(codes.Internal, "count params failed")
	}

	var params []model.Param
	offset := int((current - 1) * size)
	if err := query.Order("id desc").Offset(offset).Limit(int(size)).Find(&params).Error; err != nil {
		logx.WithContext(ctx).Errorf("list params failed: %v", err)
		return nil, status.Error(codes.Internal, "list params failed")
	}

	records := make([]*systemv1.ParamInfo, 0, len(params))
	for _, p := range params {
		records = append(records, &systemv1.ParamInfo{
			Id:         p.ID.Int64(),
			TenantId:   p.TenantID,
			ParamName:  p.ParamName,
			ParamKey:   p.ParamKey,
			ParamValue: p.ParamValue,
			Remark:     p.Remark,
		})
	}

	return &systemv1.ListParamsResponse{
		Records: records,
		Total:   total,
		Size:    size,
		Current: current,
	}, nil
}

// SaveParam 新增或修改系统动态参数并同步刷新缓存，禁止触及 `settings.` 受管配置保留键。
func (s *SystemServer) SaveParam(ctx context.Context, req *systemv1.SaveParamRequest) (*systemv1.SaveParamResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request cannot be nil")
	}
	if req.Id < 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid param id")
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}

	paramName := strings.TrimSpace(req.ParamName)
	paramKey := strings.TrimSpace(req.ParamKey)
	paramValue := strings.TrimSpace(req.ParamValue)
	remark := strings.TrimSpace(req.Remark)

	if isReservedParamKey(req.ParamKey) {
		return nil, status.Error(codes.PermissionDenied, "受管配置键禁止通过通用参数接口修改")
	}

	tid := tenant.FromTenant(ctx)
	var actorUserID, actorDeptID snowflake.ID
	if claims := jwt.FromClaims(ctx); claims != nil && claims.UserID > 0 {
		actorUserID = snowflake.ID(claims.UserID)
		actorDeptID = snowflake.ID(claims.DeptID)
	}
	now := time.Now()

	if req.Id == 0 {
		if paramName == "" || paramKey == "" {
			return nil, status.Error(codes.InvalidArgument, "param_name and param_key cannot be empty")
		}
		param := model.Param{
			ID:         snowflake.ID(snowflake.GenID()),
			TenantID:   tid,
			ParamName:  paramName,
			ParamKey:   paramKey,
			ParamValue: paramValue,
			Remark:     remark,
			Status:     1,
			IsDeleted:  0,
			CreateUser: actorUserID,
			CreateDept: actorDeptID,
			UpdateUser: actorUserID,
			CreateTime: now,
			UpdateTime: now,
		}
		if err := s.svcCtx.DB.WithContext(ctx).Create(&param).Error; err != nil {
			logx.WithContext(ctx).Errorf("create param failed: %v", err)
			return nil, status.Error(codes.Internal, "create param failed")
		}
		if s.svcCtx.ParamCache != nil {
			_ = s.svcCtx.ParamCache.Set(ctx, tid+":"+paramKey, paramValue, 0)
		}
		return &systemv1.SaveParamResponse{Id: param.ID.Int64()}, nil
	}

	if paramName == "" || paramKey == "" {
		return nil, status.Error(codes.InvalidArgument, "param_name and param_key cannot be empty")
	}

	var existing model.Param
	if err := paramTenantFilter(s.svcCtx.DB, s.svcCtx.DB.WithContext(ctx), tid).
		Where("id = ? AND is_deleted = 0", req.Id).First(&existing).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "系统参数不存在")
		}
		return nil, status.Error(codes.Internal, "query param failed")
	}
	if isReservedParamKey(existing.ParamKey) {
		return nil, status.Error(codes.PermissionDenied, "受管配置键禁止通过通用参数接口修改")
	}

	updates := map[string]any{
		"param_name":  paramName,
		"param_key":   paramKey,
		"param_value": paramValue,
		"remark":      remark,
		"update_user": actorUserID,
		"update_time": now,
	}
	updateQuery := paramTenantFilter(s.svcCtx.DB, s.svcCtx.DB.WithContext(ctx).Model(&model.Param{}), tid).
		Where("id = ? AND is_deleted = 0", req.Id)
	updateQuery = excludeManagedParamRows(s.svcCtx.DB, updateQuery)
	res := updateQuery.Updates(updates)
	if res.Error != nil {
		logx.WithContext(ctx).Errorf("update param failed: %v", res.Error)
		return nil, status.Error(codes.Internal, "update param failed")
	}
	if res.RowsAffected == 0 {
		return nil, status.Error(codes.NotFound, "系统参数不存在")
	}

	if s.svcCtx.ParamCache != nil {
		_ = s.svcCtx.ParamCache.Delete(ctx, tid+":"+existing.ParamKey)
		if paramKey != "" {
			_ = s.svcCtx.ParamCache.Set(ctx, tid+":"+paramKey, paramValue, 0)
		}
	}
	return &systemv1.SaveParamResponse{Id: req.Id}, nil
}

// DeleteParams 批量逻辑删除系统动态参数并清理缓存；若包含任一受管配置保留键则整批拒绝。
func (s *SystemServer) DeleteParams(ctx context.Context, req *systemv1.DeleteParamsRequest) (*systemv1.DeleteParamsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if req == nil || len(req.Ids) == 0 {
		return &systemv1.DeleteParamsResponse{Affected: 0}, nil
	}

	seen := make(map[int64]struct{}, len(req.Ids))
	ids := make([]int64, 0, len(req.Ids))
	for _, id := range req.Ids {
		if id <= 0 {
			return nil, status.Error(codes.InvalidArgument, "参数 ID 无效")
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}

	tid := tenant.FromTenant(ctx)
	var actorUserID snowflake.ID
	if claims := jwt.FromClaims(ctx); claims != nil && claims.UserID > 0 {
		actorUserID = snowflake.ID(claims.UserID)
	}

	var affected int64
	var deletedKeys []string
	err := s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var rows []model.Param
		q := paramTenantFilter(tx, tx.Model(&model.Param{}), tid).Where("id IN ? AND is_deleted = 0", ids)
		q = q.Clauses(clause.Locking{Strength: "UPDATE"})
		if err := q.Find(&rows).Error; err != nil {
			return status.Error(codes.Internal, "query params failed")
		}
		allowedIDs := make([]snowflake.ID, 0, len(rows))
		for _, row := range rows {
			if isReservedParamKey(row.ParamKey) {
				return status.Error(codes.PermissionDenied, "受管配置键禁止通过通用参数接口删除")
			}
			allowedIDs = append(allowedIDs, row.ID)
			deletedKeys = append(deletedKeys, tid+":"+row.ParamKey)
		}
		if len(allowedIDs) == 0 {
			return nil
		}
		delQ := paramTenantFilter(tx, tx.Model(&model.Param{}), tid).Where("id IN ? AND is_deleted = 0", allowedIDs)
		delQ = excludeManagedParamRows(tx, delQ)
		res := delQ.Updates(map[string]any{
			"is_deleted":  1,
			"update_user": actorUserID,
			"update_time": time.Now(),
		})
		if res.Error != nil {
			return status.Error(codes.Internal, "delete params failed")
		}
		affected = res.RowsAffected
		return nil
	})
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		logx.WithContext(ctx).Errorf("delete params failed: %v", err)
		return nil, status.Error(codes.Internal, "delete params failed")
	}

	if s.svcCtx.ParamCache != nil && affected > 0 {
		_ = s.svcCtx.ParamCache.Delete(ctx, deletedKeys...)
		_ = s.svcCtx.ParamCache.DeleteByPrefix(ctx, tid+":")
	}
	return &systemv1.DeleteParamsResponse{Affected: affected}, nil
}

// resolveTenantInitPassword 读取当前租户的系统动态参数 `account.initPassword`，未配置或为空时安全回退默认密码 `"123456"`。
func (s *SystemServer) resolveTenantInitPassword(ctx context.Context) string {
	const paramKey = "account.initPassword"
	const fallbackPwd = "123456"
	if s == nil || s.svcCtx == nil {
		return fallbackPwd
	}
	cacheKey := tenant.FromTenant(ctx) + ":" + paramKey
	if s.svcCtx.ParamCache != nil {
		if val, hit, err := s.svcCtx.ParamCache.Get(ctx, cacheKey); err == nil && hit && strings.TrimSpace(val) != "" {
			return strings.TrimSpace(val)
		}
	}
	if s.svcCtx.DB != nil && s.svcCtx.DB.Migrator().HasTable(&model.Param{}) {
		var p model.Param
		if err := s.svcCtx.DB.WithContext(ctx).
			Where("param_key = ? AND is_deleted = 0", paramKey).
			Order("id desc").
			First(&p).Error; err == nil && strings.TrimSpace(p.ParamValue) != "" {
			resolved := strings.TrimSpace(p.ParamValue)
			if s.svcCtx.ParamCache != nil {
				_ = s.svcCtx.ParamCache.Set(ctx, cacheKey, resolved, 0)
			}
			return resolved
		}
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
		logx.WithContext(ctx).Errorf("query user for update password failed: %v", err)
		return nil, status.Error(codes.Internal, "query user failed")
	}

	if err := bcrypt.CompareHashAndPassword([]byte(user.Password), []byte(oldPwd)); err != nil {
		return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.PasswordError, "原密码输入错误"))
	}

	hashed, err := bcrypt.GenerateFromPassword([]byte(newPwd), bcrypt.DefaultCost)
	if err != nil {
		logx.WithContext(ctx).Errorf("bcrypt hash new password failed: %v", err)
		return nil, status.Error(codes.Internal, "hash password failed")
	}

	updated := s.svcCtx.DB.WithContext(ctx).
		Model(&model.User{}).
		Where("id = ? AND is_deleted = 0 AND password = ?", userID, user.Password).
		Updates(map[string]any{"password": string(hashed), "security_revision": gorm.Expr("security_revision + 1")})
	if updated.Error != nil {
		logx.WithContext(ctx).Errorf("update user password failed: %v", updated.Error)
		return nil, status.Error(codes.Internal, "update password failed")
	}
	if updated.RowsAffected != 1 {
		return nil, status.Error(codes.Aborted, "密码已变化，请重新认证")
	}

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
	if err := s.protectAdminUsers(ctx, req.UserIds); err != nil {
		return nil, err
	}
	scopedCtx, scopeErr := s.resolveUserDataScope(ctx)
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
		logx.WithContext(ctx).Errorf("bcrypt hash init password failed: %v", err)
		return nil, status.Error(codes.Internal, "hash init password failed")
	}

	var affected int64
	hasOutbox := s.svcCtx.MQBroker != nil && s.svcCtx.DB.Migrator().HasTable(&mq.OutboxRecord{})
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
			ev := event.RBACChangedEvent{TenantID: tenantID, Action: "reset_password", UserIDs: validIDs}
			return mq.PublishInTx(ctx, tx, event.TopicRBACChanged, ev, mq.WithKey(tenantID))
		}
		return nil
	})
	if txErr != nil {
		logx.WithContext(ctx).Errorf("reset user passwords failed: %v", txErr)
		return nil, status.Error(codes.Internal, "reset password failed")
	}
	if affected > 0 {
		if hasOutbox {
			s.flushOutboxOnce(ctx)
		} else {
			s.publishRBACChanged(ctx, "reset_password", nil, validIDs)
		}
	}

	return &systemv1.ResetPasswordResponse{Affected: affected}, nil
}

// ListPosts 分页查询系统岗位列表（自动遵循多租户隔离）。
func (s *SystemServer) ListPosts(ctx context.Context, req *systemv1.ListPostsRequest) (*systemv1.ListPostsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	current, size := normalizePage(req.GetCurrent(), req.GetSize())

	query := s.svcCtx.DB.WithContext(ctx).Model(&model.Post{}).Where("is_deleted = 0")
	if code := strings.TrimSpace(req.GetPostCode()); code != "" {
		query = query.Where("post_code LIKE ?", "%"+code+"%")
	}
	if name := strings.TrimSpace(req.GetPostName()); name != "" {
		query = query.Where("post_name LIKE ?", "%"+name+"%")
	}
	if req.GetCategory() > 0 {
		query = query.Where("category = ?", req.GetCategory())
	}

	var total int64
	if err := query.Count(&total).Error; err != nil {
		logx.WithContext(ctx).Errorf("count posts failed: %v", err)
		return nil, status.Error(codes.Internal, "count posts failed")
	}

	var posts []model.Post
	offset := int((current - 1) * size)
	if err := query.Order("sort asc, id desc").Offset(offset).Limit(int(size)).Find(&posts).Error; err != nil {
		logx.WithContext(ctx).Errorf("list posts failed: %v", err)
		return nil, status.Error(codes.Internal, "list posts failed")
	}

	records := make([]*systemv1.PostInfo, 0, len(posts))
	for _, p := range posts {
		records = append(records, &systemv1.PostInfo{
			Id:       p.ID.Int64(),
			TenantId: p.TenantID,
			Category: int32(p.Category),
			PostCode: p.PostCode,
			PostName: p.PostName,
			Sort:     int32(p.Sort),
			Remark:   p.Remark,
			Status:   int32(p.Status),
		})
	}

	return &systemv1.ListPostsResponse{
		Records: records,
		Total:   total,
		Size:    size,
		Current: current,
	}, nil
}

// SavePost 新增或修改系统岗位（校验同租户下 post_code 唯一性）。
func (s *SystemServer) SavePost(ctx context.Context, req *systemv1.SavePostRequest) (*systemv1.SavePostResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request cannot be nil")
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}

	postCode := strings.TrimSpace(req.GetPostCode())
	postName := strings.TrimSpace(req.GetPostName())
	if postCode == "" || postName == "" {
		return nil, status.Error(codes.InvalidArgument, "post_code and post_name cannot be empty")
	}

	category := int(req.GetCategory())
	if category <= 0 {
		category = 1
	}
	postStatus := int(req.GetStatus())
	if postStatus <= 0 {
		postStatus = 1
	}

	if req.GetId() <= 0 {
		var dupCount int64
		if err := s.svcCtx.DB.WithContext(ctx).Model(&model.Post{}).
			Where("post_code = ? AND is_deleted = 0", postCode).
			Count(&dupCount).Error; err != nil {
			return nil, status.Error(codes.Internal, "check duplicate post_code failed")
		}
		if dupCount > 0 {
			return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.DataAlreadyExist, "当前租户下该岗位编码已存在"))
		}

		post := model.Post{
			ID:       snowflake.NextID(),
			Category: category,
			PostCode: postCode,
			PostName: postName,
			Sort:     int(req.GetSort()),
			Remark:   strings.TrimSpace(req.GetRemark()),
			Status:   postStatus,
		}
		if err := s.svcCtx.DB.WithContext(ctx).Create(&post).Error; err != nil {
			logx.WithContext(ctx).Errorf("create post failed: %v", err)
			return nil, status.Error(codes.Internal, "create post failed")
		}
		return &systemv1.SavePostResponse{Id: post.ID.Int64()}, nil
	}

	var existing model.Post
	if err := s.svcCtx.DB.WithContext(ctx).Where("id = ? AND is_deleted = 0", req.GetId()).First(&existing).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "岗位不存在")
		}
		return nil, status.Error(codes.Internal, "query post failed")
	}

	var dupCount int64
	if err := s.svcCtx.DB.WithContext(ctx).Model(&model.Post{}).
		Where("post_code = ? AND id <> ? AND is_deleted = 0", postCode, req.GetId()).
		Count(&dupCount).Error; err != nil {
		return nil, status.Error(codes.Internal, "check duplicate post_code failed")
	}
	if dupCount > 0 {
		return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.DataAlreadyExist, "当前租户下该岗位编码已存在"))
	}

	updates := map[string]any{
		"category":  category,
		"post_code": postCode,
		"post_name": postName,
		"sort":      int(req.GetSort()),
		"remark":    strings.TrimSpace(req.GetRemark()),
		"status":    postStatus,
	}
	if err := s.svcCtx.DB.WithContext(ctx).Model(&model.Post{}).Where("id = ? AND is_deleted = 0", req.GetId()).Updates(updates).Error; err != nil {
		logx.WithContext(ctx).Errorf("update post failed: %v", err)
		return nil, status.Error(codes.Internal, "update post failed")
	}
	return &systemv1.SavePostResponse{Id: existing.ID.Int64()}, nil
}

// DeletePosts 批量逻辑删除系统岗位。
func (s *SystemServer) DeletePosts(ctx context.Context, req *systemv1.DeletePostsRequest) (*systemv1.DeletePostsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if req == nil || len(req.GetIds()) == 0 {
		return &systemv1.DeletePostsResponse{Affected: 0}, nil
	}

	res := s.svcCtx.DB.WithContext(ctx).Model(&model.Post{}).Where("id IN ? AND is_deleted = 0", req.GetIds()).Update("is_deleted", 1)
	if res.Error != nil {
		logx.WithContext(ctx).Errorf("delete posts failed: %v", res.Error)
		return nil, status.Error(codes.Internal, "delete posts failed")
	}
	return &systemv1.DeletePostsResponse{Affected: res.RowsAffected}, nil
}

// GetRegionTree 获取国家/省/市/区县多级行政区划树。
func (s *SystemServer) GetRegionTree(ctx context.Context, req *systemv1.GetRegionTreeRequest) (*systemv1.GetRegionTreeResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}

	query := s.svcCtx.DB.WithContext(ctx).Model(&model.Region{}).Where("is_deleted = 0")
	if name := strings.TrimSpace(req.GetName()); name != "" {
		query = query.Where("name LIKE ?", "%"+name+"%")
	}

	var regions []model.Region
	if err := query.Order("sort asc, code asc").Find(&regions).Error; err != nil {
		logx.WithContext(ctx).Errorf("query regions failed: %v", err)
		return nil, status.Error(codes.Internal, "query regions failed")
	}

	parentFilter := strings.TrimSpace(req.GetParentCode())
	return &systemv1.GetRegionTreeResponse{
		Tree: buildRegionTree(regions, parentFilter),
	}, nil
}

// ListRegions 查询行政区划平铺或按父节点懒加载列表。
func (s *SystemServer) ListRegions(ctx context.Context, req *systemv1.ListRegionsRequest) (*systemv1.ListRegionsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}

	query := s.svcCtx.DB.WithContext(ctx).Model(&model.Region{}).Where("is_deleted = 0")
	if req != nil {
		if pCode := strings.TrimSpace(req.GetParentCode()); pCode != "" {
			query = query.Where("parent_code = ?", pCode)
		}
		if code := strings.TrimSpace(req.GetCode()); code != "" {
			query = query.Where("code LIKE ?", "%"+code+"%")
		}
		if name := strings.TrimSpace(req.GetName()); name != "" {
			query = query.Where("name LIKE ?", "%"+name+"%")
		}
		if req.GetRegionLevel() > 0 {
			query = query.Where("region_level = ?", req.GetRegionLevel())
		}
	}

	var regions []model.Region
	if err := query.Order("sort asc, code asc").Find(&regions).Error; err != nil {
		logx.WithContext(ctx).Errorf("list regions failed: %v", err)
		return nil, status.Error(codes.Internal, "list regions failed")
	}

	records := make([]*systemv1.RegionInfo, 0, len(regions))
	for _, r := range regions {
		records = append(records, toRegionInfo(r))
	}
	return &systemv1.ListRegionsResponse{
		Records: records,
	}, nil
}

// SaveRegion 新增或修改行政区划节点（按 code 存在性执行 Upsert，并自动推导 ancestors）。
func (s *SystemServer) SaveRegion(ctx context.Context, req *systemv1.SaveRegionRequest) (*systemv1.SaveRegionResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request cannot be nil")
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}

	code := strings.TrimSpace(req.GetCode())
	name := strings.TrimSpace(req.GetName())
	if code == "" || name == "" {
		return nil, status.Error(codes.InvalidArgument, "code and name cannot be empty")
	}

	parentCode := strings.TrimSpace(req.GetParentCode())
	if parentCode == "" {
		parentCode = "00"
	}

	if code == "00" || len(code) > 12 || strings.ContainsAny(code, "/\\\\,") {
		return nil, status.Error(codes.InvalidArgument, "区划编码无效")
	}
	if err := s.validateRegionParent(ctx, code, parentCode); err != nil {
		return nil, err
	}
	ancestors := ""
	if parentCode == "00" {
		ancestors = "0,00"
	}
	if ancestors == "" {
		var parent model.Region
		if err := s.svcCtx.DB.WithContext(ctx).Where("code = ? AND is_deleted = 0", parentCode).First(&parent).Error; err == nil {
			if strings.TrimSpace(parent.Ancestors) != "" {
				ancestors = parent.Ancestors + "," + parent.Code
			} else {
				ancestors = parent.Code
			}
		} else {
			ancestors = parentCode
		}
	}

	var existing model.Region
	err := s.svcCtx.DB.WithContext(ctx).Where("code = ?", code).First(&existing).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		entity := model.Region{
			Code:         code,
			ParentCode:   parentCode,
			Ancestors:    ancestors,
			Name:         name,
			ProvinceCode: strings.TrimSpace(req.GetProvinceCode()),
			ProvinceName: strings.TrimSpace(req.GetProvinceName()),
			CityCode:     strings.TrimSpace(req.GetCityCode()),
			CityName:     strings.TrimSpace(req.GetCityName()),
			DistrictCode: strings.TrimSpace(req.GetDistrictCode()),
			DistrictName: strings.TrimSpace(req.GetDistrictName()),
			RegionLevel:  int(req.GetRegionLevel()),
			Sort:         int(req.GetSort()),
			Remark:       strings.TrimSpace(req.GetRemark()),
			IsDeleted:    0,
		}
		if createErr := s.svcCtx.DB.WithContext(ctx).Create(&entity).Error; createErr != nil {
			logx.WithContext(ctx).Errorf("create region failed: %v", createErr)
			return nil, status.Error(codes.Internal, "create region failed")
		}
		return &systemv1.SaveRegionResponse{Code: code}, nil
	} else if err != nil {
		return nil, status.Error(codes.Internal, "query region failed")
	}

	if existing.ParentCode != parentCode {
		var children int64
		if err := s.svcCtx.DB.WithContext(ctx).Model(&model.Region{}).Where("parent_code = ? AND is_deleted = 0", code).Count(&children).Error; err != nil {
			return nil, status.Error(codes.Internal, "查询子区划失败")
		}
		if children > 0 {
			return nil, status.Error(codes.InvalidArgument, "存在下级区划，不能直接调整上级")
		}
	}
	updates := map[string]any{
		"parent_code":   parentCode,
		"ancestors":     ancestors,
		"name":          name,
		"province_code": strings.TrimSpace(req.GetProvinceCode()),
		"province_name": strings.TrimSpace(req.GetProvinceName()),
		"city_code":     strings.TrimSpace(req.GetCityCode()),
		"city_name":     strings.TrimSpace(req.GetCityName()),
		"district_code": strings.TrimSpace(req.GetDistrictCode()),
		"district_name": strings.TrimSpace(req.GetDistrictName()),
		"region_level":  int(req.GetRegionLevel()),
		"sort":          int(req.GetSort()),
		"remark":        strings.TrimSpace(req.GetRemark()),
		"is_deleted":    0,
	}
	if err := s.svcCtx.DB.WithContext(ctx).Model(&model.Region{}).Where("code = ?", code).Updates(updates).Error; err != nil {
		logx.WithContext(ctx).Errorf("update region failed: %v", err)
		return nil, status.Error(codes.Internal, "update region failed")
	}
	return &systemv1.SaveRegionResponse{Code: code}, nil
}

// DeleteRegions 批量逻辑删除行政区划节点。
func (s *SystemServer) DeleteRegions(ctx context.Context, req *systemv1.DeleteRegionsRequest) (*systemv1.DeleteRegionsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if req == nil || len(req.GetCodes()) == 0 {
		return &systemv1.DeleteRegionsResponse{Affected: 0}, nil
	}

	validCodes := make([]string, 0, len(req.GetCodes()))
	for _, c := range req.GetCodes() {
		if trimmed := strings.TrimSpace(c); trimmed != "" {
			validCodes = append(validCodes, trimmed)
		}
	}
	if len(validCodes) == 0 {
		return &systemv1.DeleteRegionsResponse{Affected: 0}, nil
	}

	for _, code := range validCodes {
		if code == "00" {
			return nil, status.Error(codes.InvalidArgument, "根区划不可删除")
		}
	}
	var children int64
	if err := s.svcCtx.DB.WithContext(ctx).Model(&model.Region{}).Where("parent_code IN ? AND is_deleted = 0", validCodes).Count(&children).Error; err != nil {
		return nil, status.Error(codes.Internal, "查询子区划失败")
	}
	if children > 0 {
		return nil, status.Error(codes.InvalidArgument, "存在下级区划，请先处理子项")
	}
	res := s.svcCtx.DB.WithContext(ctx).Model(&model.Region{}).Where("code IN ? AND is_deleted = 0", validCodes).Update("is_deleted", 1)
	if res.Error != nil {
		logx.WithContext(ctx).Errorf("delete regions failed: %v", res.Error)
		return nil, status.Error(codes.Internal, "delete regions failed")
	}
	return &systemv1.DeleteRegionsResponse{Affected: res.RowsAffected}, nil
}

func toRegionInfo(r model.Region) *systemv1.RegionInfo {
	return &systemv1.RegionInfo{
		Code:         r.Code,
		ParentCode:   r.ParentCode,
		Ancestors:    r.Ancestors,
		Name:         r.Name,
		ProvinceCode: r.ProvinceCode,
		ProvinceName: r.ProvinceName,
		CityCode:     r.CityCode,
		CityName:     r.CityName,
		DistrictCode: r.DistrictCode,
		DistrictName: r.DistrictName,
		RegionLevel:  int32(r.RegionLevel),
		Sort:         int32(r.Sort),
		Remark:       r.Remark,
	}
}

func buildRegionTree(regions []model.Region, parentCodeFilter string) []*systemv1.RegionInfo {
	if len(regions) == 0 {
		return nil
	}
	nodes := make([]*systemv1.RegionInfo, len(regions))
	nodeMap := make(map[string]*systemv1.RegionInfo, len(regions))
	for i, r := range regions {
		node := toRegionInfo(r)
		nodes[i] = node
		nodeMap[node.Code] = node
	}

	var roots []*systemv1.RegionInfo
	for _, node := range nodes {
		if node.ParentCode != "" && node.ParentCode != "0" {
			if parent, ok := nodeMap[node.ParentCode]; ok {
				parent.Children = append(parent.Children, node)
				continue
			}
		}
		roots = append(roots, node)
	}

	if parentCodeFilter != "" {
		if parentNode, ok := nodeMap[parentCodeFilter]; ok {
			return parentNode.Children
		}
		var matched []*systemv1.RegionInfo
		for _, node := range nodes {
			if node.ParentCode == parentCodeFilter {
				matched = append(matched, node)
			}
		}
		return matched
	}
	return roots
}

// executeWithRBACOutbox 在同一本地数据库事务中执行 RBAC 写操作并将权限变更事件原子落盘至 `blade_mq_outbox`（若表存在），
// 事务提交后立即推进一次 OutboxRelay 扫描投递；若测试环境未迁移 Outbox 表则回退至直接发布。
func (s *SystemServer) executeWithRBACOutbox(
	ctx context.Context,
	action string,
	roleIDs []int64,
	userIDs []int64,
	bizFn func(tx *gorm.DB) error,
) error {
	tenantID := tenant.FromTenant(ctx)
	ev := event.RBACChangedEvent{
		TenantID: rbacChangedTenant(tenantID, action),
		Action:   action,
		RoleIDs:  roleIDs,
		UserIDs:  userIDs,
	}

	if s.svcCtx.MQBroker != nil && s.svcCtx.DB.Migrator().HasTable(&mq.OutboxRecord{}) {
		if err := mq.ExecuteInTx(ctx, s.svcCtx.DB, event.TopicRBACChanged, ev, bizFn, mq.WithKey(tenantID)); err != nil {
			return err
		}
		s.flushOutboxOnce(ctx)
		return nil
	}

	if err := s.svcCtx.DB.WithContext(ctx).Transaction(bizFn); err != nil {
		return err
	}
	s.publishRBACChanged(ctx, action, roleIDs, userIDs)
	return nil
}

func (s *SystemServer) flushOutboxOnce(ctx context.Context) {
	if s == nil || s.svcCtx == nil || s.svcCtx.DB == nil || s.svcCtx.MQBroker == nil {
		return
	}
	relay := s.svcCtx.OutboxRelay
	if relay == nil {
		relay = mq.NewOutboxRelay(s.svcCtx.DB, s.svcCtx.MQBroker, mq.OutboxRelayOptions{
			LockKey: "blade:mq:outbox:relay:system:lock",
		})
	}
	_, _ = relay.ProcessPendingOnce(ctx)
}

// publishRBACChanged 向消息队列发布 RBAC 权限变更广播事件，通知所有网关实例实时失效权限缓存。
func (s *SystemServer) publishRBACChanged(ctx context.Context, action string, roleIDs []int64, userIDs []int64) {
	if s == nil || s.svcCtx == nil {
		return
	}
	broker := s.svcCtx.MQBroker
	if broker == nil {
		return
	}
	tenantID := tenant.FromTenant(ctx)
	ev := event.RBACChangedEvent{
		TenantID: rbacChangedTenant(tenantID, action),
		Action:   action,
		RoleIDs:  roleIDs,
		UserIDs:  userIDs,
	}
	if err := broker.Publish(ctx, event.TopicRBACChanged, ev, mq.WithKey(tenantID)); err != nil {
		logx.WithContext(ctx).Errorf("[system-rbac] publish rbac changed event failed: %v", err)
	}
}

func normalizePage(current, size int64) (int64, int64) {
	if current <= 0 {
		current = 1
	}
	if size <= 0 {
		size = 10
	}
	if size > maxPageSize {
		size = maxPageSize
	}
	return current, size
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

func buildDeptTree(depts []model.Dept) []*systemv1.DeptInfo {
	if len(depts) == 0 {
		return nil
	}

	nodes := make([]*systemv1.DeptInfo, len(depts))
	nodeMap := make(map[int64]*systemv1.DeptInfo, len(depts))
	for i, d := range depts {
		node := &systemv1.DeptInfo{
			Id:       d.ID.Int64(),
			TenantId: d.TenantID,
			ParentId: d.ParentID.Int64(),
			DeptName: d.DeptName,
			FullName: d.FullName,
			Sort:     int32(d.Sort),
			Remark:   d.Remark,
		}
		nodes[i] = node
		nodeMap[node.Id] = node
	}

	var roots []*systemv1.DeptInfo
	for _, node := range nodes {
		if node.ParentId != 0 {
			if parent, ok := nodeMap[node.ParentId]; ok {
				parent.Children = append(parent.Children, node)
				continue
			}
		}
		roots = append(roots, node)
	}
	return roots
}

func parseRoleIDList(raw string) []int64 {
	parts := strings.Split(raw, ",")
	ids := make([]int64, 0, len(parts))
	seen := make(map[int64]struct{}, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		if id, err := strconv.ParseInt(p, 10, 64); err == nil && id > 0 {
			if _, exists := seen[id]; !exists {
				seen[id] = struct{}{}
				ids = append(ids, id)
			}
		}
	}
	return ids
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

// isSuperAdmin 判断逗号分隔的角色字符串中是否包含超级管理员角色（administrator 或 admin）。
func isSuperAdmin(roleNames string) bool {
	for _, r := range strings.Split(roleNames, ",") {
		lower := strings.ToLower(strings.TrimSpace(r))
		if lower == "administrator" || lower == "admin" {
			return true
		}
	}
	return false
}

// collectDeptAndChildIDs 递归收集当前租户下指定部门及其所有子孙部门的主键 ID 列表。
func (s *SystemServer) collectDeptAndChildIDs(ctx context.Context, rootDeptID int64) ([]int64, error) {
	if rootDeptID <= 0 {
		return nil, nil
	}
	var depts []model.Dept
	if err := s.svcCtx.DB.WithContext(ctx).Where("is_deleted = 0").Find(&depts).Error; err != nil {
		return nil, status.Error(codes.Internal, "查询部门范围失败")
	}
	childrenMap := make(map[int64][]int64, len(depts))
	for _, d := range depts {
		pid := d.ParentID.Int64()
		childrenMap[pid] = append(childrenMap[pid], d.ID.Int64())
	}

	result := make([]int64, 0, 8)
	visited := make(map[int64]struct{})
	queue := []int64{rootDeptID}
	for len(queue) > 0 {
		curr := queue[0]
		queue = queue[1:]
		if _, ok := visited[curr]; ok {
			continue
		}
		visited[curr] = struct{}{}
		result = append(result, curr)
		for _, childID := range childrenMap[curr] {
			if _, ok := visited[childID]; !ok {
				queue = append(queue, childID)
			}
		}
	}
	return result, nil
}

// validateDeptParent 校验父部门在当前租户存在且未删除，并防止将父部门设为自身或后代部门形成环。
func (s *SystemServer) validateDeptParent(ctx context.Context, selfID, parentID int64) error {
	if parentID <= 0 {
		return nil
	}
	if selfID > 0 && parentID == selfID {
		return status.Error(codes.InvalidArgument, "上级部门不能选择当前部门自身")
	}
	var depts []model.Dept
	if err := s.svcCtx.DB.WithContext(ctx).
		Select("id", "parent_id").
		Where("is_deleted = 0").
		Find(&depts).Error; err != nil {
		logx.WithContext(ctx).Errorf("query depts for parent check failed: %v", err)
		return status.Error(codes.Internal, "查询上级部门失败")
	}
	parentMap := make(map[int64]int64, len(depts))
	for _, d := range depts {
		parentMap[d.ID.Int64()] = d.ParentID.Int64()
	}
	if _, ok := parentMap[parentID]; !ok {
		return status.Error(codes.InvalidArgument, "上级部门不存在或不属于当前租户")
	}
	if selfID > 0 {
		visited := make(map[int64]struct{}, len(depts))
		curr := parentID
		for curr > 0 {
			if curr == selfID {
				return status.Error(codes.InvalidArgument, "上级部门不能为当前部门或其子部门")
			}
			if _, seen := visited[curr]; seen {
				return status.Error(codes.InvalidArgument, "部门层级存在循环引用")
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

// validateDictParent 校验父字典存在且未删除，并防止将父字典设为自身或后代字典形成环。
func (s *SystemServer) validateDictParent(ctx context.Context, selfID, parentID int64) error {
	if parentID <= 0 {
		return nil
	}
	if selfID > 0 && parentID == selfID {
		return status.Error(codes.InvalidArgument, "上级字典不能选择当前字典自身")
	}
	var dicts []model.Dict
	if err := s.svcCtx.DB.WithContext(ctx).
		Select("id", "parent_id").
		Where("is_deleted = 0").
		Find(&dicts).Error; err != nil {
		logx.WithContext(ctx).Errorf("query dicts for parent check failed: %v", err)
		return status.Error(codes.Internal, "查询上级字典失败")
	}
	parentMap := make(map[int64]int64, len(dicts))
	for _, d := range dicts {
		parentMap[d.ID.Int64()] = d.ParentID.Int64()
	}
	if _, ok := parentMap[parentID]; !ok {
		return status.Error(codes.InvalidArgument, "上级字典不存在或已删除")
	}
	if selfID > 0 {
		visited := make(map[int64]struct{}, len(dicts))
		curr := parentID
		for curr > 0 {
			if curr == selfID {
				return status.Error(codes.InvalidArgument, "上级字典不能为当前字典或其子字典项")
			}
			if _, seen := visited[curr]; seen {
				return status.Error(codes.InvalidArgument, "字典层级存在循环引用")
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
		logx.WithContext(ctx).Errorf("query roles for parent check failed: %v", err)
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

// rbacChangedTenant 全局菜单变更失效全部租户权限，其余授权变更保持租户隔离。
func rbacChangedTenant(tenantID, action string) string {
	if action == "save_menu" || action == "delete_menus" {
		return ""
	}
	return tenantID
}
