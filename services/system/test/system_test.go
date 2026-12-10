// Package test 提供系统管理与 RBAC 权限微服务的端到端集成测试。
package test

import (
	"context"
	"encoding/json"
	"net"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/alicebob/miniredis/v2"
	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"golang.org/x/crypto/bcrypt"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"

	"github.com/go-blade/api/events"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/errorlog"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/mq"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/config"
	"github.com/go-blade/services/system/internal/model"
	"github.com/go-blade/services/system/internal/server"
	"github.com/go-blade/services/system/internal/svc"
)

func TestSystemService_E2E_Workflow(t *testing.T) {
	// 1. 初始化 SQLite 内存数据库，挂载多租户隔离、自动审计与行级数据权限插件并迁移全部模型
	db, err := gorm.Open(sqlite.Open("file:system_test?mode=memory&cache=shared"), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.Use(database.NewAuditPlugin()))
	require.NoError(t, db.Use(database.NewDataScopePlugin()))

	err = db.AutoMigrate(
		&model.Tenant{},
		&model.Menu{},
		&model.User{},
		&model.Role{},
		&model.RoleMenu{},
		&model.Dept{},
		&model.Dict{},
		&model.AuditLog{},
		&model.Param{},
		&mq.OutboxRecord{},
	)
	require.NoError(t, err)

	ctx000000 := tenant.WithTenant(context.Background(), "000000")
	ctx100001 := tenant.WithTenant(context.Background(), "100001")

	// 插入两个租户 ("000000" 和 "100001")
	require.NoError(t, db.WithContext(ctx000000).Create(&model.Tenant{
		ID:            1,
		TenantID:      "000000",
		TenantName:    "顶级管理租户",
		Linkman:       "系统管理员",
		ContactNumber: "18888888888",
		Status:        1,
	}).Error)
	require.NoError(t, db.WithContext(ctx100001).Create(&model.Tenant{
		ID:            2,
		TenantID:      "100001",
		TenantName:    "企业租户A",
		Linkman:       "张经理",
		ContactNumber: "13900000001",
		Status:        1,
	}).Error)

	// 插入角色（管理员角色 1，普通用户角色 2）
	require.NoError(t, db.WithContext(ctx000000).Create(&model.Role{
		ID:        1,
		TenantID:  "000000",
		RoleName:  "超级管理员",
		RoleAlias: "administrator",
		Sort:      1,
	}).Error)
	require.NoError(t, db.WithContext(ctx000000).Create(&model.Role{
		ID:        2,
		TenantID:  "000000",
		RoleName:  "普通员工",
		RoleAlias: "user",
		Sort:      2,
	}).Error)

	// 插入菜单与按钮权限
	// 菜单 1001: 系统管理（仅管理员角色 1 拥有）
	// 按钮 1002: sys:user:add（仅管理员角色 1 拥有）
	// 菜单 2001: 工作台（管理员角色 1 与普通角色 2 均拥有）
	// 按钮 2002: desk:notice:view（普通角色 2 拥有）
	menus := []*model.Menu{
		{
			ID:        1001,
			ParentID:  0,
			Code:      "sys",
			Name:      "系统管理",
			Path:      "/sys",
			Component: "Layout",
			Category:  1,
			Sort:      1,
		},
		{
			ID:       1002,
			ParentID: 1001,
			Code:     "sys_user_add",
			Name:     "新增用户",
			Category: 2,
			Action:   "sys:user:add",
			Sort:     1,
		},
		{
			ID:        2001,
			ParentID:  0,
			Code:      "desk",
			Name:      "工作台",
			Path:      "/desk",
			Component: "views/desk/index",
			Category:  1,
			Sort:      2,
		},
		{
			ID:       2002,
			ParentID: 2001,
			Code:     "desk_notice_view",
			Name:     "查看通知",
			Category: 2,
			Action:   "desk:notice:view",
			Sort:     1,
		},
	}
	for _, m := range menus {
		require.NoError(t, db.Create(m).Error)
	}

	// 插入角色菜单关联
	roleMenus := []*model.RoleMenu{
		{ID: 1, RoleID: 1, MenuID: 1001},
		{ID: 2, RoleID: 1, MenuID: 1002},
		{ID: 3, RoleID: 1, MenuID: 2001},
		{ID: 4, RoleID: 2, MenuID: 2001},
		{ID: 5, RoleID: 2, MenuID: 2002},
	}
	for _, rm := range roleMenus {
		require.NoError(t, db.Create(rm).Error)
	}

	// 插入管理员用户与普通用户（租户 000000）
	adminUserID := int64(1123598821738675200)
	normalUserID := int64(1123598821738675201)

	require.NoError(t, db.WithContext(ctx000000).Create(&model.User{
		ID:       1123598821738675200,
		TenantID: "000000",
		Account:  "admin",
		Password: "hashed_password",
		Name:     "管理员",
		RealName: "系统管理员",
		Email:    "admin@blade.com",
		Phone:    "18888888888",
		DeptID:   100,
		RoleID:   "1",
		Status:   1,
	}).Error)

	require.NoError(t, db.WithContext(ctx000000).Create(&model.User{
		ID:       1123598821738675201,
		TenantID: "000000",
		Account:  "normal_user",
		Password: "hashed_password",
		Name:     "普通员工张三",
		RealName: "张三",
		Email:    "user@blade.com",
		Phone:    "13800000001",
		DeptID:   101,
		RoleID:   "2",
		Status:   1,
	}).Error)

	// 2. 构造 ServiceContext 并拉起 gRPC Server（启用后台 OutboxRelay）
	svcCtx := svc.NewServiceContext(config.Config{LegacyUserIdentity: true})
	svcCtx.DB = db
	svcCtx.StartOutboxRelay(context.Background())
	defer svcCtx.StopOutboxRelay()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer lis.Close()

	grpcServer := pkgrpc.NewServer()
	systemServer := server.NewSystemServer(svcCtx)
	systemv1.RegisterSystemServiceServer(grpcServer, systemServer)

	go func() {
		_ = grpcServer.Serve(lis)
	}()
	defer grpcServer.Stop()

	// 3. gRPC Client 拨号连接
	conn, err := pkgrpc.Dial(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()

	client := systemv1.NewSystemServiceClient(conn)

	// 4. 验证1：即使在租户 "100001" 上下文中调用 GetTenant("000000") 也能正常查出租户信息（验证 blade_tenant 不会自锁）
	tenantResp, err := client.GetTenant(ctx100001, &systemv1.GetTenantRequest{
		TenantId: "000000",
	})
	require.NoError(t, err)
	require.NotNil(t, tenantResp.Tenant)
	assert.Equal(t, "000000", tenantResp.Tenant.TenantId)
	assert.Equal(t, "顶级管理租户", tenantResp.Tenant.TenantName)

	// 查询不存在的租户返回 NotFound，绝不返回假数据
	_, err = client.GetTenant(ctx000000, &systemv1.GetTenantRequest{
		TenantId: "999999",
	})
	require.Error(t, err)
	assert.Equal(t, codes.NotFound, status.Code(err))

	// 5. 验证2：管理员与普通用户调用 GetUser 和 GetUserRoutes 拿到各自真实的角色、菜单和按钮权限
	adminResp, err := client.GetUser(ctx000000, &systemv1.GetUserRequest{
		UserId: adminUserID,
	})
	require.NoError(t, err)
	require.NotNil(t, adminResp.User)
	assert.Equal(t, "admin", adminResp.User.Account)
	assert.Equal(t, []string{"administrator"}, adminResp.Roles)
	assert.Equal(t, []string{"sys:user:add"}, adminResp.Permissions)

	normalResp, err := client.GetUser(ctx000000, &systemv1.GetUserRequest{
		UserId: normalUserID,
	})
	require.NoError(t, err)
	require.NotNil(t, normalResp.User)
	assert.Equal(t, "normal_user", normalResp.User.Account)
	assert.Equal(t, []string{"user"}, normalResp.Roles)
	assert.Equal(t, []string{"desk:notice:view"}, normalResp.Permissions)
	assert.NotContains(t, normalResp.Permissions, "sys:user:add")

	// 普通用户获取路由：只能拿到 "工作台"，拿不到管理员的 "系统管理"
	normalRoutesResp, err := client.GetUserRoutes(ctx000000, &systemv1.GetUserRoutesRequest{
		UserId: normalUserID,
	})
	require.NoError(t, err)
	require.Len(t, normalRoutesResp.Routes, 1)
	assert.Equal(t, "工作台", normalRoutesResp.Routes[0].Name)
	assert.Equal(t, []string{"desk:notice:view"}, normalRoutesResp.Buttons)

	// 6. 验证3：跨租户隔离 —— 租户 "100001" 无法通过 GetUser 查到租户 "000000" 的用户
	_, err = client.GetUser(ctx100001, &systemv1.GetUserRequest{
		UserId: adminUserID,
	})
	require.Error(t, err)
	assert.Equal(t, codes.NotFound, status.Code(err))

	// 7. 验证4：不存在的用户或无权限角色返回 NotFound 或空菜单，绝不返回演示数据
	_, err = client.GetUser(ctx000000, &systemv1.GetUserRequest{
		UserId: 999999999,
	})
	require.Error(t, err)
	assert.Equal(t, codes.NotFound, status.Code(err))

	emptyRoutesResp, err := client.GetUserRoutes(ctx000000, &systemv1.GetUserRoutesRequest{
		RoleIds: "999",
	})
	require.NoError(t, err)
	assert.Empty(t, emptyRoutesResp.Routes)
	assert.Empty(t, emptyRoutesResp.Buttons)
}

func TestSystemService_CRUD_And_Pagination(t *testing.T) {
	// 1. 初始化 SQLite 内存数据库，挂载 TenantPlugin、AuditPlugin 与 DataScopePlugin
	db, err := gorm.Open(sqlite.Open("file:system_crud_test?mode=memory&cache=shared"), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.Use(database.NewAuditPlugin()))
	require.NoError(t, db.Use(database.NewDataScopePlugin()))

	err = db.AutoMigrate(
		&model.Tenant{},
		&model.Menu{},
		&model.User{},
		&model.Role{},
		&model.RoleMenu{},
		&model.Dept{},
		&model.Dict{},
		&model.AuditLog{},
		&model.Param{},
		&mq.OutboxRecord{},
	)
	require.NoError(t, err)

	svcCtx := svc.NewServiceContext(config.Config{LegacyUserIdentity: true})
	svcCtx.DB = db

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer lis.Close()

	grpcServer := pkgrpc.NewServer()
	systemServer := server.NewSystemServer(svcCtx)
	systemv1.RegisterSystemServiceServer(grpcServer, systemServer)

	go func() {
		_ = grpcServer.Serve(lis)
	}()
	defer grpcServer.Stop()

	conn, err := pkgrpc.Dial(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()

	client := systemv1.NewSystemServiceClient(conn)

	// 构造带当前登录管理员身份 Claims 的上下文，验证 gRPC Metadata 透传与 AuditPlugin 自动填充
	adminClaims := &jwt.BladeClaims{
		TenantID: "000000",
		UserID:   888001,
		DeptID:   999001,
		RoleID:   "1",
		RoleName: "administrator",
		Account:  "admin",
		UserName: "管理员",
	}
	ctxAdmin := tenant.WithTenant(context.Background(), "000000")
	ctxAdmin = jwt.WithClaims(ctxAdmin, adminClaims)
	require.NoError(t, db.WithContext(ctxAdmin).Create(&model.Role{ID: 1, RoleName: "管理员", RoleAlias: "administrator", DataScopeType: 1}).Error)
	require.NoError(t, db.WithContext(ctxAdmin).Create(&[]model.User{
		{ID: 888001, Account: "admin", RoleID: "1", DeptID: 999001, Status: 1},
		{ID: 888002, Account: "editor", RoleID: "1", DeptID: 999002, Status: 1},
	}).Error)

	updaterClaims := &jwt.BladeClaims{
		TenantID: "000000",
		UserID:   888002,
		DeptID:   999002,
		Account:  "editor",
	}
	ctxUpdater := tenant.WithTenant(context.Background(), "000000")
	ctxUpdater = jwt.WithClaims(ctxUpdater, updaterClaims)

	ctxOtherTenant := tenant.WithTenant(context.Background(), "100001")

	// ==================== 1. 部门树 & CRUD 测试 ====================
	rootDeptResp, err := client.SaveDept(ctxAdmin, &systemv1.SaveDeptRequest{
		ParentId: 0,
		DeptName: "研发中心",
		FullName: "集团研发中心",
		Sort:     1,
		Remark:   "一级研发部门",
	})
	require.NoError(t, err)
	require.Greater(t, rootDeptResp.Id, int64(0))

	childDeptResp, err := client.SaveDept(ctxAdmin, &systemv1.SaveDeptRequest{
		ParentId: rootDeptResp.Id,
		DeptName: "后端架构组",
		FullName: "Go 微服务架构组",
		Sort:     1,
		Remark:   "二级部门",
	})
	require.NoError(t, err)
	require.Greater(t, childDeptResp.Id, int64(0))

	// 验证部门审计字段 CreateUser / CreateDept 自动填充
	var createdDept model.Dept
	require.NoError(t, db.WithContext(ctxAdmin).First(&createdDept, rootDeptResp.Id).Error)
	assert.Equal(t, snowflake.ID(888001), createdDept.CreateUser)
	assert.Equal(t, snowflake.ID(999001), createdDept.CreateDept)
	assert.Equal(t, snowflake.ID(888001), createdDept.UpdateUser)

	// 获取部门树，验证父子 Children 自动组装
	deptTreeResp, err := client.GetDeptTree(ctxAdmin, &systemv1.GetDeptTreeRequest{})
	require.NoError(t, err)
	require.Len(t, deptTreeResp.Tree, 1)
	assert.Equal(t, "研发中心", deptTreeResp.Tree[0].DeptName)
	require.Len(t, deptTreeResp.Tree[0].Children, 1)
	assert.Equal(t, "后端架构组", deptTreeResp.Tree[0].Children[0].DeptName)

	// 修改子部门名称并验证 UpdateUser 刷新
	_, err = client.SaveDept(ctxUpdater, &systemv1.SaveDeptRequest{
		Id:       childDeptResp.Id,
		ParentId: rootDeptResp.Id,
		DeptName: "云原生架构组",
		FullName: "云原生平台组",
		Sort:     2,
	})
	require.NoError(t, err)

	var updatedDept model.Dept
	require.NoError(t, db.WithContext(ctxAdmin).First(&updatedDept, childDeptResp.Id).Error)
	assert.Equal(t, "云原生架构组", updatedDept.DeptName)
	assert.Equal(t, snowflake.ID(888002), updatedDept.UpdateUser)

	// 软删除子部门
	delDeptResp, err := client.DeleteDepts(ctxAdmin, &systemv1.DeleteDeptsRequest{
		Ids: []int64{childDeptResp.Id},
	})
	require.NoError(t, err)
	assert.Equal(t, int64(1), delDeptResp.Affected)

	deptTreeAfterDel, err := client.GetDeptTree(ctxAdmin, &systemv1.GetDeptTreeRequest{})
	require.NoError(t, err)
	require.Len(t, deptTreeAfterDel.Tree, 1)
	assert.Empty(t, deptTreeAfterDel.Tree[0].Children)

	// ==================== 2. 角色、菜单 CRUD & 菜单权限分配闭环 ====================
	roleResp, err := client.SaveRole(ctxAdmin, &systemv1.SaveRoleRequest{
		ParentId:  0,
		RoleName:  "研发工程师",
		RoleAlias: "developer",
		Sort:      1,
	})
	require.NoError(t, err)
	require.Greater(t, roleResp.Id, int64(0))

	listRolesResp, err := client.ListRoles(ctxAdmin, &systemv1.ListRolesRequest{
		Current:  1,
		Size:     10,
		RoleName: "研发",
	})
	require.NoError(t, err)
	assert.Equal(t, int64(1), listRolesResp.Total)
	require.Len(t, listRolesResp.Records, 1)
	assert.Equal(t, "developer", listRolesResp.Records[0].RoleAlias)

	// 新增菜单与按钮
	menuRouteResp, err := client.SaveMenu(ctxAdmin, &systemv1.SaveMenuRequest{
		ParentId:  0,
		Code:      "devops",
		Name:      "运维中心",
		Path:      "/devops",
		Component: "Layout",
		Sort:      1,
		Category:  1,
	})
	require.NoError(t, err)
	require.Greater(t, menuRouteResp.Id, int64(0))

	menuBtnResp, err := client.SaveMenu(ctxAdmin, &systemv1.SaveMenuRequest{
		ParentId: menuRouteResp.Id,
		Code:     "devops_deploy",
		Name:     "发布服务",
		Sort:     1,
		Category: 2,
		Action:   "devops:deploy:exec",
	})
	require.NoError(t, err)
	require.Greater(t, menuBtnResp.Id, int64(0))

	menuTreeResp, err := client.GetMenuTree(ctxAdmin, &systemv1.GetMenuTreeRequest{
		Name: "运维",
	})
	require.NoError(t, err)
	require.Len(t, menuTreeResp.List, 1)
	assert.Equal(t, "devops", menuTreeResp.List[0].Code)

	// ==================== 3. 用户 CRUD、分页、密码 Bcrypt & 角色授权即时生效 ====================
	saveUserResp, err := client.SaveUser(ctxAdmin, &systemv1.SaveUserRequest{
		Account:  "dev_lisi",
		Password: "MySecretPassword123",
		Name:     "李四",
		RealName: "李四工程师",
		Email:    "lisi@blade.com",
		Phone:    "13700001111",
		DeptId:   rootDeptResp.Id,
		RoleId:   snowflake.ID(roleResp.Id).String(),
		Status:   1,
	})
	require.NoError(t, err)
	require.Greater(t, saveUserResp.Id, int64(0))

	// 验证数据库中的密码已使用 bcrypt 哈希且审计字段已自动填充
	var dbUser model.User
	require.NoError(t, db.WithContext(ctxAdmin).First(&dbUser, saveUserResp.Id).Error)
	assert.NoError(t, bcrypt.CompareHashAndPassword([]byte(dbUser.Password), []byte("MySecretPassword123")))
	assert.Equal(t, snowflake.ID(888001), dbUser.CreateUser)
	assert.Equal(t, snowflake.ID(999001), dbUser.CreateDept)

	// 分页查询用户
	listUsersResp, err := client.ListUsers(ctxAdmin, &systemv1.ListUsersRequest{
		Current:  1,
		Size:     10,
		Account:  "dev_",
		RealName: "李四",
		DeptId:   rootDeptResp.Id,
	})
	require.NoError(t, err)
	assert.Equal(t, int64(1), listUsersResp.Total)
	require.Len(t, listUsersResp.Records, 1)
	assert.Equal(t, "dev_lisi", listUsersResp.Records[0].Account)

	// 跨租户分页查询用户应为空
	otherTenantUsers, err := client.ListUsers(ctxOtherTenant, &systemv1.ListUsersRequest{
		Current: 1,
		Size:    10,
	})
	require.Error(t, err, "缺少当前租户有效身份时应拒绝读取")
	require.Nil(t, otherTenantUsers)

	// 授权前调用 GetUserRoutes 应为空
	routesBeforeGrant, err := client.GetUserRoutes(ctxAdmin, &systemv1.GetUserRoutesRequest{
		UserId: saveUserResp.Id,
	})
	require.NoError(t, err)
	assert.Empty(t, routesBeforeGrant.Routes)
	assert.Empty(t, routesBeforeGrant.Buttons)

	// 执行 GrantRoleMenus 授权后，调用 GetUserRoutes 立即生效
	grantResp, err := client.GrantRoleMenus(ctxAdmin, &systemv1.GrantRoleMenusRequest{
		RoleIds: []int64{roleResp.Id},
		MenuIds: []int64{menuRouteResp.Id, menuBtnResp.Id},
	})
	require.NoError(t, err)
	assert.True(t, grantResp.Success)

	routesAfterGrant, err := client.GetUserRoutes(ctxAdmin, &systemv1.GetUserRoutesRequest{
		UserId: saveUserResp.Id,
	})
	require.NoError(t, err)
	require.Len(t, routesAfterGrant.Routes, 1)
	assert.Equal(t, "运维中心", routesAfterGrant.Routes[0].Name)
	assert.Equal(t, []string{"devops:deploy:exec"}, routesAfterGrant.Buttons)

	// 修改用户信息
	_, err = client.SaveUser(ctxUpdater, &systemv1.SaveUserRequest{
		Id:       saveUserResp.Id,
		Account:  "dev_lisi",
		Name:     "李四(高级)",
		RealName: "李四架构师",
		Email:    "lisi_sr@blade.com",
		Phone:    "13700002222",
		DeptId:   rootDeptResp.Id,
		RoleId:   snowflake.ID(roleResp.Id).String(),
		Status:   1,
	})
	require.NoError(t, err)

	// 软删除用户
	delUserResp, err := client.DeleteUsers(ctxAdmin, &systemv1.DeleteUsersRequest{
		Ids: []int64{saveUserResp.Id},
	})
	require.NoError(t, err)
	assert.Equal(t, int64(1), delUserResp.Affected)

	listUsersAfterDel, err := client.ListUsers(ctxAdmin, &systemv1.ListUsersRequest{
		Current: 1,
		Size:    10,
		Account: "dev_lisi",
	})
	require.NoError(t, err)
	assert.Equal(t, int64(0), listUsersAfterDel.Total)

	// ==================== 4. 字典 CRUD & 分页查询测试 ====================
	parentDictResp, err := client.SaveDict(ctxAdmin, &systemv1.SaveDictRequest{
		ParentId:  0,
		Code:      "user_sex",
		DictKey:   "-1",
		DictValue: "性别",
		Sort:      1,
		Remark:    "用户性别字典",
	})
	require.NoError(t, err)
	require.Greater(t, parentDictResp.Id, int64(0))

	childDictResp, err := client.SaveDict(ctxAdmin, &systemv1.SaveDictRequest{
		ParentId:  parentDictResp.Id,
		Code:      "user_sex",
		DictKey:   "1",
		DictValue: "男",
		Sort:      1,
	})
	require.NoError(t, err)
	require.Greater(t, childDictResp.Id, int64(0))

	listDictsResp, err := client.ListDicts(ctxAdmin, &systemv1.ListDictsRequest{
		Current:  1,
		Size:     10,
		Code:     "user_sex",
		ParentId: parentDictResp.Id,
	})
	require.NoError(t, err)
	assert.Equal(t, int64(1), listDictsResp.Total)
	require.Len(t, listDictsResp.Records, 1)
	assert.Equal(t, "男", listDictsResp.Records[0].DictValue)

	// 软删除字典
	delDictResp, err := client.DeleteDicts(ctxAdmin, &systemv1.DeleteDictsRequest{
		Ids: []int64{childDictResp.Id},
	})
	require.NoError(t, err)
	assert.Equal(t, int64(1), delDictResp.Affected)

	listDictsAfterDel, err := client.ListDicts(ctxAdmin, &systemv1.ListDictsRequest{
		Current:  1,
		Size:     10,
		Code:     "user_sex",
		ParentId: parentDictResp.Id,
	})
	require.NoError(t, err)
	assert.Equal(t, int64(0), listDictsAfterDel.Total)

	// 软删除菜单和角色验证
	delMenuResp, err := client.DeleteMenus(ctxAdmin, &systemv1.DeleteMenusRequest{
		Ids: []int64{menuBtnResp.Id},
	})
	require.NoError(t, err)
	assert.Equal(t, int64(1), delMenuResp.Affected)

	delRoleResp, err := client.DeleteRoles(ctxAdmin, &systemv1.DeleteRolesRequest{
		Ids: []int64{roleResp.Id},
	})
	require.NoError(t, err)
	assert.Equal(t, int64(1), delRoleResp.Affected)

	// ==================== 5. 角色 DataScope 行级数据权限自动解析与过滤测试 ====================
	t.Run("Role_DataScope_RowLevel_Filtering", func(t *testing.T) {
		// 创建测试部门树：总部(DeptA) -> 研发部(DeptB) -> 后端组(DeptC)，以及独立的财务部(DeptD)
		deptA, err := client.SaveDept(ctxAdmin, &systemv1.SaveDeptRequest{ParentId: 0, DeptName: "总部"})
		require.NoError(t, err)
		deptB, err := client.SaveDept(ctxAdmin, &systemv1.SaveDeptRequest{ParentId: deptA.Id, DeptName: "研发部"})
		require.NoError(t, err)
		deptC, err := client.SaveDept(ctxAdmin, &systemv1.SaveDeptRequest{ParentId: deptB.Id, DeptName: "后端组"})
		require.NoError(t, err)
		deptD, err := client.SaveDept(ctxAdmin, &systemv1.SaveDeptRequest{ParentId: deptA.Id, DeptName: "财务部"})
		require.NoError(t, err)

		// 创建三种不同 DataScopeType 的角色：
		// Role 3001: 本级部门 (DataScopeDept = 3)
		// Role 3002: 本级及子部门 (DataScopeDeptAndChild = 4)
		// Role 3003: 仅本人数据 (DataScopeSelf = 5)
		roleDeptOnly := &model.Role{
			ID:            3001,
			TenantID:      "000000",
			RoleName:      "部门主管",
			RoleAlias:     "dept_manager",
			DataScopeType: int(database.DataScopeDept),
		}
		roleDeptChild := &model.Role{
			ID:            3002,
			TenantID:      "000000",
			RoleName:      "大区总监",
			RoleAlias:     "director",
			DataScopeType: int(database.DataScopeDeptAndChild),
		}
		roleSelfOnly := &model.Role{
			ID:            3003,
			TenantID:      "000000",
			RoleName:      "普通专员",
			RoleAlias:     "specialist",
			DataScopeType: int(database.DataScopeSelf),
		}
		require.NoError(t, db.WithContext(ctxAdmin).Create(roleDeptOnly).Error)
		require.NoError(t, db.WithContext(ctxAdmin).Create(roleDeptChild).Error)
		require.NoError(t, db.WithContext(ctxAdmin).Create(roleSelfOnly).Error)

		// 构造普通专员上下文（UserID: 990005, DeptID: deptC.Id, RoleID: "3003"）用于创建本人归属的用户
		ctxSelfUser := tenant.WithTenant(context.Background(), "000000")
		ctxSelfUser = jwt.WithClaims(ctxSelfUser, &jwt.BladeClaims{
			TenantID: "000000",
			UserID:   990005,
			DeptID:   deptC.Id,
			RoleID:   "3003",
			RoleName: "specialist",
			Account:  "spec_caller",
		})
		require.NoError(t, db.WithContext(ctxAdmin).Create(&[]model.User{
			{ID: 990005, Account: "ds_caller_self", RoleID: "3003", DeptID: snowflake.ID(deptC.Id), Status: 1},
			{ID: 990001, Account: "ds_caller_dept", RoleID: "3001", DeptID: snowflake.ID(deptB.Id), Status: 1},
			{ID: 990002, Account: "ds_caller_child", RoleID: "3002", DeptID: snowflake.ID(deptB.Id), Status: 1},
		}).Error)
		require.NoError(t, db.Create(&model.Menu{ID: 990100, Code: "fixture_role_grant", Name: "角色分配", Category: 2, Action: "role:grant"}).Error)
		require.NoError(t, db.Create(&model.RoleMenu{ID: 990101, RoleID: 3003, MenuID: 990100}).Error)
		require.NoError(t, db.Create(&model.Menu{ID: 990102, Code: "fixture_user_add", Name: "用户新增", Category: 2, Action: "user:add"}).Error)
		require.NoError(t, db.Create(&model.RoleMenu{ID: 990103, RoleID: 3003, MenuID: 990102}).Error)

		// 分别在不同部门下创建测试用户（统一前缀 "ds_user_" 便于断言）
		_, err = client.SaveUser(ctxAdmin, &systemv1.SaveUserRequest{
			Account: "ds_user_deptB", Name: "研发部员工", DeptId: deptB.Id, RoleId: "3001", Status: 1,
		})
		require.NoError(t, err)
		_, err = client.SaveUser(ctxSelfUser, &systemv1.SaveUserRequest{
			Account: "ds_user_deptC_self", Name: "后端组员工(专员创建)", DeptId: deptC.Id, RoleId: "3003", Status: 1,
		})
		require.NoError(t, err)
		_, err = client.SaveUser(ctxAdmin, &systemv1.SaveUserRequest{
			Account: "ds_user_deptD", Name: "财务部员工", DeptId: deptD.Id, RoleId: "3003", Status: 1,
		})
		require.NoError(t, err)

		// 5.1 超级管理员查询 "ds_user_"：可查看全部 3 名用户
		allList, err := client.ListUsers(ctxAdmin, &systemv1.ListUsersRequest{Current: 1, Size: 10, Account: "ds_user_"})
		require.NoError(t, err)
		assert.Equal(t, int64(3), allList.Total)

		// 5.2 本级部门权限角色 (Role 3001, 所属部门 deptB) 查询 "ds_user_"：仅能看到 deptB 的 1 名用户
		ctxDeptManager := tenant.WithTenant(context.Background(), "000000")
		ctxDeptManager = jwt.WithClaims(ctxDeptManager, &jwt.BladeClaims{
			TenantID: "000000",
			UserID:   990001,
			DeptID:   deptB.Id,
			RoleID:   "3001",
			RoleName: "dept_manager",
			Account:  "mgr_b",
		})
		deptOnlyList, err := client.ListUsers(ctxDeptManager, &systemv1.ListUsersRequest{Current: 1, Size: 10, Account: "ds_user_"})
		require.NoError(t, err)
		assert.Equal(t, int64(1), deptOnlyList.Total)
		require.Len(t, deptOnlyList.Records, 1)
		assert.Equal(t, "ds_user_deptB", deptOnlyList.Records[0].Account)

		// 5.3 本级及子部门权限角色 (Role 3002, 所属部门 deptB，子部门包含 deptC) 查询 "ds_user_"：能看到 deptB 与 deptC 共 2 名用户，看不到财务部 deptD
		ctxDirector := tenant.WithTenant(context.Background(), "000000")
		ctxDirector = jwt.WithClaims(ctxDirector, &jwt.BladeClaims{
			TenantID: "000000",
			UserID:   990002,
			DeptID:   deptB.Id,
			RoleID:   "3002",
			RoleName: "director",
			Account:  "dir_b",
		})
		deptAndChildList, err := client.ListUsers(ctxDirector, &systemv1.ListUsersRequest{Current: 1, Size: 10, Account: "ds_user_"})
		require.NoError(t, err)
		assert.Equal(t, int64(2), deptAndChildList.Total)

		// 5.4 仅本人权限角色 (Role 3003, UserID: 990005) 查询 "ds_user_"：仅能看到本人 (CreateUser = 990005) 创建的 1 名用户
		selfOnlyList, err := client.ListUsers(ctxSelfUser, &systemv1.ListUsersRequest{Current: 1, Size: 10, Account: "ds_user_"})
		require.NoError(t, err)
		assert.Equal(t, int64(1), selfOnlyList.Total)
		require.Len(t, selfOnlyList.Records, 1)
		assert.Equal(t, "ds_user_deptC_self", selfOnlyList.Records[0].Account)

		// 5.5 自定义部门数据权限角色 (DataScopeCustom = 2)：通过 GrantRoleDataScope 授权该角色仅可见 deptC 与 deptD
		roleCustom := &model.Role{
			ID:            3004,
			TenantID:      "000000",
			RoleName:      "跨部门协调员",
			RoleAlias:     "custom_coord",
			DataScopeType: int(database.DataScopeSelf),
		}
		require.NoError(t, db.WithContext(ctxAdmin).Create(roleCustom).Error)
		require.NoError(t, db.WithContext(ctxAdmin).Create(&model.User{ID: 990009, Account: "ds_caller_custom", RoleID: "3004", DeptID: snowflake.ID(deptA.Id), Status: 1}).Error)

		grantDSResp, err := client.GrantRoleDataScope(ctxAdmin, &systemv1.GrantRoleDataScopeRequest{
			RoleId:        3004,
			DataScopeType: int32(database.DataScopeCustom),
			DeptIds:       []int64{deptC.Id, deptD.Id},
		})
		require.NoError(t, err)
		assert.True(t, grantDSResp.Success)

		ctxCustomUser := tenant.WithTenant(context.Background(), "000000")
		ctxCustomUser = jwt.WithClaims(ctxCustomUser, &jwt.BladeClaims{
			TenantID: "000000",
			UserID:   990009,
			DeptID:   deptA.Id,
			RoleID:   "3004",
			RoleName: "custom_coord",
			Account:  "coord_caller",
		})
		customList, err := client.ListUsers(ctxCustomUser, &systemv1.ListUsersRequest{Current: 1, Size: 10, Account: "ds_user_"})
		require.NoError(t, err)
		assert.Equal(t, int64(2), customList.Total, "自定义部门权限角色应仅能查出 deptC 与 deptD 共 2 名用户")
	})

	// ==================== 5.6 系统动态参数 (blade_param) CRUD 与缓存联动测试 ====================
	t.Run("System_Param_CRUD_And_Cache", func(t *testing.T) {
		mr := miniredis.RunT(t)
		rds := zeroredis.MustNewRedis(zeroredis.RedisConf{Host: mr.Addr(), Type: zeroredis.NodeType})
		origRemote := svcCtx.ParamCache.Remote
		svcCtx.ParamCache.Remote = rds
		t.Cleanup(func() { svcCtx.ParamCache.Remote = origRemote })

		saveParamResp, err := client.SaveParam(ctxAdmin, &systemv1.SaveParamRequest{
			ParamName:  "初始密码配置",
			ParamKey:   "account.initPassword",
			ParamValue: "Blade@2026",
			Remark:     "新用户默认初始密码",
		})
		require.NoError(t, err)
		require.Greater(t, saveParamResp.Id, int64(0))

		// 触发租户初始密码解析回源并写入 Scope Epoch + Generation 纯 L2 缓存
		_, err = client.ResetPassword(ctxAdmin, &systemv1.ResetPasswordRequest{
			UserIds: []int64{888002},
		})
		require.NoError(t, err)

		cachedVal, hit, err := svcCtx.ParamCache.GetInScope(ctxAdmin, "000000", "account.initPassword")
		require.NoError(t, err)
		assert.True(t, hit)
		assert.Equal(t, "Blade@2026", cachedVal)

		listParamResp, err := client.ListParams(ctxAdmin, &systemv1.ListParamsRequest{
			Current:  1,
			Size:     10,
			ParamKey: "account.init",
		})
		require.NoError(t, err)
		assert.Equal(t, int64(1), listParamResp.Total)
		require.Len(t, listParamResp.Records, 1)
		assert.Equal(t, "Blade@2026", listParamResp.Records[0].ParamValue)

		// 删除参数并通过 O(1) InvalidateScope 使缓存立即失效
		delParamResp, err := client.DeleteParams(ctxAdmin, &systemv1.DeleteParamsRequest{
			Ids: []int64{saveParamResp.Id},
		})
		require.NoError(t, err)
		assert.Equal(t, int64(1), delParamResp.Affected)

		_, hitAfterDel, _ := svcCtx.ParamCache.GetInScope(ctxAdmin, "000000", "account.initPassword")
		assert.False(t, hitAfterDel)
	})

	// ==================== 5.7 租户生命周期 CRUD 与顶级管理租户保护测试 ====================
	t.Run("Tenant_Lifecycle_CRUD_And_TopTenant_Protection", func(t *testing.T) {
		// 先植入顶级租户 000000
		require.NoError(t, db.WithContext(ctxAdmin).Create(&model.Tenant{
			ID:         1,
			TenantID:   "000000",
			TenantName: "管理组",
			Status:     1,
		}).Error)

		saveTenantResp, err := client.SaveTenant(ctxAdmin, &systemv1.SaveTenantRequest{
			TenantName:    "新创科技租户",
			Linkman:       "王总",
			ContactNumber: "13600009999",
			Address:       "深圳市南山区",
			Status:        1,
		})
		require.NoError(t, err)
		require.Greater(t, saveTenantResp.Id, int64(0))
		require.Len(t, saveTenantResp.TenantId, 6)

		listTenantsResp, err := client.ListTenants(ctxAdmin, &systemv1.ListTenantsRequest{
			Current:    1,
			Size:       10,
			TenantName: "新创科技",
		})
		require.NoError(t, err)
		assert.Equal(t, int64(1), listTenantsResp.Total)

		// 管理租户删除必须明确拒绝，避免前端把零影响行数提示为删除成功。
		_, err = client.DeleteTenants(ctxAdmin, &systemv1.DeleteTenantsRequest{
			Ids: []int64{1},
		})
		require.Equal(t, codes.InvalidArgument, status.Code(err))

		// 删除普通租户正常生效
		delNormalResp, err := client.DeleteTenants(ctxAdmin, &systemv1.DeleteTenantsRequest{
			Ids: []int64{saveTenantResp.Id},
		})
		require.NoError(t, err)
		assert.Equal(t, int64(1), delNormalResp.Affected)
	})

	// ==================== 6. MQ 审计日志异步落库与分页查询 & RBAC 变更广播事件测试 ====================
	t.Run("AuditLog_MQ_Persistence_And_RBAC_Broadcast", func(t *testing.T) {
		rbacEventCh := make(chan events.RBACChangedEvent, 4)
		require.NoError(t, svcCtx.MQBroker.Subscribe(events.TopicRBACChanged, func(ctx context.Context, msg mq.Message) error {
			var ev events.RBACChangedEvent
			if err := msg.DecodeJSON(&ev); err == nil {
				rbacEventCh <- ev
			}
			return nil
		}, mq.WithBroadcast()))

		// 触发一次角色保存，验证 SystemServer 自动向 MQ 发布 TopicRBACChanged 广播事件
		newRoleResp, err := client.SaveRole(ctxAdmin, &systemv1.SaveRoleRequest{
			RoleName:  "审计管理员",
			RoleAlias: "auditor",
			Sort:      5,
		})
		require.NoError(t, err)
		require.Greater(t, newRoleResp.Id, int64(0))

		select {
		case ev := <-rbacEventCh:
			assert.Equal(t, "000000", ev.TenantID)
			assert.Equal(t, "save_role", ev.Action)
			assert.Contains(t, ev.RoleIDs, newRoleResp.Id)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for RBACChangedEvent broadcast")
		}

		// 验证 RBAC 变更广播确实通过 blade_mq_outbox 本地事务发件箱表原子持久化并推进为已发送状态
		var rbacOutboxCount int64
		require.NoError(t, db.Table(mq.OutboxRecord{}.TableName()).
			Where("topic = ? AND status = ?", events.TopicRBACChanged, mq.OutboxStatusSent).
			Count(&rbacOutboxCount).Error)
		assert.GreaterOrEqual(t, rbacOutboxCount, int64(1))

		// 模拟网关通过 MQRecorder 投递两条属于不同租户的脱敏审计日志到 "blade.audit.api"
		mqRec := auditlog.NewMQRecorder(svcCtx.MQBroker)
		require.NoError(t, mqRec.Record(ctxAdmin, auditlog.Entry{
			ID:          snowflake.NextID(),
			TenantID:    "000000",
			ServiceName: "service-gateway",
			UserID:      888001,
			Account:     "admin",
			Method:      "POST",
			Path:        "/blade-system/user/submit",
			RequestBody: `{"account":"new_u","password":"******"}`,
			StatusCode:  200,
			DurationMs:  15,
			ClientIP:    "127.0.0.1",
			TraceID:     "trace-audit-001",
		}))

		require.NoError(t, mqRec.Record(ctxOtherTenant, auditlog.Entry{
			ID:          snowflake.NextID(),
			TenantID:    "100001",
			ServiceName: "service-gateway",
			UserID:      777001,
			Account:     "tenant_admin",
			Method:      "POST",
			Path:        "/blade-system/role/submit",
			RequestBody: `{"role_name":"r1"}`,
			StatusCode:  200,
			DurationMs:  8,
			ClientIP:    "127.0.0.1",
			TraceID:     "trace-audit-002",
		}))

		// 等待 System 异步消费者落库并验证 ListAuditLogs 的多租户隔离与条件过滤
		require.Eventually(t, func() bool {
			resp, qErr := client.ListAuditLogs(ctxAdmin, &systemv1.ListAuditLogsRequest{
				Current: 1,
				Size:    10,
				TraceId: "trace-audit-001",
			})
			return qErr == nil && resp.GetTotal() == 1
		}, 2*time.Second, 15*time.Millisecond)

		auditPage, err := client.ListAuditLogs(ctxAdmin, &systemv1.ListAuditLogsRequest{
			Current: 1,
			Size:    10,
			Account: "admin",
			Method:  "POST",
			Path:    "/blade-system/user",
		})
		require.NoError(t, err)
		assert.Equal(t, int64(1), auditPage.Total)
		require.Len(t, auditPage.Records, 1)
		assert.Equal(t, "trace-audit-001", auditPage.Records[0].TraceId)
		assert.Empty(t, auditPage.Records[0].RequestBody, "ListAuditLogs 列表应裁剪大字段 request_body")

		// 验证通过 GetAuditLog 按需拉取完整脱敏 request_body，且跨租户返回 NotFound
		auditDetail, err := client.GetAuditLog(ctxAdmin, &systemv1.GetAuditLogRequest{Id: auditPage.Records[0].Id})
		require.NoError(t, err)
		require.NotNil(t, auditDetail.GetLog())
		assert.Contains(t, auditDetail.GetLog().GetRequestBody(), "******")

		// 验证租户 000000 看不到租户 100001 的审计日志
		crossTenantAudit, err := client.ListAuditLogs(ctxAdmin, &systemv1.ListAuditLogsRequest{
			Current: 1,
			Size:    10,
			TraceId: "trace-audit-002",
		})
		require.NoError(t, err)
		assert.Equal(t, int64(0), crossTenantAudit.Total)

		var tenant100001Audit model.AuditLog
		require.NoError(t, db.WithContext(tenant.WithTenant(context.Background(), "100001")).Where("trace_id = ?", "trace-audit-002").First(&tenant100001Audit).Error)
		_, err = client.GetAuditLog(ctxAdmin, &systemv1.GetAuditLogRequest{Id: tenant100001Audit.ID.Int64()})
		require.Equal(t, codes.NotFound, status.Code(err))
	})
}

// TestSystemService_Batch2_TreeCycle_DeleteProtection_MenuKeys_And_DataScope 覆盖第二批工单（07-12）在 SystemService 层的业务边界：
// 1. 部门树父节点存在性、自引用/祖先循环拒绝、含子部门删除拒绝；
// 2. 数据字典父节点存在性、自引用/后代循环拒绝、含子字典项删除拒绝；
// 3. 角色父节点存在性、防环、含下级角色/已绑定用户删除拒绝、普通编辑保留 data_scope_type 与 data_scope_dept_ids；
// 4. GetRoleMenuIds 与 GrantRoleMenus 读写闭环、已软删菜单过滤、跨租户角色 NotFound、无 role:grant 权限拒绝；
// 5. GrantRoleDataScope 自定义部门为空/非法/跨租户拒绝、切换非自定义类型自动清空 data_scope_dept_ids。
func TestSystemService_Batch2_TreeCycle_DeleteProtection_MenuKeys_And_DataScope(t *testing.T) {
	db, err := gorm.Open(sqlite.Open("file:system_batch2_test?mode=memory&cache=shared"), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.Use(database.NewAuditPlugin()))
	require.NoError(t, db.Use(database.NewDataScopePlugin()))

	require.NoError(t, db.AutoMigrate(
		&model.Tenant{},
		&model.Menu{},
		&model.User{},
		&model.Role{},
		&model.RoleMenu{},
		&model.Dept{},
		&model.Dict{},
		&model.Post{},
		&mq.OutboxRecord{},
	))

	svcCtx := svc.NewServiceContext(config.Config{LegacyUserIdentity: true})
	svcCtx.DB = db

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer lis.Close()

	grpcServer := pkgrpc.NewServer()
	systemv1.RegisterSystemServiceServer(grpcServer, server.NewSystemServer(svcCtx))
	go func() { _ = grpcServer.Serve(lis) }()
	defer grpcServer.Stop()

	conn, err := pkgrpc.Dial(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	client := systemv1.NewSystemServiceClient(conn)

	ctxAdmin := jwt.WithClaims(tenant.WithTenant(context.Background(), "000000"), &jwt.BladeClaims{
		TenantID: "000000",
		UserID:   10001,
		DeptID:   20001,
		RoleID:   "1",
		RoleName: "administrator",
		Account:  "admin",
	})
	ctxTenantB := jwt.WithClaims(tenant.WithTenant(context.Background(), "100001"), &jwt.BladeClaims{
		TenantID: "100001",
		UserID:   20001,
		DeptID:   30001,
		RoleID:   "11",
		RoleName: "administrator",
		Account:  "tenant_b_admin",
	})

	require.NoError(t, db.WithContext(ctxAdmin).Create(&model.Role{
		ID: 1, TenantID: "000000", RoleName: "超管", RoleAlias: "administrator", DataScopeType: 1,
	}).Error)
	require.NoError(t, db.WithContext(ctxAdmin).Create(&model.User{
		ID: 10001, TenantID: "000000", Account: "admin", Name: "超管", RoleID: "1", DeptID: 20001, Status: 1,
	}).Error)

	require.NoError(t, db.WithContext(ctxTenantB).Create(&model.Role{
		ID: 11, TenantID: "100001", RoleName: "租户B超管", RoleAlias: "administrator", DataScopeType: 1,
	}).Error)
	require.NoError(t, db.WithContext(ctxTenantB).Create(&model.User{
		ID: 20001, TenantID: "100001", Account: "tenant_b_admin", Name: "租户B超管", RoleID: "11", DeptID: 30001, Status: 1,
	}).Error)

	// -------------------- 工单 07：部门树防环与含子部门删除拒绝 --------------------
	t.Run("Dept_CyclePrevention_And_ChildDeleteProtection", func(t *testing.T) {
		// 父部门不存在应拒绝
		_, err := client.SaveDept(ctxAdmin, &systemv1.SaveDeptRequest{
			ParentId: 99999999,
			DeptName: "孤儿部门",
		})
		assert.Equal(t, codes.InvalidArgument, status.Code(err))

		deptRoot, err := client.SaveDept(ctxAdmin, &systemv1.SaveDeptRequest{DeptName: "集团总部"})
		require.NoError(t, err)
		deptMid, err := client.SaveDept(ctxAdmin, &systemv1.SaveDeptRequest{ParentId: deptRoot.Id, DeptName: "研发中心"})
		require.NoError(t, err)
		deptLeaf, err := client.SaveDept(ctxAdmin, &systemv1.SaveDeptRequest{ParentId: deptMid.Id, DeptName: "平台组"})
		require.NoError(t, err)

		// 租户 B 的部门不能作为租户 000000 部门的父节点
		otherTenantDept, err := client.SaveDept(ctxTenantB, &systemv1.SaveDeptRequest{DeptName: "外部租户部门"})
		require.NoError(t, err)
		_, err = client.SaveDept(ctxAdmin, &systemv1.SaveDeptRequest{
			Id:       deptMid.Id,
			ParentId: otherTenantDept.Id,
			DeptName: "研发中心",
		})
		assert.Equal(t, codes.InvalidArgument, status.Code(err))

		// 父节点设为自身 -> 拒绝
		_, err = client.SaveDept(ctxAdmin, &systemv1.SaveDeptRequest{
			Id:       deptRoot.Id,
			ParentId: deptRoot.Id,
			DeptName: "集团总部",
		})
		assert.Equal(t, codes.InvalidArgument, status.Code(err))

		// 父节点设为后代节点 -> 拒绝
		_, err = client.SaveDept(ctxAdmin, &systemv1.SaveDeptRequest{
			Id:       deptRoot.Id,
			ParentId: deptLeaf.Id,
			DeptName: "集团总部",
		})
		assert.Equal(t, codes.InvalidArgument, status.Code(err))

		// 含未删除子部门时删除拒绝
		_, err = client.DeleteDepts(ctxAdmin, &systemv1.DeleteDeptsRequest{Ids: []int64{deptMid.Id}})
		assert.Equal(t, codes.InvalidArgument, status.Code(err))
		assert.Contains(t, status.Convert(err).Message(), "存在子部门")

		// 先删叶子，再删父节点成功
		_, err = client.DeleteDepts(ctxAdmin, &systemv1.DeleteDeptsRequest{Ids: []int64{deptLeaf.Id}})
		require.NoError(t, err)
		_, err = client.DeleteDepts(ctxAdmin, &systemv1.DeleteDeptsRequest{Ids: []int64{deptMid.Id}})
		require.NoError(t, err)
	})

	// -------------------- 工单 08：字典防环与含子项删除拒绝 --------------------
	t.Run("Dict_CyclePrevention_And_ChildDeleteProtection", func(t *testing.T) {
		_, err := client.SaveDict(ctxAdmin, &systemv1.SaveDictRequest{
			ParentId:  88888888,
			Code:      "invalid_parent_dict",
			DictKey:   "1",
			DictValue: "无效父级",
		})
		assert.Equal(t, codes.InvalidArgument, status.Code(err))

		dictRoot, err := client.SaveDict(ctxAdmin, &systemv1.SaveDictRequest{
			Code:      "env_type",
			DictKey:   "-1",
			DictValue: "环境类型",
		})
		require.NoError(t, err)
		dictChild, err := client.SaveDict(ctxAdmin, &systemv1.SaveDictRequest{
			ParentId:  dictRoot.Id,
			Code:      "env_type",
			DictKey:   "1",
			DictValue: "生产环境",
		})
		require.NoError(t, err)

		// 自引用拒绝
		_, err = client.SaveDict(ctxAdmin, &systemv1.SaveDictRequest{
			Id:        dictRoot.Id,
			ParentId:  dictRoot.Id,
			Code:      "env_type",
			DictKey:   "-1",
			DictValue: "环境类型",
		})
		assert.Equal(t, codes.InvalidArgument, status.Code(err))

		// 后代循环拒绝
		_, err = client.SaveDict(ctxAdmin, &systemv1.SaveDictRequest{
			Id:        dictRoot.Id,
			ParentId:  dictChild.Id,
			Code:      "env_type",
			DictKey:   "-1",
			DictValue: "环境类型",
		})
		assert.Equal(t, codes.InvalidArgument, status.Code(err))

		// 含未删除子项时删除拒绝
		_, err = client.DeleteDicts(ctxAdmin, &systemv1.DeleteDictsRequest{Ids: []int64{dictRoot.Id}})
		assert.Equal(t, codes.InvalidArgument, status.Code(err))
		assert.Contains(t, status.Convert(err).Message(), "存在子字典项")

		// 先删子项再删根字典成功
		_, err = client.DeleteDicts(ctxAdmin, &systemv1.DeleteDictsRequest{Ids: []int64{dictChild.Id}})
		require.NoError(t, err)
		_, err = client.DeleteDicts(ctxAdmin, &systemv1.DeleteDictsRequest{Ids: []int64{dictRoot.Id}})
		require.NoError(t, err)
	})

	// -------------------- 工单 10：角色防环、关联保护与普通编辑保留 DataScope --------------------
	t.Run("Role_CyclePrevention_BoundProtection_And_PreserveDataScope", func(t *testing.T) {
		deptCustom, err := client.SaveDept(ctxAdmin, &systemv1.SaveDeptRequest{DeptName: "数据范围测试部门"})
		require.NoError(t, err)

		roleParent, err := client.SaveRole(ctxAdmin, &systemv1.SaveRoleRequest{
			RoleName:  "技术总监",
			RoleAlias: "tech_director",
			Sort:      1,
		})
		require.NoError(t, err)
		roleChild, err := client.SaveRole(ctxAdmin, &systemv1.SaveRoleRequest{
			ParentId:  roleParent.Id,
			RoleName:  "研发组长",
			RoleAlias: "team_lead",
			Sort:      2,
		})
		require.NoError(t, err)

		// 配置自定义数据权限
		_, err = client.GrantRoleDataScope(ctxAdmin, &systemv1.GrantRoleDataScopeRequest{
			RoleId:        roleChild.Id,
			DataScopeType: int32(database.DataScopeCustom),
			DeptIds:       []int64{deptCustom.Id},
		})
		require.NoError(t, err)

		// 角色防环：父角色设为自身或子角色均拒绝
		_, err = client.SaveRole(ctxAdmin, &systemv1.SaveRoleRequest{
			Id:        roleParent.Id,
			ParentId:  roleParent.Id,
			RoleName:  "技术总监",
			RoleAlias: "tech_director",
		})
		assert.Equal(t, codes.InvalidArgument, status.Code(err))

		_, err = client.SaveRole(ctxAdmin, &systemv1.SaveRoleRequest{
			Id:        roleParent.Id,
			ParentId:  roleChild.Id,
			RoleName:  "技术总监",
			RoleAlias: "tech_director",
		})
		assert.Equal(t, codes.InvalidArgument, status.Code(err))

		// 普通角色编辑（未传 DataScopeType，即 0，且清空 ParentId 为 0）不覆盖已有 data_scope_type 与 data_scope_dept_ids
		_, err = client.SaveRole(ctxAdmin, &systemv1.SaveRoleRequest{
			Id:        roleChild.Id,
			ParentId:  0,
			RoleName:  "资深研发组长",
			RoleAlias: "team_lead",
			Sort:      3,
		})
		require.NoError(t, err)

		var persisted model.Role
		require.NoError(t, db.WithContext(ctxAdmin).First(&persisted, roleChild.Id).Error)
		assert.Equal(t, snowflake.ID(0), persisted.ParentID)
		assert.Equal(t, "资深研发组长", persisted.RoleName)
		assert.Equal(t, int(database.DataScopeCustom), persisted.DataScopeType)
		assert.Equal(t, snowflake.ID(deptCustom.Id).String(), persisted.DataScopeDeptIDs)

		// 重新挂回父角色以验证下级角色保护
		_, err = client.SaveRole(ctxAdmin, &systemv1.SaveRoleRequest{
			Id:        roleChild.Id,
			ParentId:  roleParent.Id,
			RoleName:  "资深研发组长",
			RoleAlias: "team_lead",
		})
		require.NoError(t, err)

		// 删除含下级角色的父角色 -> 拒绝
		_, err = client.DeleteRoles(ctxAdmin, &systemv1.DeleteRolesRequest{Ids: []int64{roleParent.Id}})
		assert.Equal(t, codes.InvalidArgument, status.Code(err))
		assert.Contains(t, status.Convert(err).Message(), "存在下级角色")

		// 绑定一名用户到 roleChild，验证已分配用户的角色删除被拒绝
		boundUser, err := client.SaveUser(ctxAdmin, &systemv1.SaveUserRequest{
			Account: "bound_role_user",
			Name:    "绑定角色员工",
			DeptId:  deptCustom.Id,
			RoleId:  snowflake.ID(roleChild.Id).String(),
			Status:  1,
		})
		require.NoError(t, err)

		_, err = client.DeleteRoles(ctxAdmin, &systemv1.DeleteRolesRequest{Ids: []int64{roleChild.Id}})
		assert.Equal(t, codes.InvalidArgument, status.Code(err))
		assert.Contains(t, status.Convert(err).Message(), "角色已分配给用户")

		// 删除用户后即可删除子角色与父角色
		_, err = client.DeleteUsers(ctxAdmin, &systemv1.DeleteUsersRequest{Ids: []int64{boundUser.Id}})
		require.NoError(t, err)
		_, err = client.DeleteRoles(ctxAdmin, &systemv1.DeleteRolesRequest{Ids: []int64{roleChild.Id}})
		require.NoError(t, err)
		_, err = client.DeleteRoles(ctxAdmin, &systemv1.DeleteRolesRequest{Ids: []int64{roleParent.Id}})
		require.NoError(t, err)
	})

	// -------------------- 工单 11 & 12：GetRoleMenuIds 与 GrantRoleDataScope 严格校验 --------------------
	t.Run("RoleMenuIds_And_GrantRoleDataScope_Validation", func(t *testing.T) {
		dept1, err := client.SaveDept(ctxAdmin, &systemv1.SaveDeptRequest{DeptName: "一部"})
		require.NoError(t, err)
		otherDept, err := client.SaveDept(ctxTenantB, &systemv1.SaveDeptRequest{DeptName: "外租户一部"})
		require.NoError(t, err)

		targetRole, err := client.SaveRole(ctxAdmin, &systemv1.SaveRoleRequest{
			RoleName:  "受测角色",
			RoleAlias: "tested_role",
		})
		require.NoError(t, err)
		otherRole, err := client.SaveRole(ctxTenantB, &systemv1.SaveRoleRequest{
			RoleName:  "外租户角色",
			RoleAlias: "other_role",
		})
		require.NoError(t, err)

		menuA, err := client.SaveMenu(ctxAdmin, &systemv1.SaveMenuRequest{Code: "m_a", Name: "菜单A", Category: 1, Path: "/test-a", Component: "Layout"})
		require.NoError(t, err)
		menuB, err := client.SaveMenu(ctxAdmin, &systemv1.SaveMenuRequest{ParentId: menuA.Id, Code: "b_a", Name: "按钮A", Category: 2, Action: "test:a"})
		require.NoError(t, err)

		// 初始为空切片
		initMenuIDs, err := client.GetRoleMenuIds(ctxAdmin, &systemv1.GetRoleMenuIdsRequest{RoleId: targetRole.Id})
		require.NoError(t, err)
		assert.Empty(t, initMenuIDs.MenuIds)

		// 授权并回读（去重且升序）
		_, err = client.GrantRoleMenus(ctxAdmin, &systemv1.GrantRoleMenusRequest{
			RoleIds: []int64{targetRole.Id},
			MenuIds: []int64{menuB.Id, menuA.Id, menuB.Id},
		})
		require.NoError(t, err)

		readBack, err := client.GetRoleMenuIds(ctxAdmin, &systemv1.GetRoleMenuIdsRequest{RoleId: targetRole.Id})
		require.NoError(t, err)
		assert.Equal(t, []int64{menuA.Id, menuB.Id}, readBack.MenuIds)

		// 软删除按钮 menuB 后，GetRoleMenuIds 自动过滤已删除菜单
		_, err = client.DeleteMenus(ctxAdmin, &systemv1.DeleteMenusRequest{Ids: []int64{menuB.Id}})
		require.NoError(t, err)
		afterDelMenu, err := client.GetRoleMenuIds(ctxAdmin, &systemv1.GetRoleMenuIdsRequest{RoleId: targetRole.Id})
		require.NoError(t, err)
		assert.Equal(t, []int64{menuA.Id}, afterDelMenu.MenuIds)

		// 跨租户查询角色菜单返回 NotFound
		_, err = client.GetRoleMenuIds(ctxAdmin, &systemv1.GetRoleMenuIdsRequest{RoleId: otherRole.Id})
		assert.Equal(t, codes.NotFound, status.Code(err))

		// 无 role:grant 权限的普通用户调用 GetRoleMenuIds 返回 PermissionDenied
		noPermRole, err := client.SaveRole(ctxAdmin, &systemv1.SaveRoleRequest{RoleName: "无授权权限角色", RoleAlias: "no_grant"})
		require.NoError(t, err)
		noPermUser, err := client.SaveUser(ctxAdmin, &systemv1.SaveUserRequest{
			Account: "no_grant_user", Name: "普通人", DeptId: dept1.Id, RoleId: snowflake.ID(noPermRole.Id).String(), Status: 1,
		})
		require.NoError(t, err)
		ctxNoPerm := jwt.WithClaims(tenant.WithTenant(context.Background(), "000000"), &jwt.BladeClaims{
			TenantID: "000000", UserID: noPermUser.Id, DeptID: dept1.Id, RoleID: snowflake.ID(noPermRole.Id).String(), RoleName: "no_grant", Account: "no_grant_user",
		})
		_, err = client.GetRoleMenuIds(ctxNoPerm, &systemv1.GetRoleMenuIdsRequest{RoleId: targetRole.Id})
		assert.Equal(t, codes.PermissionDenied, status.Code(err))

		// GrantRoleDataScope：自定义范围为空部门 -> 拒绝
		_, err = client.GrantRoleDataScope(ctxAdmin, &systemv1.GrantRoleDataScopeRequest{
			RoleId:        targetRole.Id,
			DataScopeType: int32(database.DataScopeCustom),
			DeptIds:       nil,
		})
		assert.Equal(t, codes.InvalidArgument, status.Code(err))

		// GrantRoleDataScope：自定义范围含外租户部门 -> 拒绝
		_, err = client.GrantRoleDataScope(ctxAdmin, &systemv1.GrantRoleDataScopeRequest{
			RoleId:        targetRole.Id,
			DataScopeType: int32(database.DataScopeCustom),
			DeptIds:       []int64{dept1.Id, otherDept.Id},
		})
		assert.Equal(t, codes.InvalidArgument, status.Code(err))

		// 合法设置自定义部门范围
		_, err = client.GrantRoleDataScope(ctxAdmin, &systemv1.GrantRoleDataScopeRequest{
			RoleId:        targetRole.Id,
			DataScopeType: int32(database.DataScopeCustom),
			DeptIds:       []int64{dept1.Id},
		})
		require.NoError(t, err)

		// 切换为非自定义范围（如 DataScopeDept = 3），即使请求附带旧 DeptIds 也必须强制清空 data_scope_dept_ids
		_, err = client.GrantRoleDataScope(ctxAdmin, &systemv1.GrantRoleDataScopeRequest{
			RoleId:        targetRole.Id,
			DataScopeType: int32(database.DataScopeDept),
			DeptIds:       []int64{dept1.Id},
		})
		require.NoError(t, err)

		var updatedRole model.Role
		require.NoError(t, db.WithContext(ctxAdmin).First(&updatedRole, targetRole.Id).Error)
		assert.Equal(t, int(database.DataScopeDept), updatedRole.DataScopeType)
		assert.Equal(t, "", updatedRole.DataScopeDeptIDs)
	})
}

type captureErrorLogBroker struct {
	handlers map[string]mq.HandlerFunc
}

func (b *captureErrorLogBroker) Publish(context.Context, string, any, ...mq.PublishOption) error {
	return nil
}

func (b *captureErrorLogBroker) Subscribe(topic string, handler mq.HandlerFunc, _ ...mq.SubscribeOption) error {
	if b.handlers == nil {
		b.handlers = make(map[string]mq.HandlerFunc)
	}
	b.handlers[topic] = handler
	return nil
}

func (b *captureErrorLogBroker) Close(context.Context) error {
	return nil
}

// TestSystemService_ErrorLogConsumer_Idempotency 验证 RegisterErrorLogConsumer 在重复投递相同异常日志 ID
// 及 entry.ID == 0 时从 msg.ID 解析雪花 ID 场景下均具备幂等落库能力，且不会因主键冲突报错转发至 .dlq。
func TestSystemService_ErrorLogConsumer_Idempotency(t *testing.T) {
	t.Run("RealBroker_DuplicateEntryID_IdempotentAndNoDLQ", func(t *testing.T) {
		db, err := gorm.Open(sqlite.Open("file:system_errorlog_idem_real?mode=memory&cache=shared"), &gorm.Config{})
		require.NoError(t, err)
		require.NoError(t, db.Use(tenant.NewTenantPlugin()))
		require.NoError(t, db.Use(database.NewAuditPlugin()))
		require.NoError(t, db.AutoMigrate(&model.ErrorLog{}))

		svcCtx := svc.NewServiceContext(config.Config{LegacyUserIdentity: true})
		svcCtx.DB = db
		defer func() {
			if svcCtx.MQBroker != nil {
				_ = svcCtx.MQBroker.Close(context.Background())
			}
		}()

		var dlqCount atomic.Int32
		require.NoError(t, svcCtx.MQBroker.Subscribe(errorlog.ErrorLogEventTopic+mq.DLQTopicSuffix, func(ctx context.Context, msg mq.Message) error {
			dlqCount.Add(1)
			return nil
		}))

		ctx := tenant.WithTenant(context.Background(), "000000")
		duplicateID := snowflake.NextID()
		entry := errorlog.Entry{
			ID:          duplicateID,
			TenantID:    "000000",
			ServiceName: "service-gateway",
			UserID:      888001,
			Account:     "admin",
			Method:      "POST",
			Path:        "/blade-system/user/submit",
			StatusCode:  500,
			ErrorType:   "internal_error",
			ErrorMsg:    "simulated internal failure",
			ClientIP:    "127.0.0.1",
			TraceID:     "trace-err-idem-001",
			CreatedAt:   time.Now().UTC().Truncate(time.Millisecond),
		}

		// 重复投递相同 ID 的异常日志两次
		require.NoError(t, svcCtx.MQBroker.Publish(ctx, errorlog.ErrorLogEventTopic, entry))
		require.NoError(t, svcCtx.MQBroker.Publish(ctx, errorlog.ErrorLogEventTopic, entry))

		require.Eventually(t, func() bool {
			var count int64
			if qErr := db.WithContext(ctx).Model(&model.ErrorLog{}).Where("id = ?", duplicateID).Count(&count).Error; qErr != nil {
				return false
			}
			return count == 1
		}, 2*time.Second, 15*time.Millisecond)

		// 等待短暂窗口确保第二次投递也已被消费处理完毕且未触发重复写入或进 DLQ
		time.Sleep(100 * time.Millisecond)

		var total int64
		require.NoError(t, db.WithContext(ctx).Model(&model.ErrorLog{}).Where("id = ?", duplicateID).Count(&total).Error)
		assert.Equal(t, int64(1), total, "相同 ID 异常日志重复投递应幂等仅落库 1 条")
		assert.Zero(t, dlqCount.Load(), "幂等命中冲突时不应报错并转发至 .dlq")

		var stored model.ErrorLog
		require.NoError(t, db.WithContext(ctx).First(&stored, duplicateID).Error)
		assert.Equal(t, "trace-err-idem-001", stored.TraceID)
		assert.Equal(t, "internal_error", stored.ErrorType)
	})

	t.Run("MsgIDFallback_DuplicateDelivery_Idempotent", func(t *testing.T) {
		db, err := gorm.Open(sqlite.Open("file:system_errorlog_idem_msgid?mode=memory&cache=shared"), &gorm.Config{})
		require.NoError(t, err)
		require.NoError(t, db.Use(tenant.NewTenantPlugin()))
		require.NoError(t, db.Use(database.NewAuditPlugin()))
		require.NoError(t, db.AutoMigrate(&model.ErrorLog{}))

		spyBroker := &captureErrorLogBroker{}
		svcCtx := svc.NewServiceContext(config.Config{LegacyUserIdentity: true}, spyBroker)
		svcCtx.DB = db

		handler, ok := spyBroker.handlers[errorlog.ErrorLogEventTopic]
		require.True(t, ok, "应已注册 blade.log.error 消费者")

		payload, err := json.Marshal(errorlog.Entry{
			ID:          0, // 显式为 0，验证兜底解析 msg.ID
			TenantID:    "100001",
			ServiceName: "service-gateway",
			Method:      "GET",
			Path:        "/blade-system/menu/routes",
			StatusCode:  500,
			ErrorType:   "panic",
			ErrorMsg:    "panic recovered",
			TraceID:     "trace-err-msgid-002",
			CreatedAt:   time.Now().UTC().Truncate(time.Millisecond),
		})
		require.NoError(t, err)

		const expectedID = int64(1782390182301001)
		msg := mq.Message{
			ID:       "1782390182301001",
			Topic:    errorlog.ErrorLogEventTopic,
			Payload:  payload,
			TenantID: "100001",
			TraceID:  "trace-err-msgid-002",
		}

		ctx := tenant.WithTenant(context.Background(), "100001")
		require.NoError(t, handler(ctx, msg))
		require.NoError(t, handler(ctx, msg))

		var total int64
		require.NoError(t, db.WithContext(ctx).Model(&model.ErrorLog{}).Where("id = ?", expectedID).Count(&total).Error)
		assert.Equal(t, int64(1), total, "entry.ID == 0 时按 msg.ID 解析并重复投递应仅落库 1 条")
	})
}

// TestSystemService_LogConsumers_Hardening 验证 BE-04 审计与异常日志 MQ 消费端加固：
// 1. 缺失与非 UTC CreatedAt 统一归一化为 UTC；
// 2. 全部定长 varchar(N) 列按 UTF-8 rune 截断防 PostgreSQL SQLSTATE 22001；
// 3. RegisterErrorLogConsumer 移除逐条 HasTable 元数据查询开销并兼容无表单测环境；
// 4. 异常解码日志走 pkg/logger 结构化输出。
func TestSystemService_LogConsumers_Hardening(t *testing.T) {
	t.Run("AuditAndErrorConsumers_UTCAndRuneColumnTruncation", func(t *testing.T) {
		db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "log_consumers_hardening.db")), &gorm.Config{})
		require.NoError(t, err)
		sqlDB, err := db.DB()
		require.NoError(t, err)
		t.Cleanup(func() { _ = sqlDB.Close() })
		require.NoError(t, db.Use(tenant.NewTenantPlugin()))
		require.NoError(t, db.Use(database.NewAuditPlugin()))
		require.NoError(t, db.AutoMigrate(&model.AuditLog{}, &model.ErrorLog{}))

		spyBroker := &captureErrorLogBroker{}
		svcCtx := &svc.ServiceContext{
			DB:       db,
			MQBroker: spyBroker,
		}
		svcCtx.RegisterAuditLogConsumer()
		svcCtx.RegisterErrorLogConsumer()

		auditHandler := spyBroker.handlers[auditlog.AuditEventTopic]
		errorHandler := spyBroker.handlers[errorlog.ErrorLogEventTopic]
		require.NotNil(t, auditHandler)
		require.NotNil(t, errorHandler)

		localZone := time.FixedZone("UTC+8", 8*3600)
		localTS := time.Date(2026, 12, 7, 16, 30, 0, 0, localZone)
		wantUTC := time.Date(2026, 12, 7, 8, 30, 0, 0, time.UTC)

		auditID := snowflake.NextID()
		auditPayload, err := json.Marshal(auditlog.Entry{
			ID:          auditID,
			TenantID:    "租户编号超长1234567890",
			ServiceName: strings.Repeat("服务名", 30),          // 90 runes > 64
			Account:     strings.Repeat("账号名", 100),         // 300 runes > 254
			Method:      "CUSTOM_LONG_HTTP_METHOD_XYZ",      // > 16
			Path:        "/" + strings.Repeat("路径", 150),    // 301 runes > 255
			Query:       "q=" + strings.Repeat("中文参数", 300), // 1202 runes > 1024
			ClientIP:    strings.Repeat("1", 80),            // > 64
			TraceID:     strings.Repeat("t", 80),            // > 64
			StatusCode:  200,
			CreatedAt:   localTS,
		})
		require.NoError(t, err)
		require.NoError(t, auditHandler(context.Background(), mq.Message{
			ID:      "101",
			Topic:   auditlog.AuditEventTopic,
			Payload: auditPayload,
		}))

		var storedAudit model.AuditLog
		require.NoError(t, db.WithContext(tenant.WithCrossTenant(context.Background())).First(&storedAudit, auditID).Error)
		assert.Equal(t, 12, utf8.RuneCountInString(storedAudit.TenantID))
		assert.Equal(t, 64, utf8.RuneCountInString(storedAudit.ServiceName))
		assert.Equal(t, 254, utf8.RuneCountInString(storedAudit.Account))
		assert.Equal(t, 16, utf8.RuneCountInString(storedAudit.Method))
		assert.Equal(t, 255, utf8.RuneCountInString(storedAudit.Path))
		assert.Equal(t, 1024, utf8.RuneCountInString(storedAudit.QueryParams))
		assert.Equal(t, 64, utf8.RuneCountInString(storedAudit.ClientIP))
		assert.Equal(t, 64, utf8.RuneCountInString(storedAudit.TraceID))
		for _, s := range []string{storedAudit.TenantID, storedAudit.ServiceName, storedAudit.Account, storedAudit.Path, storedAudit.QueryParams} {
			assert.True(t, utf8.ValidString(s))
		}
		assert.True(t, storedAudit.CreatedAt.UTC().Equal(wantUTC), "非 UTC 时间戳必须归一化为 UTC")

		// 验证缺失 CreatedAt 自动填充为当前 UTC，且 ErrorLog 全部 9 个定长列按 rune 截断
		errID := snowflake.NextID()
		before := time.Now().UTC().Add(-2 * time.Second)
		errPayload, err := json.Marshal(errorlog.Entry{
			ID:          errID,
			TenantID:    "错误租户超长编号99999",
			ServiceName: strings.Repeat("异常服务", 25),        // 100 runes > 64
			Account:     strings.Repeat("异常账号", 80),        // 320 runes > 254
			Method:      "VERY_LONG_METHOD_NAME",           // > 16
			Path:        "/" + strings.Repeat("接口", 140),   // 281 runes > 255
			Query:       "k=" + strings.Repeat("查询值", 400), // 1202 runes > 1024
			ErrorType:   strings.Repeat("异常类型", 25),        // 100 runes > 64
			ClientIP:    strings.Repeat("9", 90),           // > 64
			TraceID:     strings.Repeat("x", 90),           // > 64
			StatusCode:  500,
			ErrorMsg:    "internal error",
		})
		require.NoError(t, err)
		require.NoError(t, errorHandler(context.Background(), mq.Message{
			ID:      "102",
			Topic:   errorlog.ErrorLogEventTopic,
			Payload: errPayload,
		}))
		after := time.Now().UTC().Add(2 * time.Second)

		var storedErr model.ErrorLog
		require.NoError(t, db.WithContext(tenant.WithCrossTenant(context.Background())).First(&storedErr, errID).Error)
		assert.Equal(t, 12, utf8.RuneCountInString(storedErr.TenantID))
		assert.Equal(t, 64, utf8.RuneCountInString(storedErr.ServiceName))
		assert.Equal(t, 254, utf8.RuneCountInString(storedErr.Account))
		assert.Equal(t, 16, utf8.RuneCountInString(storedErr.Method))
		assert.Equal(t, 255, utf8.RuneCountInString(storedErr.Path))
		assert.Equal(t, 1024, utf8.RuneCountInString(storedErr.QueryParams))
		assert.Equal(t, 64, utf8.RuneCountInString(storedErr.ErrorType))
		assert.Equal(t, 64, utf8.RuneCountInString(storedErr.ClientIP))
		assert.Equal(t, 64, utf8.RuneCountInString(storedErr.TraceID))
		for _, s := range []string{storedErr.TenantID, storedErr.ServiceName, storedErr.Account, storedErr.Path, storedErr.QueryParams, storedErr.ErrorType} {
			assert.True(t, utf8.ValidString(s))
		}
		assert.False(t, storedErr.CreatedAt.UTC().Before(before))
		assert.False(t, storedErr.CreatedAt.UTC().After(after))
	})

	t.Run("ErrorLogConsumer_AvoidsPerMessageHasTableAndHandlesMissingTable", func(t *testing.T) {
		// 1. 表已存在且启动时 DB 已就绪：消费多条消息期间 HasTable（sqlite_master）查询次数应为 0
		db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "errorlog_hastable_cache.db")), &gorm.Config{})
		require.NoError(t, err)
		sqlDB, err := db.DB()
		require.NoError(t, err)
		t.Cleanup(func() { _ = sqlDB.Close() })
		require.NoError(t, db.Use(tenant.NewTenantPlugin()))
		require.NoError(t, db.AutoMigrate(&model.ErrorLog{}))

		spyBroker := &captureErrorLogBroker{}
		svcCtx := &svc.ServiceContext{
			DB:       db,
			MQBroker: spyBroker,
		}
		svcCtx.RegisterErrorLogConsumer()
		handler := spyBroker.handlers[errorlog.ErrorLogEventTopic]
		require.NotNil(t, handler)

		var metadataChecks atomic.Int32
		countMetadataSQL := func(tx *gorm.DB) {
			if strings.Contains(strings.ToLower(tx.Statement.SQL.String()), "sqlite_master") {
				metadataChecks.Add(1)
			}
		}
		require.NoError(t, db.Callback().Query().After("gorm:query").Register("test:count_meta_query", countMetadataSQL))
		require.NoError(t, db.Callback().Row().After("gorm:row").Register("test:count_meta_row", countMetadataSQL))
		require.NoError(t, db.Callback().Raw().After("gorm:raw").Register("test:count_meta_raw", countMetadataSQL))

		for i := 0; i < 5; i++ {
			payload, mErr := json.Marshal(errorlog.Entry{
				ID:        snowflake.NextID(),
				TenantID:  "000000",
				Method:    "POST",
				Path:      "/blade-test/err",
				ErrorType: "panic",
				ErrorMsg:  "boom",
			})
			require.NoError(t, mErr)
			require.NoError(t, handler(context.Background(), mq.Message{
				Topic:   errorlog.ErrorLogEventTopic,
				Payload: payload,
			}))
		}
		assert.Zero(t, metadataChecks.Load(), "DB 就绪并完成注册缓存后，逐条消费不应再执行 HasTable 元数据查询")

		var count int64
		require.NoError(t, db.WithContext(tenant.WithCrossTenant(context.Background())).Model(&model.ErrorLog{}).Count(&count).Error)
		assert.Equal(t, int64(5), count)

		// 2. 无表单测环境：仅在首条消息探测一次并缓存 false，不报错且不再重复探测
		noTableDB, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "errorlog_missing_table.db")), &gorm.Config{})
		require.NoError(t, err)
		noTableSQLDB, err := noTableDB.DB()
		require.NoError(t, err)
		t.Cleanup(func() { _ = noTableSQLDB.Close() })

		var missingChecks atomic.Int32
		countMissingMeta := func(tx *gorm.DB) {
			if strings.Contains(strings.ToLower(tx.Statement.SQL.String()), "sqlite_master") {
				missingChecks.Add(1)
			}
		}
		require.NoError(t, noTableDB.Callback().Query().After("gorm:query").Register("test:count_missing_query", countMissingMeta))
		require.NoError(t, noTableDB.Callback().Row().After("gorm:row").Register("test:count_missing_row", countMissingMeta))
		require.NoError(t, noTableDB.Callback().Raw().After("gorm:raw").Register("test:count_missing_raw", countMissingMeta))

		spyBroker2 := &captureErrorLogBroker{}
		svcCtx2 := svc.NewServiceContext(config.Config{LegacyUserIdentity: true}, spyBroker2)
		svcCtx2.DB = noTableDB
		handler2 := spyBroker2.handlers[errorlog.ErrorLogEventTopic]
		require.NotNil(t, handler2)

		payload, err := json.Marshal(errorlog.Entry{ID: snowflake.NextID(), TenantID: "000000", ErrorMsg: "ignored"})
		require.NoError(t, err)
		for i := 0; i < 4; i++ {
			require.NoError(t, handler2(context.Background(), mq.Message{
				Topic:   errorlog.ErrorLogEventTopic,
				Payload: payload,
			}))
		}
		assert.Equal(t, int32(1), missingChecks.Load(), "无表环境下应仅探测一次 HasTable 并缓存结果")
	})

	t.Run("DecodeFailuresEmitStructuredPkgLoggerError", func(t *testing.T) {
		capture := logger.CaptureForTest(t)
		db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "log_decode_err.db")), &gorm.Config{})
		require.NoError(t, err)
		sqlDB, err := db.DB()
		require.NoError(t, err)
		t.Cleanup(func() { _ = sqlDB.Close() })
		require.NoError(t, db.AutoMigrate(&model.AuditLog{}, &model.ErrorLog{}))

		spyBroker := &captureErrorLogBroker{}
		svcCtx := &svc.ServiceContext{DB: db, MQBroker: spyBroker}
		svcCtx.RegisterAuditLogConsumer()
		svcCtx.RegisterErrorLogConsumer()

		require.NoError(t, spyBroker.handlers[auditlog.AuditEventTopic](context.Background(), mq.Message{
			ID:      "bad-audit-1",
			Topic:   auditlog.AuditEventTopic,
			Payload: []byte("{invalid-json"),
		}))
		require.NoError(t, spyBroker.handlers[errorlog.ErrorLogEventTopic](context.Background(), mq.Message{
			ID:      "bad-error-1",
			Topic:   errorlog.ErrorLogEventTopic,
			Payload: []byte("{invalid-json"),
		}))

		entries := capture.Entries()
		require.Len(t, entries, 2)
		assert.Equal(t, "ERROR", entries[0][logger.FieldLevel])
		assert.Equal(t, "system.svc", entries[0][logger.FieldComponent])
		assert.Equal(t, "system.audit_consumer.decode_failed", entries[0][logger.FieldEvent])
		assert.Equal(t, "ERROR", entries[1][logger.FieldLevel])
		assert.Equal(t, "system.svc", entries[1][logger.FieldComponent])
		assert.Equal(t, "system.errorlog_consumer.decode_failed", entries[1][logger.FieldEvent])
	})
}
