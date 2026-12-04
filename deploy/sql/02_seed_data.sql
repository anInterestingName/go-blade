-- =============================================================================
-- go-blade 生产级数据库种子数据初始化脚本 (Seed Data)
-- 默认管理员账号：admin@goblade.io，明文密码：admin123，租户编号：000000
-- =============================================================================

USE blade;
SET NAMES utf8mb4;

-- -----------------------------------------------------------------------------
-- 1. 默认顶级管理租户 (000000 - 管理组)
-- -----------------------------------------------------------------------------
INSERT IGNORE INTO `blade_tenant` (
  `id`, `tenant_id`, `tenant_name`, `linkman`, `contact_number`, `address`,
  `create_user`, `create_dept`, `create_time`, `update_user`, `update_time`, `status`, `is_deleted`
) VALUES (
  1123598811738675201, '000000', '管理组', '系统管理员', '18888888888', '上海市浦东新区张江高科技园区',
  1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0
);

-- -----------------------------------------------------------------------------
-- 2. 默认系统角色：超级管理员 (administrator, data_scope_type = 1) 与普通角色 (user, data_scope_type = 3)
-- -----------------------------------------------------------------------------
INSERT IGNORE INTO `blade_role` (
  `id`, `tenant_id`, `parent_id`, `role_name`, `role_alias`, `data_scope_type`, `sort`,
  `create_user`, `create_dept`, `create_time`, `update_user`, `update_time`, `status`, `is_deleted`
) VALUES
  (1123598816738675201, '000000', 0, '超级管理员', 'administrator', 1, 1, 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598816738675202, '000000', 0, '普通用户', 'user', 3, 2, 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0);

-- -----------------------------------------------------------------------------
-- 3. 默认组织机构树：总部部门与研发部
-- -----------------------------------------------------------------------------
INSERT IGNORE INTO `blade_dept` (
  `id`, `tenant_id`, `parent_id`, `dept_name`, `full_name`, `sort`, `remark`,
  `create_user`, `create_dept`, `create_time`, `update_user`, `update_time`, `status`, `is_deleted`
) VALUES
  (1123598813738675201, '000000', 0, '总部', 'go-blade 集团总部', 1, '顶级总部机构', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598813738675202, '000000', 1123598813738675201, '研发部', '云原生平台研发部', 2, '核心技术研发部门', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0);

-- -----------------------------------------------------------------------------
-- 4. 默认超级管理员用户 (admin@goblade.io)
-- 明文密码：admin123（采用标准 bcrypt cost=10 哈希加密）
-- -----------------------------------------------------------------------------
INSERT IGNORE INTO `blade_user` (
  `id`, `tenant_id`, `account`, `password`, `name`, `real_name`, `avatar`, `email`, `phone`,
  `dept_id`, `role_id`, `create_user`, `create_dept`, `create_time`, `update_user`, `update_time`, `status`, `is_deleted`
) VALUES (
  1123598821738675201,
  '000000',
  'admin@goblade.io',
  '$2a$10$jcV1t6Hr03Ma0wddRitEPOBkG8cI6LeDI1jOGlmydT6HmyGKudPDa', -- 明文密码: admin123 (标准 bcrypt cost=10 哈希)
  '管理员',
  '系统管理员',
  '',
  'admin@goblade.io',
  '18888888888',
  1123598813738675201,
  '1123598816738675201',
  1123598821738675201,
  1123598813738675201,
  NOW(),
  1123598821738675201,
  NOW(),
  1,
  0
);

-- -----------------------------------------------------------------------------
-- 5. 系统管理与工作台菜单树及常用按钮权限码
-- category = 1: 菜单路由；category = 2: 按钮权限
-- -----------------------------------------------------------------------------
INSERT IGNORE INTO `blade_menu` (
  `id`, `parent_id`, `code`, `name`, `alias`, `path`, `component`, `icon`, `sort`, `category`, `action`,
  `create_user`, `create_dept`, `create_time`, `update_user`, `update_time`, `status`, `is_deleted`
) VALUES
  -- 一级菜单
  (1123598815738675100, 0, 'desk', '工作台', 'menu', '/desk', 'Layout', 'el-icon-monitor', 1, 1, '', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675200, 0, 'system', '系统管理', 'menu', '/system', 'Layout', 'el-icon-setting', 2, 1, '', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),

  -- 二级菜单
  (1123598815738675101, 1123598815738675100, 'notice', '通知公告', 'menu', '/desk/notice', 'views/desk/notice', 'el-icon-bell', 1, 1, '', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675201, 1123598815738675200, 'user', '用户管理', 'menu', '/system/user', 'views/system/user', 'el-icon-user', 1, 1, '', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675202, 1123598815738675200, 'dept', '部门管理', 'menu', '/system/dept', 'views/system/dept', 'el-icon-office-building', 2, 1, '', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675203, 1123598815738675200, 'role', '角色管理', 'menu', '/system/role', 'views/system/role', 'el-icon-s-custom', 3, 1, '', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675204, 1123598815738675200, 'menu', '菜单管理', 'menu', '/system/menu', 'views/system/menu', 'el-icon-menu', 4, 1, '', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675205, 1123598815738675200, 'dict', '字典管理', 'menu', '/system/dict', 'views/system/dict', 'el-icon-notebook-2', 5, 1, '', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),

  -- 按钮权限 (同时涵盖标准规范码 system:user:add / system:user:edit / system:user:remove / system:role:grant 及网关 requireWritePerm 简写权限码)
  (1123598815738675301, 1123598815738675201, 'user_add', '用户新增', 'button', '', '', '', 1, 2, 'system:user:add', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675302, 1123598815738675201, 'user_edit', '用户修改', 'button', '', '', '', 2, 2, 'system:user:edit', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675303, 1123598815738675201, 'user_remove', '用户删除', 'button', '', '', '', 3, 2, 'system:user:remove', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675304, 1123598815738675202, 'dept_add', '部门新增', 'button', '', '', '', 1, 2, 'system:dept:add', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675305, 1123598815738675202, 'dept_remove', '部门删除', 'button', '', '', '', 2, 2, 'system:dept:remove', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675306, 1123598815738675203, 'role_add', '角色新增', 'button', '', '', '', 1, 2, 'system:role:add', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675307, 1123598815738675203, 'role_remove', '角色删除', 'button', '', '', '', 2, 2, 'system:role:remove', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675308, 1123598815738675203, 'role_grant', '权限设置', 'button', '', '', '', 3, 2, 'system:role:grant', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675309, 1123598815738675204, 'menu_add', '菜单新增', 'button', '', '', '', 1, 2, 'system:menu:add', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675310, 1123598815738675204, 'menu_remove', '菜单删除', 'button', '', '', '', 2, 2, 'system:menu:remove', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675311, 1123598815738675205, 'dict_add', '字典新增', 'button', '', '', '', 1, 2, 'system:dict:add', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675312, 1123598815738675205, 'dict_remove', '字典删除', 'button', '', '', '', 2, 2, 'system:dict:remove', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675313, 1123598815738675101, 'notice_view', '公告查看', 'button', '', '', '', 1, 2, 'desk:notice:view', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675314, 1123598815738675201, 'gw_user_add', '用户提交(网关权限)', 'button', '', '', '', 4, 2, 'user:add', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675315, 1123598815738675201, 'gw_user_delete', '用户删除(网关权限)', 'button', '', '', '', 5, 2, 'user:delete', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675316, 1123598815738675202, 'gw_dept_add', '部门提交(网关权限)', 'button', '', '', '', 3, 2, 'dept:add', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675317, 1123598815738675202, 'gw_dept_delete', '部门删除(网关权限)', 'button', '', '', '', 4, 2, 'dept:delete', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675318, 1123598815738675203, 'gw_role_add', '角色提交(网关权限)', 'button', '', '', '', 4, 2, 'role:add', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675319, 1123598815738675203, 'gw_role_delete', '角色删除(网关权限)', 'button', '', '', '', 5, 2, 'role:delete', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675320, 1123598815738675203, 'gw_role_grant', '角色授权(网关权限)', 'button', '', '', '', 6, 2, 'role:grant', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675321, 1123598815738675204, 'gw_menu_add', '菜单提交(网关权限)', 'button', '', '', '', 3, 2, 'menu:add', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675322, 1123598815738675204, 'gw_menu_delete', '菜单删除(网关权限)', 'button', '', '', '', 4, 2, 'menu:delete', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675323, 1123598815738675205, 'gw_dict_add', '字典提交(网关权限)', 'button', '', '', '', 3, 2, 'dict:add', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675324, 1123598815738675205, 'gw_dict_delete', '字典删除(网关权限)', 'button', '', '', '', 4, 2, 'dict:delete', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675325, 1123598815738675200, 'gw_tenant_add', '租户提交(网关权限)', 'button', '', '', '', 5, 2, 'tenant:add', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675326, 1123598815738675200, 'gw_tenant_delete', '租户删除(网关权限)', 'button', '', '', '', 6, 2, 'tenant:delete', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675327, 1123598815738675200, 'gw_param_add', '参数提交(网关权限)', 'button', '', '', '', 7, 2, 'param:add', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675328, 1123598815738675200, 'gw_param_delete', '参数删除(网关权限)', 'button', '', '', '', 8, 2, 'param:delete', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675329, 1123598815738675101, 'gw_notice_add', '公告提交(网关权限)', 'button', '', '', '', 2, 2, 'notice:add', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675330, 1123598815738675101, 'gw_notice_delete', '公告删除(网关权限)', 'button', '', '', '', 3, 2, 'notice:delete', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675331, 1123598815738675201, 'gw_user_reset', '重置密码(网关权限)', 'button', '', '', '', 6, 2, 'user:reset', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675332, 1123598815738675200, 'gw_attach_delete', '附件删除(网关权限)', 'button', '', '', '', 9, 2, 'attach:delete', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675333, 1123598815738675200, 'gw_oss_add', 'OSS配置提交(网关权限)', 'button', '', '', '', 10, 2, 'oss:add', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675334, 1123598815738675200, 'gw_oss_delete', 'OSS配置删除(网关权限)', 'button', '', '', '', 11, 2, 'oss:delete', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675335, 1123598815738675200, 'gw_post_add', '岗位提交(网关权限)', 'button', '', '', '', 12, 2, 'post:add', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675336, 1123598815738675200, 'gw_post_delete', '岗位删除(网关权限)', 'button', '', '', '', 13, 2, 'post:delete', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675337, 1123598815738675200, 'gw_region_add', '行政区划提交(网关权限)', 'button', '', '', '', 14, 2, 'region:add', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598815738675338, 1123598815738675200, 'gw_region_delete', '行政区划删除(网关权限)', 'button', '', '', '', 15, 2, 'region:delete', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0);

-- -----------------------------------------------------------------------------
-- 6. 角色菜单关联关系 (blade_role_menu)
-- -----------------------------------------------------------------------------
INSERT IGNORE INTO `blade_role_menu` (`id`, `role_id`, `menu_id`) VALUES
  -- 超级管理员 (administrator) 关联全部菜单与按钮
  (1123598817738675001, 1123598816738675201, 1123598815738675100),
  (1123598817738675002, 1123598816738675201, 1123598815738675101),
  (1123598817738675003, 1123598816738675201, 1123598815738675200),
  (1123598817738675004, 1123598816738675201, 1123598815738675201),
  (1123598817738675005, 1123598816738675201, 1123598815738675202),
  (1123598817738675006, 1123598816738675201, 1123598815738675203),
  (1123598817738675007, 1123598816738675201, 1123598815738675204),
  (1123598817738675008, 1123598816738675201, 1123598815738675205),
  (1123598817738675009, 1123598816738675201, 1123598815738675301),
  (1123598817738675010, 1123598816738675201, 1123598815738675302),
  (1123598817738675011, 1123598816738675201, 1123598815738675303),
  (1123598817738675012, 1123598816738675201, 1123598815738675304),
  (1123598817738675013, 1123598816738675201, 1123598815738675305),
  (1123598817738675014, 1123598816738675201, 1123598815738675306),
  (1123598817738675015, 1123598816738675201, 1123598815738675307),
  (1123598817738675016, 1123598816738675201, 1123598815738675308),
  (1123598817738675017, 1123598816738675201, 1123598815738675309),
  (1123598817738675018, 1123598816738675201, 1123598815738675310),
  (1123598817738675019, 1123598816738675201, 1123598815738675311),
  (1123598817738675020, 1123598816738675201, 1123598815738675312),
  (1123598817738675021, 1123598816738675201, 1123598815738675313),
  (1123598817738675025, 1123598816738675201, 1123598815738675314),
  (1123598817738675026, 1123598816738675201, 1123598815738675315),
  (1123598817738675027, 1123598816738675201, 1123598815738675316),
  (1123598817738675028, 1123598816738675201, 1123598815738675317),
  (1123598817738675029, 1123598816738675201, 1123598815738675318),
  (1123598817738675030, 1123598816738675201, 1123598815738675319),
  (1123598817738675031, 1123598816738675201, 1123598815738675320),
  (1123598817738675032, 1123598816738675201, 1123598815738675321),
  (1123598817738675033, 1123598816738675201, 1123598815738675322),
  (1123598817738675034, 1123598816738675201, 1123598815738675323),
  (1123598817738675035, 1123598816738675201, 1123598815738675324),
  -- 普通角色 (user) 默认关联工作台与通知公告
  (1123598817738675022, 1123598816738675202, 1123598815738675100),
  (1123598817738675023, 1123598816738675202, 1123598815738675101),
  (1123598817738675024, 1123598816738675202, 1123598815738675313);

-- -----------------------------------------------------------------------------
-- 7. 常用系统字典 (sex, notice, user_status)
-- -----------------------------------------------------------------------------
INSERT IGNORE INTO `blade_dict` (
  `id`, `parent_id`, `code`, `dict_key`, `dict_value`, `sort`, `remark`,
  `create_user`, `create_dept`, `create_time`, `update_user`, `update_time`, `status`, `is_deleted`
) VALUES
  -- 性别字典 (sex)
  (1123598814738675100, 0, 'sex', '-1', '性别', 1, '用户性别字典', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598814738675101, 1123598814738675100, 'sex', '1', '男', 1, '男性', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598814738675102, 1123598814738675100, 'sex', '2', '女', 2, '女性', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598814738675103, 1123598814738675100, 'sex', '3', '未知', 3, '未知性别', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),

  -- 通知公告类型字典 (notice)
  (1123598814738675200, 0, 'notice', '-1', '通知类型', 2, '通知公告分类字典', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598814738675201, 1123598814738675200, 'notice', '1', '发布通知', 1, '日常发布通知', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598814738675202, 1123598814738675200, 'notice', '2', '批转通知', 2, '公文批转通知', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598814738675203, 1123598814738675200, 'notice', '3', '系统维护', 3, '系统升级与维护公告', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),

  -- 用户状态字典 (user_status)
  (1123598814738675300, 0, 'user_status', '-1', '用户状态', 3, '账号启用与冻结状态', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598814738675301, 1123598814738675300, 'user_status', '1', '正常', 1, '账号正常可用', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598814738675302, 1123598814738675300, 'user_status', '2', '冻结', 2, '账号已禁用冻结', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0);

-- -----------------------------------------------------------------------------
-- 8. 首条欢迎通知公告 (blade_notice)
-- -----------------------------------------------------------------------------
INSERT IGNORE INTO `blade_notice` (
  `id`, `tenant_id`, `title`, `category`, `release_time`, `content`,
  `create_user`, `create_dept`, `create_time`, `update_user`, `update_time`, `status`, `is_deleted`
) VALUES (
  1123598818738675201,
  '000000',
  '欢迎使用 go-blade 云原生微服务开发平台',
  1,
  '2026-10-27 09:00:00',
  '欢迎使用 go-blade 生产级微服务底座！系统已内置多租户物理隔离、RBAC 菜单与按钮权限、DataScope 五级行级数据权限、OpenTelemetry 全链路追踪及高可用治理能力。',
  1123598821738675201,
  1123598813738675201,
  NOW(),
  1123598821738675201,
  NOW(),
  1,
  0
);

-- -----------------------------------------------------------------------------
-- 9. 默认系统动态参数 (blade_param)
-- -----------------------------------------------------------------------------
INSERT IGNORE INTO `blade_param` (
  `id`, `tenant_id`, `param_name`, `param_key`, `param_value`, `remark`,
  `create_user`, `create_dept`, `create_time`, `update_user`, `update_time`, `status`, `is_deleted`
) VALUES
  (1123598819738675201, '000000', '账号初始密码', 'account.initPassword', '123456', '新增用户未指定密码时的默认初始密码', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598819738675202, '000000', '系统默认主题色', 'system.theme.color', '#1890ff', '前端工作台默认主题色配置', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0);

-- -----------------------------------------------------------------------------
-- 10. 默认系统岗位 (blade_post)
-- -----------------------------------------------------------------------------
INSERT IGNORE INTO `blade_post` (
  `id`, `tenant_id`, `category`, `post_code`, `post_name`, `sort`, `remark`,
  `create_user`, `create_dept`, `create_time`, `update_user`, `update_time`, `status`, `is_deleted`
) VALUES
  (1123598820738675201, '000000', 1, 'CEO', '首席执行官', 1, '集团高层管理岗', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598820738675202, '000000', 2, 'CTO', '首席技术官', 2, '技术研发负责人', 1123598821738675201, 1123598813738675201, NOW(), 1123598821738675201, NOW(), 1, 0),
  (1123598820738675203, '000000', 3, 'DEV', '高级研发工程师', 3, '核心微服务研发岗', 1123598821738675201, 1123598813738675202, NOW(), 1123598821738675201, NOW(), 1, 0);

-- -----------------------------------------------------------------------------
-- 11. 默认国家/省/市/区县多级行政区划树 (blade_region)
-- -----------------------------------------------------------------------------
INSERT IGNORE INTO `blade_region` (
  `code`, `parent_code`, `ancestors`, `name`,
  `province_code`, `province_name`, `city_code`, `city_name`, `district_code`, `district_name`,
  `region_level`, `sort`, `remark`, `is_deleted`
) VALUES
  ('00', '0', '0', '中国', '', '', '', '', '', '', 0, 1, '国家级根节点', 0),
  ('310000', '00', '0,00', '上海市', '310000', '上海市', '', '', '', '', 1, 1, '直辖市', 0),
  ('310100', '310000', '0,00,310000', '市辖区', '310000', '上海市', '310100', '市辖区', '', '', 2, 1, '上海市辖区', 0),
  ('310115', '310100', '0,00,310000,310100', '浦东新区', '310000', '上海市', '310100', '市辖区', '310115', '浦东新区', 3, 1, '张江高科技园区所在地', 0),
  ('330000', '00', '0,00', '浙江省', '330000', '浙江省', '', '', '', '', 1, 2, '省级行政区', 0),
  ('330100', '330000', '0,00,330000', '杭州市', '330000', '浙江省', '330100', '杭州市', '', '', 2, 1, '省会城市', 0),
  ('330106', '330100', '0,00,330000,330100', '西湖区', '330000', '浙江省', '330100', '杭州市', '330106', '西湖区', 3, 1, '杭州市西湖区', 0);

-- Explicit read/edit permission definitions for gateway authorization.
INSERT IGNORE INTO `blade_menu` (`id`, `parent_id`, `code`, `name`, `category`, `action`) VALUES (1123598815738675340, 0, 'rbac_tenant_list', '租户查询', 2, 'tenant:list');
INSERT IGNORE INTO `blade_menu` (`id`, `parent_id`, `code`, `name`, `category`, `action`) VALUES (1123598815738675341, 0, 'rbac_user_list', '用户查询', 2, 'user:list');
INSERT IGNORE INTO `blade_menu` (`id`, `parent_id`, `code`, `name`, `category`, `action`) VALUES (1123598815738675342, 0, 'rbac_user_export', '用户导出', 2, 'user:export');
INSERT IGNORE INTO `blade_menu` (`id`, `parent_id`, `code`, `name`, `category`, `action`) VALUES (1123598815738675343, 0, 'rbac_role_list', '角色查询', 2, 'role:list');
INSERT IGNORE INTO `blade_menu` (`id`, `parent_id`, `code`, `name`, `category`, `action`) VALUES (1123598815738675344, 0, 'rbac_menu_list', '菜单查询', 2, 'menu:list');
INSERT IGNORE INTO `blade_menu` (`id`, `parent_id`, `code`, `name`, `category`, `action`) VALUES (1123598815738675345, 0, 'rbac_log_api_list', '操作日志查询', 2, 'log:api:list');
INSERT IGNORE INTO `blade_menu` (`id`, `parent_id`, `code`, `name`, `category`, `action`) VALUES (1123598815738675346, 0, 'rbac_log_error_list', '异常日志查询', 2, 'log:error:list');
INSERT IGNORE INTO `blade_menu` (`id`, `parent_id`, `code`, `name`, `category`, `action`) VALUES (1123598815738675347, 0, 'rbac_param_list', '参数查询', 2, 'param:list');
INSERT IGNORE INTO `blade_menu` (`id`, `parent_id`, `code`, `name`, `category`, `action`) VALUES (1123598815738675348, 0, 'rbac_oss_list', '对象存储配置查询', 2, 'oss:list');
INSERT IGNORE INTO `blade_menu` (`id`, `parent_id`, `code`, `name`, `category`, `action`) VALUES (1123598815738675349, 0, 'rbac_user_edit', '用户修改', 2, 'user:edit');

-- 参数管理最小导航闭环；只补默认管理租户中既有 administrator 角色，不扩展普通角色权限。

INSERT INTO blade_menu (id, parent_id, code, name, path, component, icon, sort, category, action)
SELECT 1123598815738675206, 1123598815738675200, 'param', '参数管理', '/system/param', 'views/system/param', 'el-icon-setting', 6, 1, ''
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675206);

INSERT INTO blade_menu (id, parent_id, code, name, category, action)
SELECT 1123598815738675347, 1123598815738675206, 'rbac_param_list', '参数查询', 2, 'param:list'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675347);

INSERT INTO blade_menu (id, parent_id, code, name, category, action)
SELECT 1123598815738675327, 1123598815738675206, 'gw_param_add', '参数提交', 2, 'param:add'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675327);

INSERT INTO blade_menu (id, parent_id, code, name, category, action)
SELECT 1123598815738675328, 1123598815738675206, 'gw_param_delete', '参数删除', 2, 'param:delete'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675328);

-- 仅调整默认种子按钮的原始归属；保留管理员已经自定义的其他父节点。
UPDATE blade_menu SET parent_id = 1123598815738675206
WHERE id IN (1123598815738675347, 1123598815738675327, 1123598815738675328)
  AND action IN ('param:list', 'param:add', 'param:delete')
  AND parent_id IN (0, 1123598815738675200);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675100, r.id, 1123598815738675206 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675206)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675100);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675101, r.id, 1123598815738675347 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675347)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675101);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675102, r.id, 1123598815738675327 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675327)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675102);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675103, r.id, 1123598815738675328 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675328)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675103);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675104, r.id, 1123598815738675200 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675200)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675200)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675104);

-- 岗位管理导航、RBAC按钮归属修复及岗位类型/数据权限类型系统字典种子。

INSERT INTO blade_menu (id, parent_id, code, name, path, component, icon, sort, category, action)
SELECT 1123598815738675207, 1123598815738675200, 'post', '岗位管理', '/system/post', 'views/system/post', 'el-icon-Briefcase', 7, 1, ''
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675207);

UPDATE blade_menu SET parent_id = 1123598815738675207
WHERE id IN (1123598815738675335, 1123598815738675336)
  AND action IN ('post:add', 'post:delete')
  AND parent_id IN (0, 1123598815738675200);

UPDATE blade_menu SET parent_id = 1123598815738675203
WHERE id = 1123598815738675343
  AND action = 'role:list'
  AND parent_id IN (0, 1123598815738675200)
  AND EXISTS (SELECT 1 FROM (SELECT id FROM blade_menu GROUP BY id) m WHERE m.id = 1123598815738675203);

UPDATE blade_menu SET parent_id = 1123598815738675204
WHERE id = 1123598815738675344
  AND action = 'menu:list'
  AND parent_id IN (0, 1123598815738675200)
  AND EXISTS (SELECT 1 FROM (SELECT id FROM blade_menu GROUP BY id) m WHERE m.id = 1123598815738675204);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675105, r.id, 1123598815738675207 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675207)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675105);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675106, r.id, 1123598815738675335 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675335)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675106);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675107, r.id, 1123598815738675336 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675336)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675107);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675108, r.id, 1123598815738675343 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675343)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675108);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675109, r.id, 1123598815738675344 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675344)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675109);

-- 岗位类型字典 (post_category) 与数据权限类型字典 (data_scope_type)
INSERT INTO blade_dict (id, parent_id, code, dict_key, dict_value, sort, remark)
SELECT 1123598814738675400, 0, 'post_category', '-1', '岗位类型', 4, '系统岗位类型字典'
WHERE NOT EXISTS (SELECT 1 FROM blade_dict WHERE id = 1123598814738675400);

INSERT INTO blade_dict (id, parent_id, code, dict_key, dict_value, sort, remark)
SELECT 1123598814738675401, 1123598814738675400, 'post_category', '1', '高层', 1, '高层管理岗'
WHERE NOT EXISTS (SELECT 1 FROM blade_dict WHERE id = 1123598814738675401);

INSERT INTO blade_dict (id, parent_id, code, dict_key, dict_value, sort, remark)
SELECT 1123598814738675402, 1123598814738675400, 'post_category', '2', '中层', 2, '中层管理岗'
WHERE NOT EXISTS (SELECT 1 FROM blade_dict WHERE id = 1123598814738675402);

INSERT INTO blade_dict (id, parent_id, code, dict_key, dict_value, sort, remark)
SELECT 1123598814738675403, 1123598814738675400, 'post_category', '3', '基层', 3, '基层执行岗'
WHERE NOT EXISTS (SELECT 1 FROM blade_dict WHERE id = 1123598814738675403);

INSERT INTO blade_dict (id, parent_id, code, dict_key, dict_value, sort, remark)
SELECT 1123598814738675404, 1123598814738675400, 'post_category', '4', '其他', 4, '其他岗位'
WHERE NOT EXISTS (SELECT 1 FROM blade_dict WHERE id = 1123598814738675404);

INSERT INTO blade_dict (id, parent_id, code, dict_key, dict_value, sort, remark)
SELECT 1123598814738675500, 0, 'data_scope_type', '-1', '数据权限类型', 5, '角色五级行级数据权限类型字典'
WHERE NOT EXISTS (SELECT 1 FROM blade_dict WHERE id = 1123598814738675500);

INSERT INTO blade_dict (id, parent_id, code, dict_key, dict_value, sort, remark)
SELECT 1123598814738675501, 1123598814738675500, 'data_scope_type', '1', '全部数据', 1, '全部数据权限'
WHERE NOT EXISTS (SELECT 1 FROM blade_dict WHERE id = 1123598814738675501);

INSERT INTO blade_dict (id, parent_id, code, dict_key, dict_value, sort, remark)
SELECT 1123598814738675502, 1123598814738675500, 'data_scope_type', '2', '自定义部门', 2, '自定义部门数据权限'
WHERE NOT EXISTS (SELECT 1 FROM blade_dict WHERE id = 1123598814738675502);

INSERT INTO blade_dict (id, parent_id, code, dict_key, dict_value, sort, remark)
SELECT 1123598814738675503, 1123598814738675500, 'data_scope_type', '3', '本级部门', 3, '本级部门数据权限'
WHERE NOT EXISTS (SELECT 1 FROM blade_dict WHERE id = 1123598814738675503);

INSERT INTO blade_dict (id, parent_id, code, dict_key, dict_value, sort, remark)
SELECT 1123598814738675504, 1123598814738675500, 'data_scope_type', '4', '本级及子部门', 4, '本级及子部门数据权限'
WHERE NOT EXISTS (SELECT 1 FROM blade_dict WHERE id = 1123598814738675504);

INSERT INTO blade_dict (id, parent_id, code, dict_key, dict_value, sort, remark)
SELECT 1123598814738675505, 1123598814738675500, 'data_scope_type', '5', '仅本人数据', 5, '仅本人数据权限'
WHERE NOT EXISTS (SELECT 1 FROM blade_dict WHERE id = 1123598814738675505);

-- 核心接入13–23：租户、区划及日志导航与区划等级字典；仅补默认管理员，不扩权普通角色。

INSERT INTO blade_menu (id, parent_id, code, name, path, component, icon, sort, category, action)
SELECT 1123598815738675208, 1123598815738675200, 'tenant', '租户管理', '/system/tenant', 'views/system/tenant', 'el-icon-OfficeBuilding', 8, 1, ''
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675208);

INSERT INTO blade_menu (id, parent_id, code, name, path, component, icon, sort, category, action)
SELECT 1123598815738675210, 0, 'base', '基础管理', '/base', 'Layout', 'el-icon-Location', 3, 1, ''
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675210);

INSERT INTO blade_menu (id, parent_id, code, name, path, component, icon, sort, category, action)
SELECT 1123598815738675211, 1123598815738675210, 'region', '行政区划', '/base/region', 'views/base/region', 'el-icon-Location', 1, 1, ''
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675211);

INSERT INTO blade_menu (id, parent_id, code, name, path, component, icon, sort, category, action)
SELECT 1123598815738675212, 0, 'monitor', '系统监控', '/monitor', 'Layout', 'el-icon-Monitor', 4, 1, ''
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675212);

INSERT INTO blade_menu (id, parent_id, code, name, path, component, icon, sort, category, action)
SELECT 1123598815738675213, 1123598815738675212, 'audit_log', 'API审计日志', '/monitor/log/api', 'views/monitor/log/api', 'el-icon-Document', 1, 1, ''
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675213);

INSERT INTO blade_menu (id, parent_id, code, name, path, component, icon, sort, category, action)
SELECT 1123598815738675214, 1123598815738675212, 'error_log', '系统异常日志', '/monitor/log/error', 'views/monitor/log/error', 'el-icon-Warning', 2, 1, ''
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675214);

UPDATE blade_menu SET parent_id = 1123598815738675208
WHERE id = 1123598815738675340 AND action = 'tenant:list' AND parent_id IN (0, 1123598815738675200);

UPDATE blade_menu SET parent_id = 1123598815738675208
WHERE id = 1123598815738675325 AND action = 'tenant:add' AND parent_id IN (0, 1123598815738675200);

UPDATE blade_menu SET parent_id = 1123598815738675208
WHERE id = 1123598815738675326 AND action = 'tenant:delete' AND parent_id IN (0, 1123598815738675200);

UPDATE blade_menu SET parent_id = 1123598815738675211
WHERE id = 1123598815738675337 AND action = 'region:add' AND parent_id IN (0, 1123598815738675200);

UPDATE blade_menu SET parent_id = 1123598815738675211
WHERE id = 1123598815738675338 AND action = 'region:delete' AND parent_id IN (0, 1123598815738675200);

UPDATE blade_menu SET parent_id = 1123598815738675213
WHERE id = 1123598815738675345 AND action = 'log:api:list' AND parent_id IN (0, 1123598815738675200);

UPDATE blade_menu SET parent_id = 1123598815738675214
WHERE id = 1123598815738675346 AND action = 'log:error:list' AND parent_id IN (0, 1123598815738675200);

UPDATE blade_menu SET parent_id = 1123598815738675201
WHERE id = 1123598815738675341 AND action = 'user:list' AND parent_id IN (0, 1123598815738675200);

UPDATE blade_menu SET parent_id = 1123598815738675201
WHERE id = 1123598815738675342 AND action = 'user:export' AND parent_id IN (0, 1123598815738675200);

UPDATE blade_menu SET parent_id = 1123598815738675201
WHERE id = 1123598815738675349 AND action = 'user:edit' AND parent_id IN (0, 1123598815738675200);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675200, r.id, 1123598815738675208 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675208)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675200);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675201, r.id, 1123598815738675210 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675210)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675201);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675202, r.id, 1123598815738675211 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675211)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675202);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675203, r.id, 1123598815738675212 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675212)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675203);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675204, r.id, 1123598815738675213 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675213)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675204);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675205, r.id, 1123598815738675214 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675214)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675205);

INSERT INTO blade_dict (id, parent_id, code, dict_key, dict_value, sort, remark)
SELECT 1123598814738675600, 0, 'region', '-1', '区划等级', 0, '行政区划等级'
WHERE NOT EXISTS (SELECT 1 FROM blade_dict WHERE id = 1123598814738675600);

INSERT INTO blade_dict (id, parent_id, code, dict_key, dict_value, sort, remark)
SELECT 1123598814738675601, 1123598814738675600, 'region', '1', '省级', 1, '行政区划等级'
WHERE NOT EXISTS (SELECT 1 FROM blade_dict WHERE id = 1123598814738675601);

INSERT INTO blade_dict (id, parent_id, code, dict_key, dict_value, sort, remark)
SELECT 1123598814738675602, 1123598814738675600, 'region', '2', '地市级', 2, '行政区划等级'
WHERE NOT EXISTS (SELECT 1 FROM blade_dict WHERE id = 1123598814738675602);

INSERT INTO blade_dict (id, parent_id, code, dict_key, dict_value, sort, remark)
SELECT 1123598814738675603, 1123598814738675600, 'region', '3', '区县级', 3, '行政区划等级'
WHERE NOT EXISTS (SELECT 1 FROM blade_dict WHERE id = 1123598814738675603);

INSERT INTO blade_dict (id, parent_id, code, dict_key, dict_value, sort, remark)
SELECT 1123598814738675604, 1123598814738675600, 'region', '4', '乡镇街道', 4, '行政区划等级'
WHERE NOT EXISTS (SELECT 1 FROM blade_dict WHERE id = 1123598814738675604);

-- Batch 4A（工单 40, 41, 29, 42, 31）：顶部菜单导航、通用业务日志导航、细粒度 RBAC 按钮权限及受控注册参数种子。
INSERT INTO blade_menu (id, parent_id, code, name, path, component, icon, sort, category, action)
SELECT 1123598815738675209, 1123598815738675200, 'topmenu', '顶部菜单', '/system/topmenu', 'views/system/topmenu', 'el-icon-menu', 9, 1, ''
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675209);

INSERT INTO blade_menu (id, parent_id, code, name, path, component, icon, sort, category, action)
SELECT 1123598815738675215, 1123598815738675212, 'usual_log', '通用业务日志', '/monitor/log/usual', 'views/monitor/log/usual', 'el-icon-Tickets', 3, 1, ''
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675215);

INSERT INTO blade_menu (id, parent_id, code, name, category, action)
SELECT 1123598815738675350, 1123598815738675215, 'rbac_log_usual_list', '通用日志查询', 2, 'log:usual:list'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675350);

INSERT INTO blade_menu (id, parent_id, code, name, category, action)
SELECT 1123598815738675351, 1123598815738675209, 'rbac_topmenu_list', '顶部菜单查询', 2, 'topmenu:list'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675351);

INSERT INTO blade_menu (id, parent_id, code, name, category, action)
SELECT 1123598815738675352, 1123598815738675209, 'rbac_topmenu_add', '顶部菜单新增', 2, 'topmenu:add'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675352);

INSERT INTO blade_menu (id, parent_id, code, name, category, action)
SELECT 1123598815738675353, 1123598815738675209, 'rbac_topmenu_edit', '顶部菜单修改', 2, 'topmenu:edit'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675353);

INSERT INTO blade_menu (id, parent_id, code, name, category, action)
SELECT 1123598815738675354, 1123598815738675209, 'rbac_topmenu_delete', '顶部菜单删除', 2, 'topmenu:delete'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675354);

INSERT INTO blade_menu (id, parent_id, code, name, category, action)
SELECT 1123598815738675355, 1123598815738675209, 'rbac_topmenu_setting', '顶部菜单配置', 2, 'topmenu:setting'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675355);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675206, r.id, 1123598815738675209 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675209)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675206);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675207, r.id, 1123598815738675215 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675215)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675207);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675208, r.id, 1123598815738675350 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675350)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675208);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675209, r.id, 1123598815738675351 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675351)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675209);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675210, r.id, 1123598815738675352 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675352)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675210);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675211, r.id, 1123598815738675353 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675353)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675211);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675212, r.id, 1123598815738675354 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675354)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675212);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675213, r.id, 1123598815738675355 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675355)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675213);

INSERT INTO blade_param (id, tenant_id, param_name, param_key, param_value, remark)
SELECT 1123598819738675203, '000000', '是否开放自助注册', 'account.registerUser', 'false', '控制访客是否可在登录页自助注册账号（true:开放, false:关闭）'
WHERE NOT EXISTS (SELECT 1 FROM blade_param WHERE id = 1123598819738675203);

-- Batch 4B（工单 24–28）：标签管理 (/system/tag)、资产管理 -> 提示词管理 (/asset/prompt) 及细粒度 RBAC 动作权限种子（仅授权默认管理员，不扩权普通角色）。
INSERT INTO blade_menu (id, parent_id, code, name, path, component, icon, sort, category, action)
SELECT 1123598815738675216, 1123598815738675200, 'tag_manage', '标签管理', '/system/tag', 'views/system/tag', 'el-icon-PriceTag', 10, 1, ''
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675216);

INSERT INTO blade_menu (id, parent_id, code, name, path, component, icon, sort, category, action)
SELECT 1123598815738675217, 0, 'asset', '资产管理', '/asset', 'Layout', 'el-icon-Collection', 5, 1, ''
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675217);

INSERT INTO blade_menu (id, parent_id, code, name, path, component, icon, sort, category, action)
SELECT 1123598815738675218, 1123598815738675217, 'prompt', '提示词管理', '/asset/prompt', 'views/asset/prompt', 'el-icon-Document', 1, 1, ''
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675218);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675356, 1123598815738675216, 'tag_category_view', '分类查看', 2, 1, 'system:tag-category:view'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675356);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675357, 1123598815738675216, 'tag_category_add', '分类新增', 2, 2, 'system:tag-category:create'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675357);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675358, 1123598815738675216, 'tag_category_edit', '分类编辑', 2, 3, 'system:tag-category:edit'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675358);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675359, 1123598815738675216, 'tag_category_status', '分类状态', 2, 4, 'system:tag-category:status'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675359);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675360, 1123598815738675216, 'tag_category_delete', '分类删除', 2, 5, 'system:tag-category:delete'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675360);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675361, 1123598815738675216, 'tag_view', '标签查看', 2, 6, 'system:tag:view'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675361);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675362, 1123598815738675216, 'tag_add', '标签新增', 2, 7, 'system:tag:create'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675362);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675363, 1123598815738675216, 'tag_edit', '标签编辑', 2, 8, 'system:tag:edit'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675363);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675364, 1123598815738675216, 'tag_status', '标签状态', 2, 9, 'system:tag:status'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675364);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675365, 1123598815738675216, 'tag_delete', '标签删除', 2, 10, 'system:tag:delete'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675365);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675366, 1123598815738675218, 'prompt_view', '提示词查看', 2, 1, 'ai:prompt:view'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675366);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675367, 1123598815738675218, 'prompt_add', '提示词新增', 2, 2, 'ai:prompt:create'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675367);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675368, 1123598815738675218, 'prompt_edit', '提示词编辑', 2, 3, 'ai:prompt:edit'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675368);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675369, 1123598815738675218, 'prompt_copy', '提示词复制', 2, 4, 'ai:prompt:copy'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675369);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675370, 1123598815738675218, 'prompt_delete', '提示词删除', 2, 5, 'ai:prompt:delete'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675370);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675371, 1123598815738675218, 'prompt_preview', '提示词预览', 2, 6, 'ai:prompt:preview'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675371);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675372, 1123598815738675218, 'prompt_publish', '提示词发布', 2, 7, 'ai:prompt:publish'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675372);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675373, 1123598815738675218, 'prompt_disable', '提示词停用', 2, 8, 'ai:prompt:disable'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675373);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675374, 1123598815738675218, 'prompt_rollback', '提示词回滚', 2, 9, 'ai:prompt:rollback'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675374);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675375, 1123598815738675218, 'prompt_system_manage', '系统提示词策略管理', 2, 10, 'ai:prompt:system-manage'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675375);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675214, r.id, 1123598815738675216 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675216)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675214);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675215, r.id, 1123598815738675217 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675217)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675215);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675216, r.id, 1123598815738675218 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675218)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675216);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675217, r.id, 1123598815738675356 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675356)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675217);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675218, r.id, 1123598815738675357 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675357)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675218);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675219, r.id, 1123598815738675358 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675358)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675219);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675220, r.id, 1123598815738675359 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675359)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675220);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675221, r.id, 1123598815738675360 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675360)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675221);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675222, r.id, 1123598815738675361 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675361)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675222);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675223, r.id, 1123598815738675362 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675362)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675223);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675224, r.id, 1123598815738675363 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675363)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675224);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675225, r.id, 1123598815738675364 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675364)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675225);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675226, r.id, 1123598815738675365 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675365)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675226);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675227, r.id, 1123598815738675366 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675366)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675227);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675228, r.id, 1123598815738675367 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675367)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675228);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675229, r.id, 1123598815738675368 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675368)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675229);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675230, r.id, 1123598815738675369 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675369)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675230);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675231, r.id, 1123598815738675370 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675370)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675231);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675232, r.id, 1123598815738675371 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675371)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675232);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675233, r.id, 1123598815738675372 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675372)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675233);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675234, r.id, 1123598815738675373 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675373)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675234);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675235, r.id, 1123598815738675374 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675374)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675235);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675236, r.id, 1123598815738675375 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675375)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675236);

-- Commerce D seed begin
-- Commerce D：新增全局菜单和精确action；仅默认管理租户管理员授权，不扩权普通买家。
-- 系统主体0；菜单编码与action永久保留，重复执行不覆盖已有配置。
INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681000,0,'commerce','商城','/commerce','','el-icon-Goods',1,1,'',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681000 OR code='commerce' AND path='/commerce');

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681001,1123598815738681000,'catalog','商品管理','/commerce/catalog','views/commerce/catalog','el-icon-Goods',2,1,'',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681001 OR code='catalog' AND path='/commerce/catalog');

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681002,1123598815738681000,'inventory','卡密库存','/commerce/inventory','views/commerce/inventory','el-icon-Goods',3,1,'',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681002 OR code='inventory' AND path='/commerce/inventory');

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681003,1123598815738681000,'points','积分账户','/commerce/points','views/commerce/points','el-icon-Goods',4,1,'',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681003 OR code='points' AND path='/commerce/points');

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681004,1123598815738681000,'orders','兑换订单','/commerce/orders','views/commerce/orders','el-icon-Goods',5,1,'',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681004 OR code='orders' AND path='/commerce/orders');

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681005,1123598815738681000,'reconciliation','只读核对','/commerce/reconciliation','views/commerce/reconciliation','el-icon-Goods',6,1,'',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681005 OR code='reconciliation' AND path='/commerce/reconciliation');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681100,1123598815738681001,'commerce_catalog_view','commerce_catalog_view',2,1,'commerce:catalog:view',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681100 OR action='commerce:catalog:view');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681101,1123598815738681001,'commerce_catalog_edit','commerce_catalog_edit',2,2,'commerce:catalog:edit',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681101 OR action='commerce:catalog:edit');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681102,1123598815738681001,'commerce_catalog_delete','commerce_catalog_delete',2,3,'commerce:catalog:delete',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681102 OR action='commerce:catalog:delete');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681103,1123598815738681001,'commerce_catalog_publish','commerce_catalog_publish',2,4,'commerce:catalog:publish',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681103 OR action='commerce:catalog:publish');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681104,1123598815738681001,'commerce_catalog_file','commerce_catalog_file',2,5,'commerce:catalog:file',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681104 OR action='commerce:catalog:file');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681105,1123598815738681002,'commerce_inventory_view','commerce_inventory_view',2,6,'commerce:inventory:view',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681105 OR action='commerce:inventory:view');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681106,1123598815738681002,'commerce_inventory_import','commerce_inventory_import',2,7,'commerce:inventory:import',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681106 OR action='commerce:inventory:import');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681107,1123598815738681002,'commerce_inventory_edit','commerce_inventory_edit',2,8,'commerce:inventory:edit',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681107 OR action='commerce:inventory:edit');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681108,1123598815738681003,'commerce_asset_view','commerce_asset_view',2,9,'commerce:asset:view',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681108 OR action='commerce:asset:view');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681109,1123598815738681003,'commerce_asset_adjust','commerce_asset_adjust',2,10,'commerce:asset:adjust',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681109 OR action='commerce:asset:adjust');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681110,1123598815738681003,'commerce_asset_reverse','commerce_asset_reverse',2,11,'commerce:asset:reverse',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681110 OR action='commerce:asset:reverse');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681111,1123598815738681003,'commerce_asset_freeze','commerce_asset_freeze',2,12,'commerce:asset:freeze',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681111 OR action='commerce:asset:freeze');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681112,1123598815738681004,'commerce_order_view','commerce_order_view',2,13,'commerce:order:view',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681112 OR action='commerce:order:view');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681113,1123598815738681005,'commerce_reconcile_view','commerce_reconcile_view',2,14,'commerce:reconcile:view',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681113 OR action='commerce:reconcile:view');

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681000,r.id,1123598815738681000 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681000)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681000)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681000);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681001,r.id,1123598815738681001 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681001)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681001)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681001);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681002,r.id,1123598815738681002 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681002)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681002)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681002);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681003,r.id,1123598815738681003 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681003)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681003)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681003);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681004,r.id,1123598815738681004 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681004)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681004)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681004);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681005,r.id,1123598815738681005 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681005)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681005)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681005);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681006,r.id,1123598815738681100 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681100)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681100)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681006);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681007,r.id,1123598815738681101 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681101)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681101)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681007);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681008,r.id,1123598815738681102 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681102)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681102)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681008);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681009,r.id,1123598815738681103 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681103)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681103)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681009);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681010,r.id,1123598815738681104 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681104)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681104)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681010);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681011,r.id,1123598815738681105 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681105)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681105)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681011);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681012,r.id,1123598815738681106 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681106)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681106)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681012);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681013,r.id,1123598815738681107 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681107)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681107)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681013);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681014,r.id,1123598815738681108 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681108)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681108)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681014);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681015,r.id,1123598815738681109 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681109)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681109)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681015);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681016,r.id,1123598815738681110 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681110)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681110)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681016);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681017,r.id,1123598815738681111 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681111)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681111)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681017);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681018,r.id,1123598815738681112 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681112)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681112)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681018);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681019,r.id,1123598815738681113 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681113)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681113)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681019);

-- E 批次：复用已存在的商城父菜单，仅注册资源；不默认向任何角色授权。

UPDATE blade_menu SET component='Layout',update_time=CURRENT_TIMESTAMP
WHERE id=1123598815738681000 AND path='/commerce' AND parent_id=0 AND component='' AND is_deleted=0;

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681200,1123598815738681000,'shop','商品兑换','/commerce/shop','views/commerce/shop','el-icon-Goods',10,1,'',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681000 AND is_deleted=0)
AND NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681200 OR path='/commerce/shop');

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681201,1123598815738681000,'my-assets','我的积分','/commerce/my-assets','views/commerce/my-assets','el-icon-coin',11,1,'',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681000 AND is_deleted=0)
AND NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681201 OR path='/commerce/my-assets');

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681202,1123598815738681000,'my-orders','我的订单','/commerce/my-orders','views/commerce/my-orders','el-icon-tickets',12,1,'',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681000 AND is_deleted=0)
AND NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681202 OR path='/commerce/my-orders');

UPDATE blade_menu SET icon='el-icon-coin',update_time=CURRENT_TIMESTAMP
WHERE (id=1123598815738681201 OR path='/commerce/my-assets') AND icon='el-icon-Goods' AND is_deleted=0;

UPDATE blade_menu SET icon='el-icon-tickets',update_time=CURRENT_TIMESTAMP
WHERE (id=1123598815738681202 OR path='/commerce/my-orders') AND icon='el-icon-Goods' AND is_deleted=0;

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681210,1123598815738681200,'commerce_shop_view','浏览可兑换商品','','','',1,2,'commerce:shop:view',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681200 AND is_deleted=0)
AND NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681210 OR action='commerce:shop:view');

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681211,1123598815738681200,'commerce_shop_redeem','提交兑换','','','',2,2,'commerce:shop:redeem',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681200 AND is_deleted=0)
AND NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681211 OR action='commerce:shop:redeem');

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681212,1123598815738681201,'commerce_me_assets','查阅本人积分','','','',1,2,'commerce:me:assets',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681201 AND is_deleted=0)
AND NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681212 OR action='commerce:me:assets');

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681213,1123598815738681202,'commerce_me_orders','查阅本人订单','','','',1,2,'commerce:me:orders',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681202 AND is_deleted=0)
AND NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681213 OR action='commerce:me:orders');

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681214,1123598815738681202,'commerce_me_delivery','查看本人交付','','','',2,2,'commerce:me:delivery',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681202 AND is_deleted=0)
AND NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681214 OR action='commerce:me:delivery');

-- VPN 02：新增平台面板菜单和精确权限，仅向种子管理租户角色初始授权。
INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681300,0,'vpnPanel','VPN 面板状态','/vpn/panel','views/vpn/panel','el-icon-Connection',20,1,'',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681300 OR path='/vpn/panel');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681301,1123598815738681300,'vpn_panel_view','查看面板状态',2,1,'vpn:panel:view',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681300 AND path='/vpn/panel' AND is_deleted=0)
AND NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681301 OR action='vpn:panel:view');

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681300,r.id,m.id FROM blade_role r, blade_menu m
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.status=1 AND r.is_deleted=0
AND m.id=1123598815738681300 AND m.path='/vpn/panel' AND m.is_deleted=0
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE (role_id=r.id AND menu_id=m.id) OR id=1123598817738681300);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681301,r.id,m.id FROM blade_role r, blade_menu m
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.status=1 AND r.is_deleted=0
AND m.id=1123598815738681301 AND m.action='vpn:panel:view' AND m.is_deleted=0
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE (role_id=r.id AND menu_id=m.id) OR id=1123598817738681301);

-- VPN 账户查询与平台认领权限。租户运营按需分配账户菜单和查看动作。
INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681302,0,'vpnAccounts','VPN 账户','/vpn/accounts','views/vpn/accounts','el-icon-Connection',21,1,'',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681302 OR path='/vpn/accounts');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681303,1123598815738681302,'vpn_account_view','查看账户',2,1,'vpn:account:view',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681302 AND path='/vpn/accounts' AND is_deleted=0)
AND NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681303 OR action='vpn:account:view');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681304,1123598815738681302,'vpn_account_bind','认领存量账户',2,2,'vpn:account:bind',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681302 AND path='/vpn/accounts' AND is_deleted=0)
AND NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681304 OR action='vpn:account:bind');

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681302,r.id,m.id FROM blade_role r, blade_menu m
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.status=1 AND r.is_deleted=0
AND m.id=1123598815738681302 AND m.path='/vpn/accounts' AND m.is_deleted=0
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE (role_id=r.id AND menu_id=m.id) OR id=1123598817738681302);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681303,r.id,m.id FROM blade_role r, blade_menu m
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.status=1 AND r.is_deleted=0
AND m.id=1123598815738681303 AND m.action='vpn:account:view' AND m.is_deleted=0
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE (role_id=r.id AND menu_id=m.id) OR id=1123598817738681303);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681304,r.id,m.id FROM blade_role r, blade_menu m
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.status=1 AND r.is_deleted=0
AND m.id=1123598815738681304 AND m.action='vpn:account:bind' AND m.is_deleted=0
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE (role_id=r.id AND menu_id=m.id) OR id=1123598817738681304);

-- VPN 账户写入精确权限，平台种子角色初始拥有，各租户角色按需授权。
INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681305,1123598815738681302,'vpn_account_create','创建账户',2,3,'vpn:account:create',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681302 AND path='/vpn/accounts' AND is_deleted=0)
AND NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681305 OR action='vpn:account:create');

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681305,r.id,m.id FROM blade_role r, blade_menu m
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.status=1 AND r.is_deleted=0
AND m.id=1123598815738681305 AND m.action='vpn:account:create' AND m.is_deleted=0
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE (role_id=r.id AND menu_id=m.id) OR id=1123598817738681305);

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681306,1123598815738681302,'vpn_account_state','停用和恢复',2,4,'vpn:account:state',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681302 AND path='/vpn/accounts' AND is_deleted=0)
AND NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681306 OR action='vpn:account:state');

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681306,r.id,m.id FROM blade_role r, blade_menu m
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.status=1 AND r.is_deleted=0
AND m.id=1123598815738681306 AND m.action='vpn:account:state' AND m.is_deleted=0
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE (role_id=r.id AND menu_id=m.id) OR id=1123598817738681306);

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681307,1123598815738681302,'vpn_account_quota','调整配额',2,5,'vpn:account:quota',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681302 AND path='/vpn/accounts' AND is_deleted=0)
AND NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681307 OR action='vpn:account:quota');

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681307,r.id,m.id FROM blade_role r, blade_menu m
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.status=1 AND r.is_deleted=0
AND m.id=1123598815738681307 AND m.action='vpn:account:quota' AND m.is_deleted=0
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE (role_id=r.id AND menu_id=m.id) OR id=1123598817738681307);

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681308,1123598815738681302,'vpn_account_expiry','调整到期',2,6,'vpn:account:expiry',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681302 AND path='/vpn/accounts' AND is_deleted=0)
AND NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681308 OR action='vpn:account:expiry');

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681308,r.id,m.id FROM blade_role r, blade_menu m
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.status=1 AND r.is_deleted=0
AND m.id=1123598815738681308 AND m.action='vpn:account:expiry' AND m.is_deleted=0
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE (role_id=r.id AND menu_id=m.id) OR id=1123598817738681308);

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681309,1123598815738681302,'vpn_account_operations','查看和核实操作',2,7,'vpn:account:operations',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681302 AND path='/vpn/accounts' AND is_deleted=0)
AND NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681309 OR action='vpn:account:operations');

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681309,r.id,m.id FROM blade_role r, blade_menu m
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.status=1 AND r.is_deleted=0
AND m.id=1123598815738681309 AND m.action='vpn:account:operations' AND m.is_deleted=0
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE (role_id=r.id AND menu_id=m.id) OR id=1123598817738681309);

-- VPN 套餐菜单及精确动作，其他运营角色按租户显式授权。
INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681310,0,'vpnPlans','VPN 套餐','/vpn/plans','views/vpn/plans','el-icon-Connection',22,1,'',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681310 OR path='/vpn/plans');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT a.id,1123598815738681310,a.code,a.name,2,a.sort,a.action,1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
FROM (
  SELECT 1123598815738681311 AS id,'vpn_plan_view' AS code,'查看套餐和历史' AS name,1 AS sort,'vpn:plan:view' AS action
  UNION ALL SELECT 1123598815738681312,'vpn_plan_create','创建套餐',2,'vpn:plan:create'
  UNION ALL SELECT 1123598815738681313,'vpn_plan_edit','保存草稿',3,'vpn:plan:edit'
  UNION ALL SELECT 1123598815738681314,'vpn_plan_publish','发布套餐',4,'vpn:plan:publish'
  UNION ALL SELECT 1123598815738681315,'vpn_plan_retire','停售套餐',5,'vpn:plan:retire'
) a
WHERE EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681310 AND path='/vpn/plans' AND is_deleted=0)
AND NOT EXISTS (SELECT 1 FROM blade_menu m WHERE m.id=a.id OR m.action=a.action);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT m.id+2000000000,r.id,m.id FROM blade_role r, blade_menu m
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.status=1 AND r.is_deleted=0
AND m.is_deleted=0
AND ((m.id=1123598815738681310 AND m.path='/vpn/plans') OR
     (m.parent_id=1123598815738681310 AND m.action IN ('vpn:plan:view','vpn:plan:create','vpn:plan:edit','vpn:plan:publish','vpn:plan:retire')))
AND NOT EXISTS (SELECT 1 FROM blade_role_menu rm WHERE (rm.role_id=r.id AND rm.menu_id=m.id) OR rm.id=m.id+2000000000);

-- VPN 19：沿用面板菜单及查询权限，增设修改和探测权限。
UPDATE blade_menu SET name='VPN 面板',update_time=CURRENT_TIMESTAMP
WHERE id=1123598815738681300 AND path='/vpn/panel' AND name='VPN 面板状态' AND is_deleted=0;

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT a.id,1123598815738681300,a.code,a.name,2,a.sort,a.action,1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
FROM (
  SELECT 1123598815738681316 AS id,'vpn_panel_edit' AS code,'新增、编辑与删除面板' AS name,2 AS sort,'vpn:panel:edit' AS action
  UNION ALL SELECT 1123598815738681317,'vpn_panel_probe','测试面板连接',3,'vpn:panel:probe'
) a
WHERE EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681300 AND path='/vpn/panel' AND is_deleted=0)
AND NOT EXISTS (SELECT 1 FROM blade_menu m WHERE m.id=a.id OR m.action=a.action);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT m.id+2000000000,r.id,m.id FROM blade_role r, blade_menu m
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.status=1 AND r.is_deleted=0
AND m.parent_id=1123598815738681300 AND m.id IN (1123598815738681316,1123598815738681317)
AND m.action IN ('vpn:panel:edit','vpn:panel:probe') AND m.is_deleted=0
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE (role_id=r.id AND menu_id=m.id) OR id=m.id+2000000000);

-- VPN 20：平台授权查看和维护面板与套餐绑定。
INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT a.id,1123598815738681300,a.code,a.name,2,a.sort,a.action,1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
FROM (
  SELECT 1123598815738681318 AS id,'vpn_panel_plan_view' AS code,'查看面板套餐绑定' AS name,4 AS sort,'vpn:panel:plan-view' AS action
  UNION ALL SELECT 1123598815738681319,'vpn_panel_plan_edit','维护面板套餐绑定',5,'vpn:panel:plan-edit'
) a
WHERE EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681300 AND path='/vpn/panel' AND is_deleted=0)
AND NOT EXISTS (SELECT 1 FROM blade_menu m WHERE m.id=a.id OR m.action=a.action);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT m.id+2000000000,r.id,m.id FROM blade_role r, blade_menu m
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.status=1 AND r.is_deleted=0
AND m.parent_id=1123598815738681300 AND m.id IN (1123598815738681318,1123598815738681319)
AND m.action IN ('vpn:panel:plan-view','vpn:panel:plan-edit') AND m.is_deleted=0
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE (role_id=r.id AND menu_id=m.id) OR id=m.id+2000000000);

-- VPN 发放及本人订阅菜单。仅向平台种子管理员初始授权。
INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681320,0,'vpnMySubscriptions','我的 VPN 订阅','/vpn/my-subscriptions','views/vpn/my-subscriptions','el-icon-Connection',23,1,'',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681320 OR path='/vpn/my-subscriptions');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT a.id,a.parent_id,a.code,a.name,2,a.sort,a.action,1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
FROM (
  SELECT 1123598815738681321 AS id,1123598815738681310 AS parent_id,'vpn_subscription_grant' AS code,'发放订阅' AS name,6 AS sort,'vpn:subscription:grant' AS action
  UNION ALL SELECT 1123598815738681322,1123598815738681320,'vpn_subscription_self','查看本人订阅',1,'vpn:subscription:self'
  UNION ALL SELECT 1123598815738681323,1123598815738681320,'vpn_subscription_link','获取原生订阅链接',2,'vpn:subscription:link'
) a
WHERE EXISTS (SELECT 1 FROM blade_menu WHERE id=a.parent_id AND is_deleted=0)
AND NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=a.id OR action=a.action);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT m.id+2000000000,r.id,m.id FROM blade_role r, blade_menu m
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.status=1 AND r.is_deleted=0
AND m.is_deleted=0 AND (
  (m.id=1123598815738681320 AND m.path='/vpn/my-subscriptions')
  OR (m.id=1123598815738681321 AND m.action='vpn:subscription:grant')
  OR (m.id=1123598815738681322 AND m.action='vpn:subscription:self')
  OR (m.id=1123598815738681323 AND m.action='vpn:subscription:link')
)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE (role_id=r.id AND menu_id=m.id) OR id=m.id+2000000000);

-- VPN 设置独立菜单及读写精确权限，仅向平台种子管理员初始授权。
INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681324,0,'vpnSettings','VPN 设置','/vpn/settings','views/vpn/settings','el-icon-Setting',24,1,'',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681324 OR path='/vpn/settings');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT a.id,1123598815738681324,a.code,a.name,2,a.sort,a.action,1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
FROM (
  SELECT 1123598815738681325 AS id,'vpn_settings_view' AS code,'查看 VPN 设置' AS name,1 AS sort,'vpn:settings:view' AS action
  UNION ALL SELECT 1123598815738681326,'vpn_settings_edit','修改 VPN 设置',2,'vpn:settings:edit'
) a
WHERE EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681324 AND path='/vpn/settings' AND is_deleted=0)
AND NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=a.id OR action=a.action);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT m.id+2000000000,r.id,m.id FROM blade_role r, blade_menu m
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.status=1 AND r.is_deleted=0
AND m.is_deleted=0 AND (
  (m.id=1123598815738681324 AND m.path='/vpn/settings')
  OR (m.id=1123598815738681325 AND m.action='vpn:settings:view')
  OR (m.id=1123598815738681326 AND m.action='vpn:settings:edit')
)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE (role_id=r.id AND menu_id=m.id) OR id=m.id+2000000000);

-- 000037_commerce_settings_menu.up.sql
-- 新增商城设置独立菜单 (/commerce/settings) 及读写精确权限，仅向平台种子管理员初始授权。

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681327,1123598815738681000,'commerceSettings','商城设置','/commerce/settings','views/commerce/settings','el-icon-Setting',7,1,'',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681000 AND is_deleted=0)
AND NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681327 OR path='/commerce/settings');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT a.id,1123598815738681327,a.code,a.name,2,a.sort,a.action,1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
FROM (
  SELECT 1123598815738681328 AS id,'commerce_settings_view' AS code,'查看商城设置' AS name,1 AS sort,'commerce:settings:view' AS action
  UNION ALL SELECT 1123598815738681329,'commerce_settings_edit','修改商城设置',2,'commerce:settings:edit'
) a
WHERE EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681327 AND path='/commerce/settings' AND is_deleted=0)
AND NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=a.id OR action=a.action);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT m.id+2000000000,r.id,m.id FROM blade_role r, blade_menu m
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.status=1 AND r.is_deleted=0
AND m.is_deleted=0 AND (
  (m.id=1123598815738681327 AND m.path='/commerce/settings')
  OR (m.id=1123598815738681328 AND m.parent_id=1123598815738681327 AND m.action='commerce:settings:view')
  OR (m.id=1123598815738681329 AND m.parent_id=1123598815738681327 AND m.action='commerce:settings:edit')
)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE (role_id=r.id AND menu_id=m.id) OR id=m.id+2000000000);

-- 新增 VPN 导航目录，沿用原页面和按钮 ID。
INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681330,0,'vpn','VPN','/vpn','Layout','el-icon-Connection',20,1,'',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681330 OR path='/vpn');

-- LIMIT 保留目录查询的独立结果，避免 MySQL 合并同表更新的子查询。
WITH vpn_group AS (
  SELECT id FROM blade_menu
  WHERE path='/vpn' AND parent_id=0 AND component='Layout'
    AND category=1 AND action='' AND status=1 AND is_deleted=0
  ORDER BY id LIMIT 1
)
UPDATE blade_menu
SET parent_id=(SELECT id FROM vpn_group),update_user=0,update_time=CURRENT_TIMESTAMP
WHERE path IN ('/vpn/panel','/vpn/accounts','/vpn/plans','/vpn/my-subscriptions','/vpn/settings')
  AND category=1 AND is_deleted=0 AND COALESCE(parent_id,0) <> (SELECT id FROM vpn_group);
