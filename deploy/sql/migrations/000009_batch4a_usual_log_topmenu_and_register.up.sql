-- 000009_batch4a_usual_log_topmenu_and_register.up.sql
-- Batch 4A（工单 40, 41, 29, 42, 31）：通用业务日志表、顶部菜单分组与关联表、导航菜单/RBAC 权限及受控注册参数种子（仅授权默认管理员，不扩权普通角色）。

CREATE TABLE IF NOT EXISTS blade_log_usual (
  id bigint NOT NULL,
  tenant_id varchar(12) NOT NULL DEFAULT '000000',
  service_id varchar(64) NOT NULL DEFAULT '',
  server_host varchar(128) DEFAULT '',
  server_ip varchar(64) DEFAULT '',
  env varchar(32) DEFAULT '',
  log_level varchar(32) DEFAULT 'INFO',
  log_id varchar(128) DEFAULT '',
  log_data text,
  method varchar(16) DEFAULT '',
  request_uri varchar(500) DEFAULT '',
  user_agent varchar(500) DEFAULT '',
  params text,
  create_user bigint DEFAULT 0,
  account varchar(45) DEFAULT '',
  create_time datetime DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS blade_top_menu (
  id bigint NOT NULL,
  tenant_id varchar(12) NOT NULL DEFAULT '000000',
  code varchar(100) NOT NULL,
  name varchar(100) NOT NULL,
  source varchar(100) DEFAULT '',
  path varchar(255) DEFAULT '',
  sort int DEFAULT 1,
  create_user bigint DEFAULT 0,
  create_dept bigint DEFAULT 0,
  create_time datetime DEFAULT CURRENT_TIMESTAMP,
  update_user bigint DEFAULT 0,
  update_time datetime DEFAULT CURRENT_TIMESTAMP,
  status smallint DEFAULT 1,
  is_deleted smallint DEFAULT 0,
  PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS blade_top_menu_setting (
  id bigint NOT NULL,
  tenant_id varchar(12) NOT NULL DEFAULT '000000',
  top_menu_id bigint NOT NULL,
  menu_id bigint NOT NULL,
  PRIMARY KEY (id)
);

-- 菜单导航：顶部菜单管理 (/system/topmenu) 与通用业务日志 (/monitor/log/usual)
INSERT INTO blade_menu (id, parent_id, code, name, path, component, icon, sort, category, action)
SELECT 1123598815738675209, 1123598815738675200, 'topmenu', '顶部菜单', '/system/topmenu', 'views/system/topmenu', 'el-icon-menu', 9, 1, ''
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675209);

INSERT INTO blade_menu (id, parent_id, code, name, path, component, icon, sort, category, action)
SELECT 1123598815738675215, 1123598815738675212, 'usual_log', '通用业务日志', '/monitor/log/usual', 'views/monitor/log/usual', 'el-icon-Tickets', 3, 1, ''
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675215);

-- 细粒度 RBAC 按钮权限定义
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

-- 仅授予默认管理租户 (000000) 的超级管理员角色 (administrator)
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

-- 受控注册开关动态参数种子（默认 false 关闭，管理员可通过参数管理开启）
INSERT INTO blade_param (id, tenant_id, param_name, param_key, param_value, remark)
SELECT 1123598819738675203, '000000', '是否开放自助注册', 'account.registerUser', 'false', '控制访客是否可在登录页自助注册账号（true:开放, false:关闭）'
WHERE NOT EXISTS (SELECT 1 FROM blade_param WHERE id = 1123598819738675203);
