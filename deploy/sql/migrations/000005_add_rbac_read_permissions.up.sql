-- Add explicit read/edit permission definitions; existing role grants remain explicit.

INSERT INTO blade_menu (id, parent_id, code, name, category, action)
SELECT 1123598815738675340, 0, 'rbac_tenant_list', '租户查询', 2, 'tenant:list'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675340);

INSERT INTO blade_menu (id, parent_id, code, name, category, action)
SELECT 1123598815738675341, 0, 'rbac_user_list', '用户查询', 2, 'user:list'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675341);

INSERT INTO blade_menu (id, parent_id, code, name, category, action)
SELECT 1123598815738675342, 0, 'rbac_user_export', '用户导出', 2, 'user:export'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675342);

INSERT INTO blade_menu (id, parent_id, code, name, category, action)
SELECT 1123598815738675343, 0, 'rbac_role_list', '角色查询', 2, 'role:list'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675343);

INSERT INTO blade_menu (id, parent_id, code, name, category, action)
SELECT 1123598815738675344, 0, 'rbac_menu_list', '菜单查询', 2, 'menu:list'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675344);

INSERT INTO blade_menu (id, parent_id, code, name, category, action)
SELECT 1123598815738675345, 0, 'rbac_log_api_list', '操作日志查询', 2, 'log:api:list'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675345);

INSERT INTO blade_menu (id, parent_id, code, name, category, action)
SELECT 1123598815738675346, 0, 'rbac_log_error_list', '异常日志查询', 2, 'log:error:list'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675346);

INSERT INTO blade_menu (id, parent_id, code, name, category, action)
SELECT 1123598815738675347, 0, 'rbac_param_list', '参数查询', 2, 'param:list'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675347);

INSERT INTO blade_menu (id, parent_id, code, name, category, action)
SELECT 1123598815738675348, 0, 'rbac_oss_list', '对象存储配置查询', 2, 'oss:list'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675348);

INSERT INTO blade_menu (id, parent_id, code, name, category, action)
SELECT 1123598815738675349, 0, 'rbac_user_edit', '用户修改', 2, 'user:edit'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675349);
