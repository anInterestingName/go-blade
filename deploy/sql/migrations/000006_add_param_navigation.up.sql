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
