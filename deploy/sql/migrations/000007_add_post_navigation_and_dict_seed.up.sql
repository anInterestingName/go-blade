-- 岗位管理导航、RBAC按钮归属修复及岗位类型/数据权限类型系统字典种子（兼容 MySQL 8.0 与 SQLite）。

INSERT INTO blade_menu (id, parent_id, code, name, path, component, icon, sort, category, action)
SELECT 1123598815738675207, 1123598815738675200, 'post', '岗位管理', '/system/post', 'views/system/post', 'el-icon-Briefcase', 7, 1, ''
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675207);

INSERT INTO blade_menu (id, parent_id, code, name, category, action)
SELECT 1123598815738675335, 1123598815738675207, 'gw_post_add', '岗位提交(网关权限)', 2, 'post:add'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675335);

INSERT INTO blade_menu (id, parent_id, code, name, category, action)
SELECT 1123598815738675336, 1123598815738675207, 'gw_post_delete', '岗位删除(网关权限)', 2, 'post:delete'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675336);

INSERT INTO blade_menu (id, parent_id, code, name, category, action)
SELECT 1123598815738675343, 1123598815738675203, 'rbac_role_list', '角色查询', 2, 'role:list'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675343);

INSERT INTO blade_menu (id, parent_id, code, name, category, action)
SELECT 1123598815738675344, 1123598815738675204, 'rbac_menu_list', '菜单查询', 2, 'menu:list'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675344);

-- 仅调整默认种子按钮的原始归属；保留管理员已经自定义的其他父节点。
UPDATE blade_menu SET parent_id = 1123598815738675207
WHERE id IN (1123598815738675335, 1123598815738675336)
  AND action IN ('post:add', 'post:delete')
  AND parent_id IN (0, 1123598815738675200);

UPDATE blade_menu SET parent_id = 1123598815738675203
WHERE id = 1123598815738675343
  AND action = 'role:list'
  AND parent_id IN (0, 1123598815738675200)
  AND EXISTS (SELECT 1 FROM blade_menu m WHERE m.id = 1123598815738675203);

UPDATE blade_menu SET parent_id = 1123598815738675204
WHERE id = 1123598815738675344
  AND action = 'menu:list'
  AND parent_id IN (0, 1123598815738675200)
  AND EXISTS (SELECT 1 FROM blade_menu m WHERE m.id = 1123598815738675204);

-- 只补默认管理租户 000000 中既有 administrator 角色，不扩展普通角色或其他租户权限。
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

-- 岗位类型字典 (post_category)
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

-- 数据权限类型字典 (data_scope_type)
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
