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
