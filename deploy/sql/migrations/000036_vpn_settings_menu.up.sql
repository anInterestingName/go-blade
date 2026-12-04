-- 000036_vpn_settings_menu.up.sql
-- 新增 VPN 设置独立菜单 (/vpn/settings) 及读写精确权限，仅向平台种子管理员初始授权。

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
