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
