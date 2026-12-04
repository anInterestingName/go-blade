-- VPN 存量账户绑定。面板用户名在首期 HK 资源池中永久保留。
CREATE TABLE IF NOT EXISTS `blade_vpn_account` (
  `id` BIGINT NOT NULL,
  `panel_key` VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `username` VARCHAR(32) CHARACTER SET ascii COLLATE ascii_general_ci NOT NULL,
  `remote_created_at` VARCHAR(35) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `owner_user_id` BIGINT NOT NULL,
  `owner_dept_id` BIGINT NOT NULL DEFAULT 0,
  `tenant_id` VARCHAR(12) NOT NULL,
  `create_user` BIGINT NOT NULL DEFAULT 0,
  `create_dept` BIGINT NOT NULL DEFAULT 0,
  `create_time` DATETIME(3) NOT NULL,
  `update_user` BIGINT NOT NULL DEFAULT 0,
  `update_time` DATETIME(3) NOT NULL,
  `status` SMALLINT NOT NULL DEFAULT 1 COMMENT '1-有效',
  `is_deleted` SMALLINT NOT NULL DEFAULT 0,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_vpn_account_remote` (`panel_key`, `username`),
  KEY `idx_vpn_account_page` (`tenant_id`, `panel_key`, `is_deleted`, `status`, `id`),
  KEY `idx_vpn_account_user` (`tenant_id`, `owner_user_id`, `is_deleted`),
  KEY `idx_vpn_account_dept` (`tenant_id`, `owner_dept_id`, `is_deleted`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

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
