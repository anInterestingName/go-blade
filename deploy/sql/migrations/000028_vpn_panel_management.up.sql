-- VPN 平台全局面板。面板标识永久保留，探测数据独立于配置修订。
CREATE TABLE IF NOT EXISTS `blade_vpn_panel` (
  `id` BIGINT NOT NULL,
  `panel_key` VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `name` VARCHAR(80) NOT NULL,
  `origin` VARCHAR(255) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `admin_username` VARBINARY(192) NOT NULL,
  `admin_password` VARBINARY(576) NOT NULL,
  `create_protocol` VARCHAR(12) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '',
  `revision` BIGINT NOT NULL,
  `probe_status` SMALLINT NOT NULL DEFAULT 0,
  `probe_version` VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '',
  `sampled_at` DATETIME(3) NULL,
  `create_user` BIGINT NOT NULL DEFAULT 0,
  `create_dept` BIGINT NOT NULL DEFAULT 0,
  `create_time` DATETIME(3) NOT NULL,
  `update_user` BIGINT NOT NULL DEFAULT 0,
  `update_time` DATETIME(3) NOT NULL,
  `status` SMALLINT NOT NULL COMMENT '1-启用 2-停用',
  `is_deleted` SMALLINT NOT NULL DEFAULT 0,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_vpn_panel_key` (`panel_key`),
  KEY `idx_vpn_panel_page` (`is_deleted`,`id`),
  CONSTRAINT `chk_vpn_panel_status` CHECK (`status` IN (1,2)),
  CONSTRAINT `chk_vpn_panel_probe` CHECK (`probe_status` BETWEEN 0 AND 4),
  CONSTRAINT `chk_vpn_panel_protocol` CHECK (`create_protocol` IN ('','vless','vmess','trojan'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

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
