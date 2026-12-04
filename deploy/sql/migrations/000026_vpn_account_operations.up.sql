-- VPN 账户写入操作及跨副本去重。一次只接受一个未完成的账户动作。
CREATE TABLE IF NOT EXISTS `blade_vpn_account_operation` (
  `id` BIGINT NOT NULL,
  `request_id` VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `action` VARCHAR(12) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `account_id` BIGINT NOT NULL,
  `username` VARCHAR(32) CHARACTER SET ascii COLLATE ascii_general_ci NOT NULL,
  `remote_created_at` VARCHAR(35) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '',
  `creation_marker` VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '',
  `protocol` VARCHAR(12) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '',
  `owner_user_id` BIGINT NOT NULL,
  `owner_dept_id` BIGINT NOT NULL DEFAULT 0,
  `desired_enabled` TINYINT(1) NULL,
  `quota_bytes` BIGINT NULL,
  `expires_at` BIGINT NULL,
  `reason` VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '',
  `active_account_id` BIGINT GENERATED ALWAYS AS (CASE WHEN `status` IN (1,2,3) AND `is_deleted` = 0 THEN `account_id` ELSE NULL END) STORED,
  `tenant_id` VARCHAR(12) NOT NULL,
  `create_user` BIGINT NOT NULL DEFAULT 0,
  `create_dept` BIGINT NOT NULL DEFAULT 0,
  `create_time` DATETIME(3) NOT NULL,
  `update_user` BIGINT NOT NULL DEFAULT 0,
  `update_time` DATETIME(3) NOT NULL,
  `status` SMALLINT NOT NULL DEFAULT 1 COMMENT '1-待处理 2-已领取 3-待核实 4-已配置 5-已拒绝',
  `is_deleted` SMALLINT NOT NULL DEFAULT 0,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_vpn_operation_request` (`tenant_id`, `create_user`, `request_id`),
  UNIQUE KEY `uk_vpn_operation_active` (`active_account_id`),
  KEY `idx_vpn_operation_recent` (`tenant_id`, `create_user`, `is_deleted`, `id`),
  CONSTRAINT `chk_vpn_operation_status` CHECK (`status` IN (1,2,3,4,5)),
  CONSTRAINT `chk_vpn_operation_action` CHECK (`action` IN ('create','state','quota','expiry')),
  CONSTRAINT `chk_vpn_operation_values` CHECK ((`quota_bytes` IS NULL OR `quota_bytes` >= 0) AND (`expires_at` IS NULL OR `expires_at` >= 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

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

