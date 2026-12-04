-- VPN 套餐目录和发布快照。编码在租户内永久占用。
CREATE TABLE IF NOT EXISTS `blade_vpn_plan` (
  `id` BIGINT NOT NULL,
  `code` VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `published_version_id` BIGINT DEFAULT NULL,
  `draft_version_id` BIGINT DEFAULT NULL,
  `revision` BIGINT NOT NULL DEFAULT 1,
  `tenant_id` VARCHAR(12) NOT NULL,
  `create_user` BIGINT NOT NULL DEFAULT 0,
  `create_dept` BIGINT NOT NULL DEFAULT 0,
  `create_time` DATETIME(3) NOT NULL,
  `update_user` BIGINT NOT NULL DEFAULT 0,
  `update_time` DATETIME(3) NOT NULL,
  `status` SMALLINT NOT NULL DEFAULT 1,
  `is_deleted` SMALLINT NOT NULL DEFAULT 0,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_vpn_plan_code` (`tenant_id`, `code`),
  UNIQUE KEY `uk_vpn_plan_tenant_id` (`tenant_id`, `id`),
  KEY `idx_vpn_plan_list` (`tenant_id`, `is_deleted`, `id`),
  CONSTRAINT `chk_vpn_plan_status` CHECK (`status` IN (1,2,3)),
  CONSTRAINT `chk_vpn_plan_revision` CHECK (`revision` > 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE IF NOT EXISTS `blade_vpn_plan_version` (
  `id` BIGINT NOT NULL,
  `plan_id` BIGINT NOT NULL,
  `version_no` INT NOT NULL,
  `name` VARCHAR(80) NOT NULL,
  `duration_days` INT NOT NULL,
  `quota_bytes` BIGINT NOT NULL,
  `pool_key` VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `published_at` DATETIME(3) DEFAULT NULL,
  `tenant_id` VARCHAR(12) NOT NULL,
  `create_user` BIGINT NOT NULL DEFAULT 0,
  `create_dept` BIGINT NOT NULL DEFAULT 0,
  `create_time` DATETIME(3) NOT NULL,
  `update_user` BIGINT NOT NULL DEFAULT 0,
  `update_time` DATETIME(3) NOT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_vpn_plan_version_no` (`tenant_id`, `plan_id`, `version_no`),
  CONSTRAINT `fk_vpn_plan_version` FOREIGN KEY (`tenant_id`, `plan_id`) REFERENCES `blade_vpn_plan` (`tenant_id`, `id`) ON DELETE RESTRICT ON UPDATE RESTRICT,
  CONSTRAINT `chk_vpn_plan_version_terms` CHECK (`version_no` > 0 AND `duration_days` BETWEEN 1 AND 3650 AND `quota_bytes` > 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

-- VPN 套餐菜单及精确动作，其他运营角色按租户显式授权。
INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681310,0,'vpnPlans','VPN 套餐','/vpn/plans','views/vpn/plans','el-icon-Connection',22,1,'',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681310 OR path='/vpn/plans');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT a.id,1123598815738681310,a.code,a.name,2,a.sort,a.action,1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
FROM (
  SELECT 1123598815738681311 AS id,'vpn_plan_view' AS code,'查看套餐和历史' AS name,1 AS sort,'vpn:plan:view' AS action
  UNION ALL SELECT 1123598815738681312,'vpn_plan_create','创建套餐',2,'vpn:plan:create'
  UNION ALL SELECT 1123598815738681313,'vpn_plan_edit','保存草稿',3,'vpn:plan:edit'
  UNION ALL SELECT 1123598815738681314,'vpn_plan_publish','发布套餐',4,'vpn:plan:publish'
  UNION ALL SELECT 1123598815738681315,'vpn_plan_retire','停售套餐',5,'vpn:plan:retire'
) a
WHERE EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681310 AND path='/vpn/plans' AND is_deleted=0)
AND NOT EXISTS (SELECT 1 FROM blade_menu m WHERE m.id=a.id OR m.action=a.action);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT m.id+2000000000,r.id,m.id FROM blade_role r, blade_menu m
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.status=1 AND r.is_deleted=0
AND m.is_deleted=0
AND ((m.id=1123598815738681310 AND m.path='/vpn/plans') OR
     (m.parent_id=1123598815738681310 AND m.action IN ('vpn:plan:view','vpn:plan:create','vpn:plan:edit','vpn:plan:publish','vpn:plan:retire')))
AND NOT EXISTS (SELECT 1 FROM blade_role_menu rm WHERE (rm.role_id=r.id AND rm.menu_id=m.id) OR rm.id=m.id+2000000000);
