-- VPN 面板与租户套餐关系，按套餐 ID 保留跨版本绑定。
CREATE TABLE IF NOT EXISTS `blade_vpn_panel_plan` (
  `panel_id` BIGINT NOT NULL,
  `plan_id` BIGINT NOT NULL,
  `tenant_id` VARCHAR(12) NOT NULL,
  `create_user` BIGINT NOT NULL DEFAULT 0,
  `create_dept` BIGINT NOT NULL DEFAULT 0,
  `create_time` DATETIME(3) NOT NULL,
  `update_user` BIGINT NOT NULL DEFAULT 0,
  `update_time` DATETIME(3) NOT NULL,
  `status` SMALLINT NOT NULL COMMENT '1-启用 2-停用',
  PRIMARY KEY (`panel_id`, `tenant_id`, `plan_id`),
  KEY `idx_vpn_panel_plan_candidates` (`tenant_id`, `plan_id`, `status`, `panel_id`),
  CONSTRAINT `fk_vpn_panel_plan_panel` FOREIGN KEY (`panel_id`) REFERENCES `blade_vpn_panel` (`id`) ON DELETE RESTRICT ON UPDATE RESTRICT,
  CONSTRAINT `fk_vpn_panel_plan_plan` FOREIGN KEY (`tenant_id`, `plan_id`) REFERENCES `blade_vpn_plan` (`tenant_id`, `id`) ON DELETE RESTRICT ON UPDATE RESTRICT,
  CONSTRAINT `chk_vpn_panel_plan_status` CHECK (`status` IN (1,2))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

-- 若 HK 尚未录入，服务首次保存 HK 时在同一事务执行同样的回填。
INSERT INTO blade_vpn_panel_plan (panel_id,plan_id,tenant_id,create_time,update_time,status)
SELECT h.id,p.id,p.tenant_id,UTC_TIMESTAMP(3),UTC_TIMESTAMP(3),1
FROM blade_vpn_panel h CROSS JOIN blade_vpn_plan p
WHERE h.panel_key='hk' AND h.is_deleted=0 AND p.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_vpn_plan_version v WHERE v.tenant_id=p.tenant_id AND v.plan_id=p.id AND v.pool_key='hk')
ON DUPLICATE KEY UPDATE panel_id=blade_vpn_panel_plan.panel_id;

-- VPN 20：平台授权查看和维护面板与套餐绑定。
INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT a.id,1123598815738681300,a.code,a.name,2,a.sort,a.action,1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
FROM (
  SELECT 1123598815738681318 AS id,'vpn_panel_plan_view' AS code,'查看面板套餐绑定' AS name,4 AS sort,'vpn:panel:plan-view' AS action
  UNION ALL SELECT 1123598815738681319,'vpn_panel_plan_edit','维护面板套餐绑定',5,'vpn:panel:plan-edit'
) a
WHERE EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681300 AND path='/vpn/panel' AND is_deleted=0)
AND NOT EXISTS (SELECT 1 FROM blade_menu m WHERE m.id=a.id OR m.action=a.action);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT m.id+2000000000,r.id,m.id FROM blade_role r, blade_menu m
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.status=1 AND r.is_deleted=0
AND m.parent_id=1123598815738681300 AND m.id IN (1123598815738681318,1123598815738681319)
AND m.action IN ('vpn:panel:plan-view','vpn:panel:plan-edit') AND m.is_deleted=0
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE (role_id=r.id AND menu_id=m.id) OR id=m.id+2000000000);
