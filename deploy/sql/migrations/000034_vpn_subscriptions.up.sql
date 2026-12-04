-- 套餐默认开通面板。既有套餐默认无指定面板，单候选时仍可开通。
ALTER TABLE blade_vpn_plan ADD COLUMN default_panel_id bigint NULL AFTER draft_version_id;

-- 租户订阅与持久开通任务共用一条记录。匿名系统执行使用主体 0。
CREATE TABLE IF NOT EXISTS `blade_vpn_subscription` (
  `id` bigint NOT NULL,
  `source` varchar(8) COLLATE utf8mb4_bin NOT NULL,
  `request_id` varchar(64) COLLATE utf8mb4_bin NOT NULL,
  `order_id` bigint NOT NULL DEFAULT 0,
  `owner_user_id` bigint NOT NULL,
  `owner_dept_id` bigint NOT NULL DEFAULT 0,
  `version_id` bigint NOT NULL,
  `plan_id` bigint NOT NULL DEFAULT 0,
  `version_no` int NOT NULL DEFAULT 0,
  `plan_name` varchar(120) NOT NULL DEFAULT '',
  `duration_days` int NOT NULL DEFAULT 0,
  `quota_bytes` bigint NOT NULL DEFAULT 0,
  `panel_id` bigint NOT NULL DEFAULT 0,
  `panel_key` varchar(32) COLLATE utf8mb4_bin NOT NULL DEFAULT '',
  `protocol` varchar(12) COLLATE utf8mb4_bin NOT NULL DEFAULT '',
  `creation_marker` varchar(80) COLLATE utf8mb4_bin NOT NULL DEFAULT '',
  `remote_created_at` varchar(40) COLLATE utf8mb4_bin NOT NULL DEFAULT '',
  `provisional_expiry` bigint NOT NULL DEFAULT 0,
  `starts_at` bigint NOT NULL DEFAULT 0,
  `expires_at` bigint NOT NULL DEFAULT 0,
  `failure_code` varchar(40) COLLATE utf8mb4_bin NOT NULL DEFAULT '',
  `holds_slot` tinyint NOT NULL DEFAULT 0,
  `active_owner` bigint GENERATED ALWAYS AS (CASE WHEN holds_slot = 1 AND is_deleted = 0 THEN owner_user_id ELSE NULL END) STORED,
  `next_attempt` datetime(3) NULL,
  `lease_token` bigint NOT NULL DEFAULT 0,
  `tenant_id` varchar(12) COLLATE utf8mb4_bin NOT NULL,
  `create_user` bigint NOT NULL DEFAULT 0,
  `create_dept` bigint NOT NULL DEFAULT 0,
  `create_time` datetime(3) NOT NULL,
  `update_user` bigint NOT NULL DEFAULT 0,
  `update_time` datetime(3) NOT NULL,
  `status` smallint NOT NULL DEFAULT 1,
  `is_deleted` smallint NOT NULL DEFAULT 0,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_vpn_sub_request` (`tenant_id`,`source`,`create_user`,`request_id`),
  UNIQUE KEY `uk_vpn_sub_active_owner` (`tenant_id`,`active_owner`),
  KEY `idx_vpn_sub_owner` (`tenant_id`,`owner_user_id`,`id`),
  KEY `idx_vpn_sub_due` (`next_attempt`,`id`),
  KEY `idx_vpn_sub_panel` (`panel_key`,`status`),
  CONSTRAINT `ck_vpn_sub_status` CHECK (status BETWEEN 1 AND 6),
  CONSTRAINT `ck_vpn_sub_source` CHECK ((source = 'operator' AND order_id = 0 AND create_user > 0) OR (source = 'commerce' AND order_id > 0 AND create_user = 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci;

-- VPN 发放及本人订阅菜单。仅向平台种子管理员初始授权。
INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681320,0,'vpnMySubscriptions','我的 VPN 订阅','/vpn/my-subscriptions','views/vpn/my-subscriptions','el-icon-Connection',23,1,'',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681320 OR path='/vpn/my-subscriptions');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT a.id,a.parent_id,a.code,a.name,2,a.sort,a.action,1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
FROM (
  SELECT 1123598815738681321 AS id,1123598815738681310 AS parent_id,'vpn_subscription_grant' AS code,'发放订阅' AS name,6 AS sort,'vpn:subscription:grant' AS action
  UNION ALL SELECT 1123598815738681322,1123598815738681320,'vpn_subscription_self','查看本人订阅',1,'vpn:subscription:self'
  UNION ALL SELECT 1123598815738681323,1123598815738681320,'vpn_subscription_link','获取原生订阅链接',2,'vpn:subscription:link'
) a
WHERE EXISTS (SELECT 1 FROM blade_menu WHERE id=a.parent_id AND is_deleted=0)
AND NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=a.id OR action=a.action);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT m.id+2000000000,r.id,m.id FROM blade_role r, blade_menu m
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.status=1 AND r.is_deleted=0
AND m.is_deleted=0 AND (
  (m.id=1123598815738681320 AND m.path='/vpn/my-subscriptions')
  OR (m.id=1123598815738681321 AND m.action='vpn:subscription:grant')
  OR (m.id=1123598815738681322 AND m.action='vpn:subscription:self')
  OR (m.id=1123598815738681323 AND m.action='vpn:subscription:link')
)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE (role_id=r.id AND menu_id=m.id) OR id=m.id+2000000000);
