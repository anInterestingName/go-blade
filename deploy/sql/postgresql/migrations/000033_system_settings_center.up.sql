-- 000033: 统一系统设置中心、菜单重构与租户运行时配置升级
-- 严格遵守零外键、零业务校验约束、零触发器、零生成列架构红线。

-- 1. 新增租户结构化运行时设置文档表（列序：id -> 核心业务列 -> tenant_id -> 基础元数据）
CREATE TABLE IF NOT EXISTS blade_system_setting_doc (
    id bigint NOT NULL,
    group_key varchar(64) COLLATE "C" NOT NULL,
    payload_json jsonb NOT NULL,
    lock_version bigint NOT NULL DEFAULT 1,
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    status smallint NOT NULL DEFAULT 1,
    is_deleted smallint NOT NULL DEFAULT 0,
    CONSTRAINT pk_system_setting_doc PRIMARY KEY (id)
);

CREATE UNIQUE INDEX IF NOT EXISTS uk_system_setting_doc_tenant_group
    ON blade_system_setting_doc (tenant_id, group_key)
    WHERE is_deleted = 0;

COMMENT ON TABLE blade_system_setting_doc IS '租户结构化运行时设置文档（通用设置/登录条款/安全策略）';

-- 2. 幂等迁移每个租户有效 account.registerUser 至 settings.auth.register.enabled（lock_version = 1）
INSERT INTO blade_param (
    id,
    tenant_id,
    param_name,
    param_key,
    param_value,
    remark,
    lock_version,
    create_user,
    create_dept,
    create_time,
    update_user,
    update_time,
    status,
    is_deleted
)
SELECT GREATEST(1123598819738700000::bigint, COALESCE((SELECT MAX(id) FROM blade_param), 0))
       + row_number() OVER (ORDER BY src.tenant_id),
       src.tenant_id,
       '允许访客自助注册',
       'settings.auth.register.enabled',
       CASE
           WHEN lower(trim(src.param_value)) IN ('true', '1', 'yes', 'enabled') THEN 'true'
           ELSE 'false'
       END,
       '控制登录页是否开放访客自助注册账号；由 000033 从 account.registerUser 迁移。',
       1,
       0,
       0,
       date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
       0,
       date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
       1,
       0
FROM (
    SELECT DISTINCT ON (rtrim(p.tenant_id) COLLATE "C")
           rtrim(p.tenant_id) AS tenant_id,
           p.param_value
    FROM blade_param AS p
    WHERE p.is_deleted = 0
      AND p.status = 1
      AND lower(trim(translate(p.param_key, E'\t\r\n', '   '))) COLLATE "C" = 'account.registeruser'
    ORDER BY rtrim(p.tenant_id) COLLATE "C", p.id DESC
) AS src
WHERE NOT EXISTS (
    SELECT 1
    FROM blade_param AS existing
    WHERE rtrim(existing.tenant_id) COLLATE "C" = src.tenant_id COLLATE "C"
      AND existing.is_deleted = 0
      AND lower(trim(translate(existing.param_key, E'\t\r\n', '   '))) COLLATE "C" = 'settings.auth.register.enabled'
);

-- 逻辑删除旧 account.registerUser 参数行，收口注册开关单一事实源
UPDATE blade_param
SET is_deleted = 1,
    update_time = date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC')
WHERE is_deleted = 0
  AND lower(trim(translate(param_key, E'\t\r\n', '   '))) COLLATE "C" = 'account.registeruser';

-- 3. 幂等写入「系统设置」顶级目录与子菜单、精确权限按钮（号段 1123598815738681500..1512）
INSERT INTO blade_menu (id, parent_id, code, name, alias, path, component, icon, sort, category, action, status, is_deleted) VALUES
    (1123598815738681500, 0, 'systemSettings', '系统设置', '', '/settings', 'Layout', 'el-icon-Setting', 3, 1, '', 1, 0),
    (1123598815738681501, 1123598815738681500, 'settingsGeneral', '通用设置', '', '/settings/general', 'views/settings/general', 'el-icon-Brush', 1, 1, '', 1, 0),
    (1123598815738681502, 1123598815738681501, 'settings_general_view', '查看通用设置', '', '', '', '', 1, 2, 'system:settings:general:view', 1, 0),
    (1123598815738681503, 1123598815738681501, 'settings_general_edit', '修改通用设置', '', '', '', '', 2, 2, 'system:settings:general:edit', 1, 0),
    (1123598815738681504, 1123598815738681500, 'settingsSecurity', '安全认证', '', '/settings/security', 'views/settings/security', 'el-icon-Lock', 2, 1, '', 1, 0),
    (1123598815738681505, 1123598815738681504, 'settings_security_view', '查看安全认证', '', '', '', '', 1, 2, 'system:settings:security:view', 1, 0),
    (1123598815738681506, 1123598815738681504, 'settings_security_edit', '修改安全认证', '', '', '', '', 2, 2, 'system:settings:security:edit', 1, 0),
    (1123598815738681507, 1123598815738681500, 'settingsLegal', '登录条款', '', '/settings/legal', 'views/settings/legal', 'el-icon-DocumentChecked', 3, 1, '', 1, 0),
    (1123598815738681508, 1123598815738681507, 'settings_legal_view', '查看登录条款', '', '', '', '', 1, 2, 'system:settings:legal:view', 1, 0),
    (1123598815738681509, 1123598815738681507, 'settings_legal_edit', '修改登录条款', '', '', '', '', 2, 2, 'system:settings:legal:edit', 1, 0),
    (1123598815738681510, 1123598815738681500, 'settingsFeatures', '功能开关', '', '/settings/features', 'views/settings/features', 'el-icon-SwitchButton', 4, 1, '', 1, 0),
    (1123598815738681511, 1123598815738681510, 'auth_settings_view', '查看认证开关', '', '', '', '', 1, 2, 'auth:settings:view', 1, 0),
    (1123598815738681512, 1123598815738681510, 'auth_settings_edit', '修改认证开关', '', '', '', '', 2, 2, 'auth:settings:edit', 1, 0)
ON CONFLICT (id) DO NOTHING;

-- 4. 既有菜单节点迁入「系统设置」(1500) 与权限按钮收口（保留原路由与权限码）
-- 4.1 邮件设置 (1450) -> 系统设置 / 邮件服务 (sort = 5)
UPDATE blade_menu
SET parent_id = 1123598815738681500,
    sort = 5,
    name = CASE WHEN name = '邮件设置' THEN '邮件服务' ELSE name END,
    update_time = date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC')
WHERE id = 1123598815738681450
  AND is_deleted = 0
  AND (parent_id <> 1123598815738681500 OR sort <> 5 OR name = '邮件设置');

-- 4.2 对象存储 (377) -> 系统设置 (sort = 6)，并收口 348/333/334 权限按钮至 377
UPDATE blade_menu
SET parent_id = 1123598815738681500,
    sort = 6,
    update_time = date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC')
WHERE id = 1123598815738675377
  AND is_deleted = 0
  AND (parent_id <> 1123598815738681500 OR sort <> 6);

UPDATE blade_menu
SET parent_id = 1123598815738675377,
    update_time = date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC')
WHERE id IN (1123598815738675348, 1123598815738675333, 1123598815738675334)
  AND is_deleted = 0
  AND parent_id <> 1123598815738675377;

-- 4.3 参数管理 (206) -> 系统设置 / 高级参数 (sort = 7)
UPDATE blade_menu
SET parent_id = 1123598815738681500,
    sort = 7,
    name = CASE WHEN name = '参数管理' THEN '高级参数' ELSE name END,
    update_time = date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC')
WHERE id = 1123598815738675206
  AND is_deleted = 0
  AND (parent_id <> 1123598815738681500 OR sort <> 7 OR name = '参数管理');

-- 4.4 将 VPN 设置权限按钮 (1325/1326) 改挂至「功能开关」(1510)
UPDATE blade_menu
SET parent_id = 1123598815738681510,
    sort = 3,
    update_time = date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC')
WHERE id = 1123598815738681325
  AND is_deleted = 0
  AND (parent_id <> 1123598815738681510 OR sort <> 3);

UPDATE blade_menu
SET parent_id = 1123598815738681510,
    sort = 4,
    update_time = date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC')
WHERE id = 1123598815738681326
  AND is_deleted = 0
  AND (parent_id <> 1123598815738681510 OR sort <> 4);

-- 4.5 保护自定义子节点：仅当原 VPN 设置页 (1324) 下已无其他有效子节点时，将其逻辑下线
UPDATE blade_menu
SET is_deleted = 1,
    update_time = date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC')
WHERE id = 1123598815738681324
  AND is_deleted = 0
  AND NOT EXISTS (
      SELECT 1
      FROM blade_menu AS child
      WHERE child.parent_id = 1123598815738681324
        AND child.id <> 1123598815738681324
        AND child.is_deleted = 0
  );

-- 5. 角色授权 (blade_role_menu) 幂等迁移
-- 5.1 超级管理员角色（默认 1123598816738675201 及所有有效 administrator 别名角色）幂等授予 1500..1512
INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT GREATEST(1123598817738850000::bigint, COALESCE((SELECT MAX(id) FROM blade_role_menu), 0))
       + row_number() OVER (ORDER BY admin_roles.role_id, new_menus.menu_id),
       admin_roles.role_id,
       new_menus.menu_id
FROM (
    SELECT r.id AS role_id
    FROM blade_role AS r
    WHERE r.is_deleted = 0
      AND (r.id = 1123598816738675201 OR lower(trim(r.role_alias)) = 'administrator')
) AS admin_roles
CROSS JOIN (VALUES
    (1123598815738681500::bigint),
    (1123598815738681501::bigint),
    (1123598815738681502::bigint),
    (1123598815738681503::bigint),
    (1123598815738681504::bigint),
    (1123598815738681505::bigint),
    (1123598815738681506::bigint),
    (1123598815738681507::bigint),
    (1123598815738681508::bigint),
    (1123598815738681509::bigint),
    (1123598815738681510::bigint),
    (1123598815738681511::bigint),
    (1123598815738681512::bigint)
) AS new_menus(menu_id)
WHERE NOT EXISTS (
    SELECT 1
    FROM blade_role_menu AS existing
    WHERE existing.role_id = admin_roles.role_id
      AND existing.menu_id = new_menus.menu_id
);

-- 5.2 为持有任意域功能开关权限的存量角色幂等补齐「功能开关」(1510)
INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT GREATEST(1123598817738850000::bigint, COALESCE((SELECT MAX(id) FROM blade_role_menu), 0))
       + row_number() OVER (ORDER BY roles.role_id),
       roles.role_id,
       1123598815738681510
FROM (
    SELECT DISTINCT rm.role_id
    FROM blade_role_menu AS rm
    LEFT JOIN blade_menu AS m
      ON m.id = rm.menu_id
     AND m.is_deleted = 0
    WHERE rm.menu_id IN (
            1123598815738681325,
            1123598815738681326,
            1123598815738681511,
            1123598815738681512
          )
       OR m.action IN (
            'vpn:settings:view',
            'vpn:settings:edit',
            'commerce:settings:view',
            'commerce:settings:edit',
            'commerce:payment:settings:view',
            'commerce:payment:settings:edit',
            'commerce:promo:view',
            'commerce:promo:edit',
            'auth:settings:view',
            'auth:settings:edit'
          )
) AS roles
WHERE NOT EXISTS (
    SELECT 1
    FROM blade_role_menu AS existing
    WHERE existing.role_id = roles.role_id
      AND existing.menu_id = 1123598815738681510
);

-- 5.3 为持有任意系统设置子菜单或迁入设置权限的存量角色幂等补齐「系统设置」(1500)
INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT GREATEST(1123598817738850000::bigint, COALESCE((SELECT MAX(id) FROM blade_role_menu), 0))
       + row_number() OVER (ORDER BY roles.role_id),
       roles.role_id,
       1123598815738681500
FROM (
    SELECT DISTINCT rm.role_id
    FROM blade_role_menu AS rm
    LEFT JOIN blade_menu AS m
      ON m.id = rm.menu_id
     AND m.is_deleted = 0
    WHERE rm.menu_id IN (
            1123598815738681450,
            1123598815738675377,
            1123598815738675206,
            1123598815738681501,
            1123598815738681504,
            1123598815738681507,
            1123598815738681510,
            1123598815738681325,
            1123598815738681326
          )
       OR m.action IN (
            'system:mail:view',
            'system:mail:channel:edit',
            'system:mail:template:edit',
            'system:mail:test',
            'system:mail:log:view',
            'oss:list',
            'oss:add',
            'oss:delete',
            'param:list',
            'param:add',
            'param:delete',
            'system:settings:general:view',
            'system:settings:general:edit',
            'system:settings:security:view',
            'system:settings:security:edit',
            'system:settings:legal:view',
            'system:settings:legal:edit',
            'auth:settings:view',
            'auth:settings:edit',
            'vpn:settings:view',
            'vpn:settings:edit',
            'commerce:settings:view',
            'commerce:settings:edit',
            'commerce:payment:settings:view',
            'commerce:payment:settings:edit',
            'commerce:promo:view',
            'commerce:promo:edit'
          )
) AS roles
WHERE NOT EXISTS (
    SELECT 1
    FROM blade_role_menu AS existing
    WHERE existing.role_id = roles.role_id
      AND existing.menu_id = 1123598815738681500
);

-- 5.4 当原 VPN 设置页 (1324) 已逻辑下线时，清理角色授权中的陈旧绑定防止授权树回流
DELETE FROM blade_role_menu AS rm
WHERE rm.menu_id = 1123598815738681324
  AND EXISTS (
      SELECT 1
      FROM blade_menu AS m
      WHERE m.id = 1123598815738681324
        AND m.is_deleted = 1
  );

-- 6. 顶栏导航 (blade_top_menu_setting) 幂等迁绑
-- 对曾绑定旧父目录 (200/376/1330) 或已绑定迁入子菜单 (1450/377/206/1324) 的顶栏分组，幂等补绑 1500 及对应迁入节点
INSERT INTO blade_top_menu_setting (id, tenant_id, top_menu_id, menu_id)
SELECT GREATEST(1123598818738850000::bigint, COALESCE((SELECT MAX(id) FROM blade_top_menu_setting), 0))
       + row_number() OVER (ORDER BY targets.tenant_id, targets.top_menu_id, targets.menu_id),
       targets.tenant_id,
       targets.top_menu_id,
       targets.menu_id
FROM (
    SELECT DISTINCT s.tenant_id, s.top_menu_id, 1123598815738681500::bigint AS menu_id
    FROM blade_top_menu_setting AS s
    WHERE s.menu_id IN (
        1123598815738675200,
        1123598815738675376,
        1123598815738681330,
        1123598815738681450,
        1123598815738675377,
        1123598815738675206,
        1123598815738681324
    )
    UNION
    SELECT DISTINCT s.tenant_id, s.top_menu_id, 1123598815738681450::bigint AS menu_id
    FROM blade_top_menu_setting AS s
    WHERE s.menu_id = 1123598815738675200
    UNION
    SELECT DISTINCT s.tenant_id, s.top_menu_id, 1123598815738675206::bigint AS menu_id
    FROM blade_top_menu_setting AS s
    WHERE s.menu_id = 1123598815738675200
    UNION
    SELECT DISTINCT s.tenant_id, s.top_menu_id, 1123598815738675377::bigint AS menu_id
    FROM blade_top_menu_setting AS s
    WHERE s.menu_id = 1123598815738675376
    UNION
    SELECT DISTINCT s.tenant_id, s.top_menu_id, 1123598815738681510::bigint AS menu_id
    FROM blade_top_menu_setting AS s
    WHERE s.menu_id IN (1123598815738681330, 1123598815738681324)
) AS targets
WHERE NOT EXISTS (
    SELECT 1
    FROM blade_top_menu_setting AS existing
    WHERE existing.tenant_id = targets.tenant_id
      AND existing.top_menu_id = targets.top_menu_id
      AND existing.menu_id = targets.menu_id
);

-- 当 1324 已逻辑下线时，从顶栏导航绑定中清理陈旧的 1324 记录
DELETE FROM blade_top_menu_setting
WHERE menu_id = 1123598815738681324
  AND EXISTS (
      SELECT 1
      FROM blade_menu AS m
      WHERE m.id = 1123598815738681324
        AND m.is_deleted = 1
  );
