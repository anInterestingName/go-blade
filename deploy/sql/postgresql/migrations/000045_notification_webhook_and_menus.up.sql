-- Wave 3 (MSG-BE-08)：租户级 Webhook / IM 机器人通道表与消息中心菜单权限种子。
-- 严格遵守数据库红线：0 外键、0 业务 CHECK、0 触发器/业务函数、0 GENERATED STORED 生成列。
-- 物理列序：id -> 核心业务字段 -> tenant_id -> 基础元数据。

-- 1. 新建租户级 Webhook / IM 机器人通道配置表。
CREATE TABLE IF NOT EXISTS blade_notif_webhook_channel (
    id bigint NOT NULL,
    name varchar(128) NOT NULL,
    driver varchar(32) COLLATE "C" NOT NULL,
    endpoint_url_enc bytea NOT NULL,
    endpoint_host_masked varchar(255) COLLATE "C" NOT NULL DEFAULT '',
    signing_secret_enc bytea NULL DEFAULT NULL,
    custom_headers_enc bytea NULL DEFAULT NULL,
    key_id varchar(64) COLLATE "C" NOT NULL DEFAULT '',
    event_codes_json text NOT NULL DEFAULT '[]',
    last_tested_at timestamp(3) without time zone NULL DEFAULT NULL,
    last_test_ok boolean NULL DEFAULT NULL,
    last_test_summary varchar(500) NOT NULL DEFAULT '',
    lock_version bigint NOT NULL DEFAULT 1,
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 1,
    is_deleted smallint NOT NULL DEFAULT 0,
    CONSTRAINT pk_notif_webhook_channel PRIMARY KEY (id)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_notif_webhook_name
    ON blade_notif_webhook_channel (tenant_id, name)
    WHERE is_deleted = 0;

COMMENT ON TABLE blade_notif_webhook_channel IS '租户级 Webhook 与 IM 机器人通道配置表（敏感字段 AES-256-GCM 密文存储）';

-- 2. 消息中心菜单与按钮权限种子（独占 ID 号段 1123598815738681540 - 1123598815738681559）。
--    category = 1 的菜单行 action 置空，查看/编辑/测试/重放等 RBAC 权限码统一挂在 category = 2 按钮行下，
--    确保 service-system 权限收集与网关 exact_permission: true 严格对齐。
INSERT INTO blade_menu (id, parent_id, code, name, alias, path, component, icon, sort, category, action, status, is_deleted) VALUES
    (1123598815738681547, 0,                   'notif',                 '消息中心',     'menu', '/notif',          'Layout',              'el-icon-bell',        7, 1, '',                      1, 0),
    (1123598815738681540, 1123598815738681547, 'notif_template',        '消息模板中心', 'menu', '/notif/template', 'views/notif/template','el-icon-document',    1, 1, '',                      1, 0),
    (1123598815738681548, 1123598815738681540, 'notif_template_view',   '查看模板',     '',     '',                '',                    '',                    0, 2, 'notif:template:view',   1, 0),
    (1123598815738681541, 1123598815738681540, 'notif_template_edit',   '编辑模板',     '',     '',                '',                    '',                    1, 2, 'notif:template:edit',   1, 0),
    (1123598815738681542, 1123598815738681547, 'notif_webhook',         'Webhook 通道', 'menu', '/notif/webhook',  'views/notif/webhook', 'el-icon-connection',  2, 1, '',                      1, 0),
    (1123598815738681549, 1123598815738681542, 'notif_webhook_view',    '查看通道',     '',     '',                '',                    '',                    0, 2, 'notif:webhook:view',    1, 0),
    (1123598815738681543, 1123598815738681542, 'notif_webhook_edit',    '维护通道',     '',     '',                '',                    '',                    1, 2, 'notif:webhook:edit',    1, 0),
    (1123598815738681544, 1123598815738681542, 'notif_webhook_test',    '测试通道',     '',     '',                '',                    '',                    2, 2, 'notif:webhook:test',    1, 0),
    (1123598815738681545, 1123598815738681547, 'notif_delivery',        '投递审计',     'menu', '/notif/delivery', 'views/notif/delivery','el-icon-tickets',     3, 1, '',                      1, 0),
    (1123598815738681550, 1123598815738681545, 'notif_delivery_view',   '查看投递日志', '',     '',                '',                    '',                    0, 2, 'notif:delivery:view',   1, 0),
    (1123598815738681546, 1123598815738681545, 'notif_delivery_replay', '死信重放',     '',     '',                '',                    '',                    1, 2, 'notif:delivery:replay', 1, 0)
ON CONFLICT (id) DO NOTHING;

-- 仅幂等授予默认管理员角色，普通角色不自动扩权。
INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT GREATEST(1123598817738910000::bigint, COALESCE((SELECT MAX(id) FROM blade_role_menu), 0))
       + row_number() OVER (ORDER BY admin_roles.role_id, target_menus.menu_id),
       admin_roles.role_id,
       target_menus.menu_id
FROM (
    SELECT r.id AS role_id
    FROM blade_role AS r
    WHERE r.is_deleted = 0
      AND (r.id = 1123598816738675201 OR lower(trim(r.role_alias)) IN ('administrator', 'admin'))
) AS admin_roles
CROSS JOIN (
    VALUES
        (1123598815738681547::bigint),
        (1123598815738681540::bigint),
        (1123598815738681548::bigint),
        (1123598815738681541::bigint),
        (1123598815738681542::bigint),
        (1123598815738681549::bigint),
        (1123598815738681543::bigint),
        (1123598815738681544::bigint),
        (1123598815738681545::bigint),
        (1123598815738681550::bigint),
        (1123598815738681546::bigint)
) AS target_menus(menu_id)
WHERE NOT EXISTS (
    SELECT 1
    FROM blade_role_menu AS existing
    WHERE existing.role_id = admin_roles.role_id
      AND existing.menu_id = target_menus.menu_id
);
