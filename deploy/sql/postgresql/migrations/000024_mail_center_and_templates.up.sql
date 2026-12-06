-- 邮件服务配置中心与发送格式模板管理（严格遵循零外键、零业务 CHECK、零触发器、零生成列红线）。

-- 1. 发信通道配置表
CREATE TABLE blade_mail_channel (
    id bigint NOT NULL,
    name varchar(80) NOT NULL,
    provider varchar(24) COLLATE "C" NOT NULL,
    preset varchar(32) COLLATE "C" NOT NULL DEFAULT 'custom',
    host varchar(255) COLLATE "C" NOT NULL DEFAULT '',
    port integer NOT NULL DEFAULT 587,
    security_mode varchar(24) COLLATE "C" NOT NULL DEFAULT 'STARTTLS',
    username varchar(255) NOT NULL DEFAULT '',
    from_address varchar(254) COLLATE "C" NOT NULL,
    from_name varchar(100) NOT NULL DEFAULT '',
    reply_to varchar(254) COLLATE "C" NOT NULL DEFAULT '',
    remark varchar(500) NOT NULL DEFAULT '',
    is_active boolean NOT NULL DEFAULT false,
    credential_version bigint NOT NULL DEFAULT 0,
    last_tested_at timestamp(3) without time zone NULL DEFAULT NULL,
    last_test_ok boolean NULL DEFAULT NULL,
    last_test_summary varchar(300) NOT NULL DEFAULT '',
    revision bigint NOT NULL DEFAULT 1,
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    status smallint NOT NULL DEFAULT 1,
    is_deleted smallint NOT NULL DEFAULT 0,
    CONSTRAINT pk_mail_channel PRIMARY KEY (id)
);
CREATE UNIQUE INDEX uq_mail_channel_active ON blade_mail_channel (tenant_id) WHERE is_deleted = 0 AND is_active = true;
CREATE UNIQUE INDEX uq_mail_channel_name ON blade_mail_channel (tenant_id, name) WHERE is_deleted = 0;
CREATE INDEX ix_mail_channel_list ON blade_mail_channel (tenant_id, is_deleted, is_active DESC, id DESC);
COMMENT ON TABLE blade_mail_channel IS '邮件服务发信通道配置';

-- 2. 通道加密凭据版本表（追加不可变）
CREATE TABLE blade_mail_credential (
    id bigint NOT NULL,
    channel_id bigint NOT NULL,
    provider varchar(24) COLLATE "C" NOT NULL,
    version bigint NOT NULL,
    key_id varchar(64) COLLATE "C" NOT NULL,
    ciphertext bytea NOT NULL,
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    CONSTRAINT pk_mail_credential PRIMARY KEY (id)
);
CREATE UNIQUE INDEX uq_mail_credential_ver ON blade_mail_credential (tenant_id, channel_id, version);
COMMENT ON TABLE blade_mail_credential IS '邮件通道加密凭据版本';

-- 3. 租户发信策略与品牌外观配置表
CREATE TABLE blade_mail_brand_profile (
    id bigint NOT NULL,
    channel_mode varchar(24) COLLATE "C" NOT NULL DEFAULT 'INHERIT_PLATFORM',
    brand_name varchar(80) NOT NULL DEFAULT 'Blade',
    logo_url varchar(512) NOT NULL DEFAULT '',
    primary_color varchar(16) COLLATE "C" NOT NULL DEFAULT '#1677FF',
    default_from_name varchar(100) NOT NULL DEFAULT '',
    footer_text varchar(500) NOT NULL DEFAULT '',
    support_email varchar(254) COLLATE "C" NOT NULL DEFAULT '',
    support_url varchar(512) NOT NULL DEFAULT '',
    revision bigint NOT NULL DEFAULT 1,
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    status smallint NOT NULL DEFAULT 1,
    is_deleted smallint NOT NULL DEFAULT 0,
    CONSTRAINT pk_mail_brand_profile PRIMARY KEY (id)
);
CREATE UNIQUE INDEX uq_mail_brand_tenant ON blade_mail_brand_profile (tenant_id) WHERE is_deleted = 0;
COMMENT ON TABLE blade_mail_brand_profile IS '租户邮件发信策略与品牌外观';

-- 4. 邮件格式与场景模板表
CREATE TABLE blade_mail_template (
    id bigint NOT NULL,
    scene_code varchar(64) COLLATE "C" NOT NULL,
    locale varchar(16) COLLATE "C" NOT NULL,
    format varchar(16) COLLATE "C" NOT NULL DEFAULT 'HTML',
    edit_mode varchar(24) COLLATE "C" NOT NULL DEFAULT 'STRUCTURED',
    subject varchar(200) NOT NULL,
    structured_payload text NOT NULL DEFAULT '{}',
    custom_html text NOT NULL DEFAULT '',
    custom_text text NOT NULL DEFAULT '',
    revision bigint NOT NULL DEFAULT 1,
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    status smallint NOT NULL DEFAULT 1,
    is_deleted smallint NOT NULL DEFAULT 0,
    CONSTRAINT pk_mail_template PRIMARY KEY (id)
);
CREATE UNIQUE INDEX uq_mail_template_scene ON blade_mail_template (tenant_id, scene_code, locale) WHERE is_deleted = 0;
COMMENT ON TABLE blade_mail_template IS '邮件场景格式模板';

-- 5. 脱敏邮件发送记录表（仅追加元数据，严禁存储验证码明文或敏感正文）
CREATE TABLE blade_mail_delivery_log (
    id bigint NOT NULL,
    channel_id bigint NOT NULL DEFAULT 0,
    channel_name varchar(80) NOT NULL DEFAULT '',
    provider varchar(24) COLLATE "C" NOT NULL DEFAULT '',
    scene_code varchar(64) COLLATE "C" NOT NULL,
    locale varchar(16) COLLATE "C" NOT NULL DEFAULT '',
    format varchar(16) COLLATE "C" NOT NULL DEFAULT '',
    recipient_masked varchar(254) NOT NULL,
    subject_preview varchar(200) NOT NULL DEFAULT '',
    send_status varchar(16) COLLATE "C" NOT NULL,
    error_stage varchar(32) COLLATE "C" NOT NULL DEFAULT '',
    error_code varchar(32) COLLATE "C" NOT NULL DEFAULT '',
    error_message varchar(300) NOT NULL DEFAULT '',
    provider_message_id varchar(128) COLLATE "C" NOT NULL DEFAULT '',
    latency_ms integer NOT NULL DEFAULT 0,
    trace_id varchar(64) COLLATE "C" NOT NULL DEFAULT '',
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    CONSTRAINT pk_mail_delivery_log PRIMARY KEY (id)
);
CREATE INDEX ix_mail_delivery_log_query ON blade_mail_delivery_log (tenant_id, create_time DESC, id DESC);
CREATE INDEX ix_mail_delivery_log_scene ON blade_mail_delivery_log (tenant_id, scene_code, send_status, create_time DESC);
COMMENT ON TABLE blade_mail_delivery_log IS '邮件投递脱敏日志';

-- 6. 幂等写入「系统管理 -> 邮件设置」菜单与 5 个精确权限动作（仅授权超级管理员角色）
INSERT INTO blade_menu (id, parent_id, code, name, path, component, icon, sort, category, action, status, is_deleted) VALUES
    (1123598815738681450, 1123598815738675200, 'mailSettings', '邮件设置', '/system/mail', 'views/system/mail', 'el-icon-Message', 11, 1, '', 1, 0),
    (1123598815738681451, 1123598815738681450, 'mail_settings_view', '查看邮件设置', '', '', '', 1, 2, 'system:mail:view', 1, 0),
    (1123598815738681452, 1123598815738681450, 'mail_channel_edit', '维护邮件通道与品牌', '', '', '', 2, 2, 'system:mail:channel:edit', 1, 0),
    (1123598815738681453, 1123598815738681450, 'mail_template_edit', '编辑邮件格式模板', '', '', '', 3, 2, 'system:mail:template:edit', 1, 0),
    (1123598815738681454, 1123598815738681450, 'mail_test_send', '诊断与测试发信', '', '', '', 4, 2, 'system:mail:test', 1, 0),
    (1123598815738681455, 1123598815738681450, 'mail_log_view', '查看邮件发送记录', '', '', '', 5, 2, 'system:mail:log:view', 1, 0)
ON CONFLICT (id) DO NOTHING;

-- 避开 000016 已使用的 1123598817738750000 号段，使用 1123598817738760001..1123598817738760006 幂等授予超管角色。
INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT seed.id, seed.role_id, seed.menu_id
FROM (VALUES
    (1123598817738760001::bigint, 1123598816738675201::bigint, 1123598815738681450::bigint),
    (1123598817738760002::bigint, 1123598816738675201::bigint, 1123598815738681451::bigint),
    (1123598817738760003::bigint, 1123598816738675201::bigint, 1123598815738681452::bigint),
    (1123598817738760004::bigint, 1123598816738675201::bigint, 1123598815738681453::bigint),
    (1123598817738760005::bigint, 1123598816738675201::bigint, 1123598815738681454::bigint),
    (1123598817738760006::bigint, 1123598816738675201::bigint, 1123598815738681455::bigint)
) AS seed(id, role_id, menu_id)
WHERE NOT EXISTS (
    SELECT 1
    FROM blade_role_menu AS existing
    WHERE existing.role_id = seed.role_id
      AND existing.menu_id = seed.menu_id
)
ON CONFLICT (id) DO NOTHING;
