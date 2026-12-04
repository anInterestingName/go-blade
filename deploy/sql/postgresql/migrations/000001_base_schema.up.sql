-- PostgreSQL 18 业务库结构基线，依据 MySQL 000001～000039 及建库快照。
-- 源校验和、差异取舍和切换期映射见 docs/database/postgresql-baseline.md。

CREATE COLLATION blade_ci_ai (provider = icu, locale = 'und-u-ks-level1', deterministic = false);

CREATE FUNCTION blade_touch_snapshot_update_time() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.update_time IS NOT DISTINCT FROM OLD.update_time
       AND (to_jsonb(NEW) - ARRAY['active_account', 'active_email', 'managed_key'])::text COLLATE "C"
           IS DISTINCT FROM (to_jsonb(OLD) - ARRAY['active_account', 'active_email', 'managed_key'])::text COLLATE "C" THEN
        NEW.update_time := date_trunc('second', statement_timestamp() AT TIME ZONE 'UTC');
    END IF;
    RETURN NEW;
END;
$$;

CREATE FUNCTION blade_touch_outbox_updated_at() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.updated_at IS NOT DISTINCT FROM OLD.updated_at
       AND row_to_json(NEW)::text COLLATE "C" IS DISTINCT FROM row_to_json(OLD)::text COLLATE "C" THEN
        NEW.updated_at := date_trunc('second', statement_timestamp() AT TIME ZONE 'UTC');
    END IF;
    RETURN NEW;
END;
$$;

CREATE TABLE blade_tenant (
    id bigint NOT NULL,
    tenant_id varchar(12) COLLATE blade_ci_ai NOT NULL,
    tenant_name varchar(50) COLLATE blade_ci_ai NOT NULL,
    linkman varchar(20) COLLATE blade_ci_ai DEFAULT '',
    contact_number varchar(20) COLLATE blade_ci_ai DEFAULT '',
    address varchar(255) COLLATE blade_ci_ai DEFAULT '',
    create_user bigint DEFAULT 0,
    create_dept bigint DEFAULT 0,
    create_time timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    update_user bigint DEFAULT 0,
    update_time timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    status smallint DEFAULT 1,
    is_deleted smallint DEFAULT 0,
    security_revision bigint NOT NULL DEFAULT 0,
    CONSTRAINT uk_tenant_id UNIQUE (tenant_id),
    PRIMARY KEY (id)
);
CREATE UNIQUE INDEX uk_tenant_id_padspace ON blade_tenant (rtrim(tenant_id));
CREATE INDEX idx_tenant_is_deleted ON blade_tenant (is_deleted);
CREATE TRIGGER blade_tenant_touch_time BEFORE UPDATE ON blade_tenant
    FOR EACH ROW EXECUTE FUNCTION blade_touch_snapshot_update_time();
COMMENT ON TABLE blade_tenant IS '系统租户表';

CREATE TABLE blade_user (
    id bigint NOT NULL,
    tenant_id varchar(12) COLLATE blade_ci_ai NOT NULL DEFAULT '000000',
    account varchar(254) COLLATE blade_ci_ai NOT NULL,
    password varchar(100) COLLATE blade_ci_ai NOT NULL,
    name varchar(20) COLLATE blade_ci_ai NOT NULL,
    real_name varchar(20) COLLATE blade_ci_ai DEFAULT '',
    avatar varchar(500) COLLATE blade_ci_ai DEFAULT '',
    email varchar(254) COLLATE blade_ci_ai DEFAULT '',
    email_revision bigint NOT NULL DEFAULT 0,
    security_revision bigint NOT NULL DEFAULT 0,
    phone varchar(45) COLLATE blade_ci_ai DEFAULT '',
    dept_id bigint DEFAULT 0,
    post_id varchar(255) COLLATE blade_ci_ai DEFAULT '',
    role_id varchar(255) COLLATE blade_ci_ai DEFAULT '',
    create_user bigint DEFAULT 0,
    create_dept bigint DEFAULT 0,
    create_time timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    update_user bigint DEFAULT 0,
    update_time timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    status smallint DEFAULT 1,
    is_deleted smallint DEFAULT 0,
    active_account varchar(254) COLLATE blade_ci_ai GENERATED ALWAYS AS (CASE WHEN is_deleted = 0 THEN LOWER(TRIM(account)) ELSE NULL END) STORED,
    active_email varchar(254) COLLATE blade_ci_ai GENERATED ALWAYS AS (CASE WHEN is_deleted = 0 AND TRIM(email) <> '' THEN LOWER(TRIM(email)) ELSE NULL END) STORED,
    CONSTRAINT uk_user_active_account UNIQUE (tenant_id, active_account),
    CONSTRAINT uk_user_active_email_global UNIQUE (active_email),
    PRIMARY KEY (id)
);
CREATE UNIQUE INDEX uk_user_active_account_padspace ON blade_user (rtrim(tenant_id), active_account);
CREATE INDEX idx_user_tenant_account ON blade_user (tenant_id, account);
CREATE INDEX idx_user_dept_id ON blade_user (dept_id);
CREATE INDEX idx_user_is_deleted ON blade_user (is_deleted);
CREATE TRIGGER blade_user_touch_time BEFORE UPDATE ON blade_user
    FOR EACH ROW EXECUTE FUNCTION blade_touch_snapshot_update_time();
COMMENT ON TABLE blade_user IS '系统用户表';

CREATE TABLE blade_dept (
    id bigint NOT NULL,
    tenant_id varchar(12) COLLATE blade_ci_ai NOT NULL DEFAULT '000000',
    parent_id bigint DEFAULT 0,
    dept_name varchar(45) COLLATE blade_ci_ai NOT NULL,
    full_name varchar(45) COLLATE blade_ci_ai DEFAULT '',
    sort integer DEFAULT 0,
    remark varchar(255) COLLATE blade_ci_ai DEFAULT '',
    create_user bigint DEFAULT 0,
    create_dept bigint DEFAULT 0,
    create_time timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    update_user bigint DEFAULT 0,
    update_time timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    status smallint DEFAULT 1,
    is_deleted smallint DEFAULT 0,
    PRIMARY KEY (id)
);
CREATE INDEX idx_dept_tenant_parent ON blade_dept (tenant_id, parent_id);
CREATE INDEX idx_dept_is_deleted ON blade_dept (is_deleted);
CREATE TRIGGER blade_dept_touch_time BEFORE UPDATE ON blade_dept
    FOR EACH ROW EXECUTE FUNCTION blade_touch_snapshot_update_time();
COMMENT ON TABLE blade_dept IS '系统部门表';

CREATE TABLE blade_role (
    id bigint NOT NULL,
    tenant_id varchar(12) COLLATE blade_ci_ai NOT NULL DEFAULT '000000',
    parent_id bigint DEFAULT 0,
    role_name varchar(50) COLLATE blade_ci_ai NOT NULL,
    role_alias varchar(50) COLLATE blade_ci_ai NOT NULL,
    data_scope_type integer DEFAULT 1,
    data_scope_dept_ids varchar(1000) COLLATE blade_ci_ai DEFAULT '',
    sort integer DEFAULT 0,
    create_user bigint DEFAULT 0,
    create_dept bigint DEFAULT 0,
    create_time timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    update_user bigint DEFAULT 0,
    update_time timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    status smallint DEFAULT 1,
    is_deleted smallint DEFAULT 0,
    PRIMARY KEY (id)
);
CREATE INDEX idx_role_tenant_alias ON blade_role (tenant_id, role_alias);
CREATE INDEX idx_role_is_deleted ON blade_role (is_deleted);
CREATE TRIGGER blade_role_touch_time BEFORE UPDATE ON blade_role
    FOR EACH ROW EXECUTE FUNCTION blade_touch_snapshot_update_time();
COMMENT ON TABLE blade_role IS '系统角色表';

CREATE TABLE blade_menu (
    id bigint NOT NULL,
    parent_id bigint DEFAULT 0,
    code varchar(255) COLLATE blade_ci_ai NOT NULL,
    name varchar(50) COLLATE blade_ci_ai NOT NULL,
    alias varchar(255) COLLATE blade_ci_ai DEFAULT '',
    path varchar(255) COLLATE blade_ci_ai DEFAULT '',
    component varchar(255) COLLATE blade_ci_ai DEFAULT '',
    icon varchar(50) COLLATE blade_ci_ai DEFAULT '',
    sort integer DEFAULT 0,
    category smallint DEFAULT 1,
    action varchar(50) COLLATE blade_ci_ai DEFAULT '',
    create_user bigint DEFAULT 0,
    create_dept bigint DEFAULT 0,
    create_time timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    update_user bigint DEFAULT 0,
    update_time timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    status smallint DEFAULT 1,
    is_deleted smallint DEFAULT 0,
    PRIMARY KEY (id)
);
CREATE INDEX idx_menu_parent_id ON blade_menu (parent_id);
CREATE INDEX idx_menu_code ON blade_menu (code);
CREATE INDEX idx_menu_is_deleted ON blade_menu (is_deleted);
CREATE TRIGGER blade_menu_touch_time BEFORE UPDATE ON blade_menu
    FOR EACH ROW EXECUTE FUNCTION blade_touch_snapshot_update_time();
COMMENT ON TABLE blade_menu IS '系统菜单与权限按钮表';

CREATE TABLE blade_role_menu (
    id bigint NOT NULL,
    role_id bigint NOT NULL,
    menu_id bigint NOT NULL,
    PRIMARY KEY (id)
);
CREATE INDEX idx_role_menu_role_id ON blade_role_menu (role_id);
CREATE INDEX idx_role_menu_menu_id ON blade_role_menu (menu_id);
COMMENT ON TABLE blade_role_menu IS '角色与菜单权限关联表';

CREATE TABLE blade_dict (
    id bigint NOT NULL,
    parent_id bigint DEFAULT 0,
    code varchar(255) COLLATE blade_ci_ai NOT NULL,
    dict_key varchar(255) COLLATE blade_ci_ai DEFAULT '',
    dict_value varchar(255) COLLATE blade_ci_ai NOT NULL,
    sort integer DEFAULT 0,
    remark varchar(255) COLLATE blade_ci_ai DEFAULT '',
    create_user bigint DEFAULT 0,
    create_dept bigint DEFAULT 0,
    create_time timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    update_user bigint DEFAULT 0,
    update_time timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    status smallint DEFAULT 1,
    is_deleted smallint DEFAULT 0,
    PRIMARY KEY (id)
);
CREATE INDEX idx_dict_parent_id ON blade_dict (parent_id);
CREATE INDEX idx_dict_code ON blade_dict (code);
CREATE INDEX idx_dict_is_deleted ON blade_dict (is_deleted);
CREATE TRIGGER blade_dict_touch_time BEFORE UPDATE ON blade_dict
    FOR EACH ROW EXECUTE FUNCTION blade_touch_snapshot_update_time();
COMMENT ON TABLE blade_dict IS '系统数据字典表';

CREATE TABLE blade_notice (
    id bigint NOT NULL,
    tenant_id varchar(12) COLLATE blade_ci_ai NOT NULL DEFAULT '000000',
    title varchar(255) COLLATE blade_ci_ai NOT NULL,
    category integer DEFAULT 1,
    release_time varchar(64) COLLATE blade_ci_ai DEFAULT '',
    content text COLLATE blade_ci_ai,
    create_user bigint DEFAULT 0,
    create_dept bigint DEFAULT 0,
    create_time timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    update_user bigint DEFAULT 0,
    update_time timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    status smallint DEFAULT 1,
    is_deleted smallint DEFAULT 0,
    PRIMARY KEY (id)
);
CREATE INDEX idx_notice_tenant_category ON blade_notice (tenant_id, category);
CREATE INDEX idx_notice_create_dept ON blade_notice (create_dept);
CREATE INDEX idx_notice_is_deleted ON blade_notice (is_deleted);
CREATE TRIGGER blade_notice_touch_time BEFORE UPDATE ON blade_notice
    FOR EACH ROW EXECUTE FUNCTION blade_touch_snapshot_update_time();
COMMENT ON TABLE blade_notice IS '协同工作台通知公告表';

CREATE TABLE blade_log_api (
    id bigint NOT NULL,
    tenant_id varchar(12) COLLATE blade_ci_ai NOT NULL DEFAULT '000000',
    service_name varchar(64) COLLATE blade_ci_ai NOT NULL DEFAULT '',
    user_id bigint DEFAULT 0,
    account varchar(254) COLLATE blade_ci_ai DEFAULT '',
    method varchar(16) COLLATE blade_ci_ai NOT NULL DEFAULT '',
    path varchar(255) COLLATE blade_ci_ai NOT NULL DEFAULT '',
    query_params varchar(1024) COLLATE blade_ci_ai DEFAULT '',
    request_body text COLLATE blade_ci_ai,
    status_code integer DEFAULT 200,
    duration_ms bigint DEFAULT 0,
    client_ip varchar(64) COLLATE blade_ci_ai DEFAULT '',
    trace_id varchar(64) COLLATE blade_ci_ai DEFAULT '',
    created_at timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    PRIMARY KEY (id)
);
CREATE INDEX idx_log_api_tenant_created ON blade_log_api (tenant_id, created_at);
CREATE INDEX idx_log_api_user_id ON blade_log_api (user_id);
CREATE INDEX idx_log_api_trace_id ON blade_log_api (trace_id);
COMMENT ON TABLE blade_log_api IS 'API 操作审计日志表';

CREATE TABLE blade_mq_outbox (
    id bigint NOT NULL,
    tenant_id varchar(12) COLLATE blade_ci_ai NOT NULL DEFAULT '000000',
    topic varchar(128) COLLATE blade_ci_ai NOT NULL,
    message_key varchar(128) COLLATE blade_ci_ai DEFAULT '',
    payload text COLLATE blade_ci_ai,
    headers text COLLATE blade_ci_ai,
    trace_id varchar(64) COLLATE blade_ci_ai DEFAULT '',
    status smallint DEFAULT 0,
    retry_count integer DEFAULT 0,
    max_retries integer DEFAULT 5,
    next_retry_at timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    error_msg varchar(512) COLLATE blade_ci_ai DEFAULT '',
    created_at timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    updated_at timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    PRIMARY KEY (id)
);
CREATE INDEX idx_outbox_status_next ON blade_mq_outbox (status, next_retry_at);
CREATE INDEX idx_outbox_tenant_status ON blade_mq_outbox (tenant_id, status);
CREATE TRIGGER blade_mq_outbox_touch_time BEFORE UPDATE ON blade_mq_outbox
    FOR EACH ROW EXECUTE FUNCTION blade_touch_outbox_updated_at();
COMMENT ON TABLE blade_mq_outbox IS '分布式消息队列本地事务发件箱表';

CREATE TABLE blade_param (
    id bigint NOT NULL,
    tenant_id varchar(12) COLLATE blade_ci_ai NOT NULL DEFAULT '000000',
    param_name varchar(100) COLLATE blade_ci_ai NOT NULL,
    param_key varchar(100) COLLATE blade_ci_ai NOT NULL,
    param_value varchar(500) COLLATE blade_ci_ai NOT NULL DEFAULT '',
    remark varchar(255) COLLATE blade_ci_ai DEFAULT '',
    lock_version bigint NOT NULL DEFAULT 0,
    managed_key varchar(100) COLLATE "C" GENERATED ALWAYS AS (CASE WHEN is_deleted = 0 AND lower(trim(translate(param_key, E'\t\r\n', '   '))) LIKE 'settings.%' THEN lower(trim(translate(param_key, E'\t\r\n', '   '))) ELSE NULL END) STORED,
    create_user bigint DEFAULT 0,
    create_dept bigint DEFAULT 0,
    create_time timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    update_user bigint DEFAULT 0,
    update_time timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    status smallint DEFAULT 1,
    is_deleted smallint DEFAULT 0,
    CONSTRAINT uk_param_tenant_managed_key UNIQUE (tenant_id, managed_key),
    PRIMARY KEY (id)
);
CREATE UNIQUE INDEX uk_param_tenant_managed_key_padspace ON blade_param (rtrim(tenant_id), managed_key);
CREATE INDEX idx_param_tenant_key ON blade_param (tenant_id, param_key);
CREATE INDEX idx_param_is_deleted ON blade_param (is_deleted);
CREATE TRIGGER blade_param_touch_time BEFORE UPDATE ON blade_param
    FOR EACH ROW EXECUTE FUNCTION blade_touch_snapshot_update_time();
COMMENT ON TABLE blade_param IS '系统动态参数表';

CREATE TABLE blade_setting_audit (
    id bigint NOT NULL,
    setting_key varchar(100) COLLATE blade_ci_ai NOT NULL,
    storage_key varchar(100) COLLATE blade_ci_ai NOT NULL,
    param_id bigint NOT NULL DEFAULT 0,
    before_source varchar(16) COLLATE blade_ci_ai NOT NULL,
    before_value varchar(500) COLLATE blade_ci_ai NOT NULL DEFAULT '',
    after_source varchar(16) COLLATE blade_ci_ai NOT NULL,
    after_value varchar(500) COLLATE blade_ci_ai NOT NULL DEFAULT '',
    before_version bigint NOT NULL DEFAULT 0,
    after_version bigint NOT NULL,
    operator_user_id bigint NOT NULL DEFAULT 0,
    operator_dept_id bigint NOT NULL DEFAULT 0,
    operator_account varchar(254) COLLATE blade_ci_ai NOT NULL DEFAULT '',
    trace_id varchar(64) COLLATE blade_ci_ai NOT NULL DEFAULT '',
    tenant_id varchar(12) COLLATE blade_ci_ai NOT NULL DEFAULT '000000',
    create_time timestamp(3) without time zone NOT NULL,
    CONSTRAINT uk_setting_audit_tenant_key_ver UNIQUE (tenant_id, setting_key, after_version),
    PRIMARY KEY (id)
);
CREATE UNIQUE INDEX uk_setting_audit_tenant_key_ver_padspace ON blade_setting_audit (rtrim(tenant_id), rtrim(setting_key), after_version);
CREATE INDEX idx_setting_audit_tenant_time ON blade_setting_audit (tenant_id, create_time);
COMMENT ON TABLE blade_setting_audit IS '运行时受管配置变更审计表';

CREATE TABLE blade_log_error (
    id bigint NOT NULL,
    tenant_id varchar(12) COLLATE blade_ci_ai NOT NULL DEFAULT '000000',
    service_name varchar(64) COLLATE blade_ci_ai NOT NULL DEFAULT '',
    user_id bigint DEFAULT 0,
    account varchar(254) COLLATE blade_ci_ai DEFAULT '',
    method varchar(16) COLLATE blade_ci_ai NOT NULL DEFAULT '',
    path varchar(255) COLLATE blade_ci_ai NOT NULL DEFAULT '',
    query_params varchar(1024) COLLATE blade_ci_ai DEFAULT '',
    request_body text COLLATE blade_ci_ai,
    status_code integer DEFAULT 500,
    error_type varchar(64) COLLATE blade_ci_ai DEFAULT '',
    error_msg text COLLATE blade_ci_ai,
    stack_trace text COLLATE blade_ci_ai,
    client_ip varchar(64) COLLATE blade_ci_ai DEFAULT '',
    trace_id varchar(64) COLLATE blade_ci_ai DEFAULT '',
    created_at timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    PRIMARY KEY (id)
);
CREATE INDEX idx_log_error_tenant_created ON blade_log_error (tenant_id, created_at);
CREATE INDEX idx_log_error_trace_id ON blade_log_error (trace_id);
COMMENT ON TABLE blade_log_error IS '系统全局异常日志表';

CREATE TABLE blade_attach (
    id bigint NOT NULL,
    tenant_id varchar(12) COLLATE "C" NOT NULL DEFAULT '000000',
    link varchar(500) COLLATE "C" NOT NULL DEFAULT '',
    domain varchar(255) COLLATE "C" NOT NULL DEFAULT '',
    name varchar(255) COLLATE "C" NOT NULL DEFAULT '',
    original_name varchar(255) COLLATE "C" NOT NULL DEFAULT '',
    extension varchar(32) COLLATE "C" NOT NULL DEFAULT '',
    attach_size bigint DEFAULT 0,
    content_type varchar(128) COLLATE "C" DEFAULT '',
    create_user bigint DEFAULT 0,
    create_dept bigint DEFAULT 0,
    create_time timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    update_user bigint DEFAULT 0,
    update_time timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    status smallint DEFAULT 1,
    is_deleted smallint DEFAULT 0,
    storage_config_id bigint NOT NULL DEFAULT 0,
    storage_fingerprint varchar(64) COLLATE "C" NOT NULL DEFAULT '',
    purpose varchar(32) COLLATE "C" NOT NULL DEFAULT 'general',
    resource_version varchar(64) COLLATE "C" NOT NULL DEFAULT '',
    content_sha256 char(64) COLLATE "C" NOT NULL DEFAULT '',
    PRIMARY KEY (id),
    CONSTRAINT ck_attach_purpose CHECK (purpose IN ('general','public_cover','commerce_private')),
    CONSTRAINT ck_attach_private_version CHECK (purpose <> 'commerce_private' OR (CHAR_LENGTH(resource_version) > 0 AND CHAR_LENGTH(content_sha256) = 64))
);
CREATE INDEX idx_attach_tenant_name ON blade_attach (tenant_id, original_name);
CREATE INDEX idx_attach_is_deleted ON blade_attach (is_deleted);
CREATE INDEX idx_attach_storage_config ON blade_attach (tenant_id,storage_config_id,is_deleted);
CREATE INDEX ix_attach_purpose ON blade_attach (tenant_id,purpose,is_deleted,id);
COMMENT ON TABLE blade_attach IS '系统附件元数据表';

CREATE TABLE blade_oss (
    id bigint NOT NULL,
    tenant_id varchar(12) COLLATE blade_ci_ai NOT NULL DEFAULT '000000',
    category varchar(32) COLLATE blade_ci_ai NOT NULL DEFAULT 'local',
    oss_code varchar(64) COLLATE blade_ci_ai NOT NULL DEFAULT '',
    endpoint varchar(255) COLLATE blade_ci_ai NOT NULL DEFAULT '',
    access_key varchar(255) COLLATE blade_ci_ai NOT NULL DEFAULT '',
    secret_key varchar(500) COLLATE blade_ci_ai NOT NULL DEFAULT '',
    bucket_name varchar(128) COLLATE blade_ci_ai NOT NULL DEFAULT 'blade',
    region varchar(64) COLLATE blade_ci_ai NOT NULL DEFAULT 'us-east-1',
    base_dir varchar(255) COLLATE blade_ci_ai DEFAULT '',
    remark varchar(255) COLLATE blade_ci_ai DEFAULT '',
    create_user bigint DEFAULT 0,
    create_dept bigint DEFAULT 0,
    create_time timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    update_user bigint DEFAULT 0,
    update_time timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    status smallint DEFAULT 1,
    is_deleted smallint DEFAULT 0,
    active_tenant varchar(12) COLLATE blade_ci_ai,
    CONSTRAINT ux_oss_active_tenant UNIQUE (active_tenant),
    PRIMARY KEY (id)
);
CREATE INDEX idx_oss_tenant_code ON blade_oss (tenant_id, oss_code);
CREATE INDEX idx_oss_is_deleted ON blade_oss (is_deleted);
CREATE UNIQUE INDEX ux_oss_active_tenant_padspace ON blade_oss (rtrim(active_tenant));
CREATE TRIGGER blade_oss_touch_time BEFORE UPDATE ON blade_oss
    FOR EACH ROW EXECUTE FUNCTION blade_touch_snapshot_update_time();
COMMENT ON TABLE blade_oss IS '多租户对象存储配置表';

CREATE TABLE blade_post (
    id bigint NOT NULL,
    tenant_id varchar(12) COLLATE blade_ci_ai NOT NULL DEFAULT '000000',
    category integer DEFAULT 1,
    post_code varchar(64) COLLATE blade_ci_ai NOT NULL,
    post_name varchar(64) COLLATE blade_ci_ai NOT NULL,
    sort integer DEFAULT 0,
    remark varchar(255) COLLATE blade_ci_ai DEFAULT '',
    create_user bigint DEFAULT 0,
    create_dept bigint DEFAULT 0,
    create_time timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    update_user bigint DEFAULT 0,
    update_time timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    status smallint DEFAULT 1,
    is_deleted smallint DEFAULT 0,
    PRIMARY KEY (id)
);
CREATE INDEX idx_post_tenant_code ON blade_post (tenant_id, post_code);
CREATE INDEX idx_post_is_deleted ON blade_post (is_deleted);
CREATE TRIGGER blade_post_touch_time BEFORE UPDATE ON blade_post
    FOR EACH ROW EXECUTE FUNCTION blade_touch_snapshot_update_time();
COMMENT ON TABLE blade_post IS '系统岗位表';

CREATE TABLE blade_region (
    code varchar(12) COLLATE blade_ci_ai NOT NULL,
    parent_code varchar(12) COLLATE blade_ci_ai NOT NULL DEFAULT '00',
    ancestors varchar(255) COLLATE blade_ci_ai DEFAULT '',
    name varchar(64) COLLATE blade_ci_ai NOT NULL,
    province_code varchar(12) COLLATE blade_ci_ai DEFAULT '',
    province_name varchar(64) COLLATE blade_ci_ai DEFAULT '',
    city_code varchar(12) COLLATE blade_ci_ai DEFAULT '',
    city_name varchar(64) COLLATE blade_ci_ai DEFAULT '',
    district_code varchar(12) COLLATE blade_ci_ai DEFAULT '',
    district_name varchar(64) COLLATE blade_ci_ai DEFAULT '',
    region_level integer DEFAULT 1,
    sort integer DEFAULT 0,
    remark varchar(255) COLLATE blade_ci_ai DEFAULT '',
    is_deleted smallint DEFAULT 0,
    PRIMARY KEY (code)
);
CREATE UNIQUE INDEX blade_region_pkey_padspace ON blade_region (rtrim(code));
CREATE INDEX idx_region_parent ON blade_region (parent_code);
CREATE INDEX idx_region_is_deleted ON blade_region (is_deleted);
COMMENT ON TABLE blade_region IS '国家省市区多级行政区划表';

CREATE TABLE blade_log_usual (
    id bigint NOT NULL,
    tenant_id varchar(12) COLLATE blade_ci_ai NOT NULL DEFAULT '000000',
    service_id varchar(64) COLLATE blade_ci_ai NOT NULL DEFAULT '',
    server_host varchar(128) COLLATE blade_ci_ai DEFAULT '',
    server_ip varchar(64) COLLATE blade_ci_ai DEFAULT '',
    env varchar(32) COLLATE blade_ci_ai DEFAULT '',
    log_level varchar(32) COLLATE blade_ci_ai DEFAULT 'INFO',
    log_id varchar(128) COLLATE blade_ci_ai DEFAULT '',
    log_data text COLLATE blade_ci_ai,
    method varchar(16) COLLATE blade_ci_ai DEFAULT '',
    request_uri varchar(500) COLLATE blade_ci_ai DEFAULT '',
    user_agent varchar(500) COLLATE blade_ci_ai DEFAULT '',
    params text COLLATE blade_ci_ai,
    create_user bigint DEFAULT 0,
    account varchar(254) COLLATE blade_ci_ai DEFAULT '',
    create_time timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    PRIMARY KEY (id)
);
CREATE INDEX idx_log_usual_tenant_time ON blade_log_usual (tenant_id, create_time);
CREATE INDEX idx_log_usual_service ON blade_log_usual (service_id);
CREATE INDEX idx_log_usual_level ON blade_log_usual (log_level);
COMMENT ON TABLE blade_log_usual IS '通用业务与前端运行日志表';

CREATE TABLE blade_top_menu (
    id bigint NOT NULL,
    tenant_id varchar(12) COLLATE blade_ci_ai NOT NULL DEFAULT '000000',
    code varchar(100) COLLATE blade_ci_ai NOT NULL,
    name varchar(100) COLLATE blade_ci_ai NOT NULL,
    source varchar(100) COLLATE blade_ci_ai DEFAULT '',
    path varchar(255) COLLATE blade_ci_ai DEFAULT '',
    sort integer DEFAULT 1,
    create_user bigint DEFAULT 0,
    create_dept bigint DEFAULT 0,
    create_time timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    update_user bigint DEFAULT 0,
    update_time timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    status smallint DEFAULT 1,
    is_deleted smallint DEFAULT 0,
    PRIMARY KEY (id)
);
CREATE INDEX idx_top_menu_tenant_code ON blade_top_menu (tenant_id, code);
CREATE INDEX idx_top_menu_is_deleted ON blade_top_menu (is_deleted);
CREATE TRIGGER blade_top_menu_touch_time BEFORE UPDATE ON blade_top_menu
    FOR EACH ROW EXECUTE FUNCTION blade_touch_snapshot_update_time();
COMMENT ON TABLE blade_top_menu IS '顶部导航菜单分组表';

CREATE TABLE blade_top_menu_setting (
    id bigint NOT NULL,
    tenant_id varchar(12) COLLATE blade_ci_ai NOT NULL DEFAULT '000000',
    top_menu_id bigint NOT NULL,
    menu_id bigint NOT NULL,
    PRIMARY KEY (id)
);
CREATE INDEX idx_top_menu_setting_top_id ON blade_top_menu_setting (tenant_id, top_menu_id);
CREATE INDEX idx_top_menu_setting_menu_id ON blade_top_menu_setting (menu_id);
COMMENT ON TABLE blade_top_menu_setting IS '顶部菜单分组与菜单关联表';

CREATE TABLE blade_tag_category (
    id bigint NOT NULL,
    tenant_id varchar(12) COLLATE blade_ci_ai NOT NULL DEFAULT '000000',
    category_code varchar(64) COLLATE blade_ci_ai NOT NULL,
    category_name varchar(100) COLLATE blade_ci_ai NOT NULL,
    selection_mode smallint NOT NULL DEFAULT 1,
    max_select_count integer NOT NULL DEFAULT 1,
    sort integer NOT NULL DEFAULT 0,
    remark varchar(500) COLLATE blade_ci_ai DEFAULT '',
    lock_version bigint NOT NULL DEFAULT 0,
    create_user bigint DEFAULT 0,
    create_dept bigint DEFAULT 0,
    create_time timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    update_user bigint DEFAULT 0,
    update_time timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    status smallint NOT NULL DEFAULT 1,
    is_deleted smallint NOT NULL DEFAULT 0,
    CONSTRAINT uk_blade_tag_category_tenant_code UNIQUE (tenant_id, category_code),
    PRIMARY KEY (id)
);
CREATE UNIQUE INDEX uk_blade_tag_category_tenant_code_padspace ON blade_tag_category (rtrim(tenant_id), rtrim(category_code));
CREATE INDEX idx_blade_tag_category_list ON blade_tag_category (tenant_id, is_deleted, sort, create_time, id);
CREATE TRIGGER blade_tag_category_touch_time BEFORE UPDATE ON blade_tag_category
    FOR EACH ROW EXECUTE FUNCTION blade_touch_snapshot_update_time();
COMMENT ON TABLE blade_tag_category IS '标签分类表';

CREATE TABLE blade_tag (
    id bigint NOT NULL,
    tenant_id varchar(12) COLLATE blade_ci_ai NOT NULL DEFAULT '000000',
    category_id bigint NOT NULL,
    parent_id bigint NOT NULL DEFAULT 0,
    ancestors varchar(512) COLLATE blade_ci_ai NOT NULL DEFAULT '0',
    depth smallint NOT NULL DEFAULT 1,
    tag_code varchar(64) COLLATE blade_ci_ai NOT NULL,
    tag_name varchar(100) COLLATE blade_ci_ai NOT NULL,
    sort integer NOT NULL DEFAULT 0,
    remark varchar(500) COLLATE blade_ci_ai DEFAULT '',
    lock_version bigint NOT NULL DEFAULT 0,
    create_user bigint DEFAULT 0,
    create_dept bigint DEFAULT 0,
    create_time timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    update_user bigint DEFAULT 0,
    update_time timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    status smallint NOT NULL DEFAULT 1,
    is_deleted smallint NOT NULL DEFAULT 0,
    CONSTRAINT uk_blade_tag_tenant_category_code UNIQUE (tenant_id, category_id, tag_code),
    PRIMARY KEY (id)
);
CREATE UNIQUE INDEX uk_blade_tag_tenant_category_code_padspace ON blade_tag (rtrim(tenant_id), category_id, rtrim(tag_code));
CREATE INDEX idx_blade_tag_tree ON blade_tag (tenant_id, category_id, is_deleted, sort, create_time, id);
CREATE INDEX idx_blade_tag_parent ON blade_tag (tenant_id, category_id, parent_id, is_deleted);
CREATE TRIGGER blade_tag_touch_time BEFORE UPDATE ON blade_tag
    FOR EACH ROW EXECUTE FUNCTION blade_touch_snapshot_update_time();
COMMENT ON TABLE blade_tag IS '层级标签表';

CREATE TABLE blade_ai_prompt (
    id bigint NOT NULL,
    tenant_id varchar(12) COLLATE blade_ci_ai NOT NULL DEFAULT '000000',
    prompt_code varchar(64) COLLATE blade_ci_ai NOT NULL,
    prompt_name varchar(100) COLLATE blade_ci_ai NOT NULL,
    prompt_type varchar(32) COLLATE blade_ci_ai NOT NULL DEFAULT 'GENERAL',
    publish_mode smallint NOT NULL DEFAULT 1,
    fixed_instruction text COLLATE blade_ci_ai,
    user_template text COLLATE blade_ci_ai,
    variable_schema text COLLATE blade_ci_ai NOT NULL,
    draft_revision bigint NOT NULL DEFAULT 1,
    draft_dirty smallint NOT NULL DEFAULT 1,
    current_version_id bigint DEFAULT NULL,
    current_version_no integer NOT NULL DEFAULT 0,
    lock_version bigint NOT NULL DEFAULT 0,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint DEFAULT 0,
    create_time timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    update_user bigint DEFAULT 0,
    update_time timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    status smallint NOT NULL DEFAULT 0,
    is_deleted smallint NOT NULL DEFAULT 0,
    CONSTRAINT uk_blade_ai_prompt_tenant_code UNIQUE (tenant_id, prompt_code),
    PRIMARY KEY (id)
);
CREATE UNIQUE INDEX uk_blade_ai_prompt_tenant_code_padspace ON blade_ai_prompt (rtrim(tenant_id), rtrim(prompt_code));
CREATE INDEX idx_blade_ai_prompt_tenant_creator ON blade_ai_prompt (tenant_id, create_user, is_deleted, update_time);
CREATE INDEX idx_blade_ai_prompt_tenant_type ON blade_ai_prompt (tenant_id, prompt_type, is_deleted, update_time);
CREATE TRIGGER blade_ai_prompt_touch_time BEFORE UPDATE ON blade_ai_prompt
    FOR EACH ROW EXECUTE FUNCTION blade_touch_snapshot_update_time();
COMMENT ON TABLE blade_ai_prompt IS 'AI 提示词草稿主表';

CREATE TABLE blade_ai_prompt_version (
    id bigint NOT NULL,
    tenant_id varchar(12) COLLATE blade_ci_ai NOT NULL DEFAULT '000000',
    prompt_id bigint NOT NULL,
    version_no integer NOT NULL,
    prompt_code varchar(64) COLLATE blade_ci_ai NOT NULL,
    prompt_name varchar(100) COLLATE blade_ci_ai NOT NULL,
    prompt_type varchar(32) COLLATE blade_ci_ai NOT NULL DEFAULT 'GENERAL',
    fixed_instruction text COLLATE blade_ci_ai,
    user_template text COLLATE blade_ci_ai,
    variable_schema text COLLATE blade_ci_ai NOT NULL,
    source_type integer NOT NULL DEFAULT 1,
    source_version_id bigint DEFAULT NULL,
    source_draft_revision bigint DEFAULT NULL,
    content_hash varchar(64) COLLATE blade_ci_ai NOT NULL,
    change_note varchar(500) COLLATE blade_ci_ai NOT NULL DEFAULT '',
    publish_user bigint NOT NULL DEFAULT 0,
    publish_time timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    create_user bigint DEFAULT 0,
    create_dept bigint DEFAULT 0,
    create_time timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    update_user bigint DEFAULT 0,
    update_time timestamp(0) without time zone DEFAULT date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    status smallint NOT NULL DEFAULT 1,
    is_deleted smallint NOT NULL DEFAULT 0,
    CONSTRAINT uk_blade_ai_prompt_version_no UNIQUE (tenant_id, prompt_id, version_no),
    PRIMARY KEY (id)
);
CREATE UNIQUE INDEX uk_blade_ai_prompt_version_no_padspace ON blade_ai_prompt_version (rtrim(tenant_id), prompt_id, version_no);
CREATE INDEX idx_blade_ai_prompt_version_time ON blade_ai_prompt_version (tenant_id, prompt_id, publish_time);
CREATE TRIGGER blade_ai_prompt_version_touch_time BEFORE UPDATE ON blade_ai_prompt_version
    FOR EACH ROW EXECUTE FUNCTION blade_touch_snapshot_update_time();
COMMENT ON TABLE blade_ai_prompt_version IS 'AI 提示词不可变发布版本表';

CREATE TABLE blade_auth_client (
    id bigint NOT NULL,
    client_id varchar(100) COLLATE blade_ci_ai NOT NULL,
    metadata text COLLATE blade_ci_ai NOT NULL,
    revision bigint NOT NULL DEFAULT 0,
    state varchar(20) COLLATE blade_ci_ai NOT NULL,
    operation_key varchar(80) COLLATE blade_ci_ai NOT NULL DEFAULT '',
    operation_action varchar(20) COLLATE blade_ci_ai NOT NULL DEFAULT '',
    lease_until bigint NOT NULL DEFAULT 0,
    tenant_id varchar(12) COLLATE blade_ci_ai NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NULL DEFAULT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NULL DEFAULT NULL,
    CONSTRAINT uk_auth_client_id UNIQUE (client_id),
    PRIMARY KEY (id)
);
CREATE UNIQUE INDEX uk_auth_client_id_padspace ON blade_auth_client (rtrim(client_id));
CREATE INDEX idx_auth_client_tenant ON blade_auth_client (tenant_id);
COMMENT ON TABLE blade_auth_client IS '协议客户端业务目录';

CREATE TABLE blade_report (
    id bigint NOT NULL,
    creation_key varchar(80) COLLATE blade_ci_ai NOT NULL,
    name varchar(100) COLLATE blade_ci_ai NOT NULL,
    content text COLLATE blade_ci_ai,
    revision bigint NOT NULL DEFAULT 0,
    state varchar(24) COLLATE blade_ci_ai NOT NULL,
    operation_key varchar(80) COLLATE blade_ci_ai NOT NULL DEFAULT '',
    operation_owner bigint NOT NULL,
    pending_name varchar(100) COLLATE blade_ci_ai NOT NULL DEFAULT '',
    pending_content text COLLATE blade_ci_ai,
    lease_until bigint NOT NULL DEFAULT 0,
    tenant_id varchar(12) COLLATE blade_ci_ai NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NULL DEFAULT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NULL DEFAULT NULL,
    CONSTRAINT uk_report_create UNIQUE (tenant_id, creation_key),
    PRIMARY KEY (id)
);
CREATE UNIQUE INDEX uk_report_create_padspace ON blade_report (rtrim(tenant_id), rtrim(creation_key));
COMMENT ON TABLE blade_report IS '报表业务目录';

CREATE TABLE blade_commerce_category (
    id bigint NOT NULL,
    parent_id bigint NULL DEFAULT NULL,
    name varchar(100) COLLATE "C" NOT NULL,
    sort integer NOT NULL DEFAULT 0,
    lock_version bigint NOT NULL DEFAULT 1,
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 1,
    is_deleted smallint NOT NULL DEFAULT 0,
    CONSTRAINT uq_c_category_tenant_id UNIQUE (tenant_id,id),
    PRIMARY KEY (id),
    CONSTRAINT ck_c_category_1 CHECK (lock_version >= 1),
    CONSTRAINT ck_c_category_2 CHECK (status IN (1,2)),
    CONSTRAINT ck_c_category_3 CHECK (is_deleted IN (0,1)),
    CONSTRAINT ck_c_category_4 CHECK (id > 0),
    CONSTRAINT ck_c_category_5 CHECK (CHAR_LENGTH(tenant_id) BETWEEN 1 AND 12),
    CONSTRAINT fk_c_category_1 FOREIGN KEY (tenant_id,parent_id) REFERENCES blade_commerce_category (tenant_id,id) ON DELETE RESTRICT ON UPDATE RESTRICT
);
CREATE INDEX ix_c_category_tree ON blade_commerce_category (tenant_id,is_deleted,status,parent_id,sort,id);
COMMENT ON TABLE blade_commerce_category IS '类目树';

CREATE TABLE blade_commerce_product (
    id bigint NOT NULL,
    category_id bigint NOT NULL,
    code varchar(64) COLLATE "C" NOT NULL,
    name varchar(200) COLLATE "C" NOT NULL,
    delivery_type varchar(8) COLLATE "C" NOT NULL,
    description text COLLATE "C" NOT NULL,
    cover_attach_id bigint NULL DEFAULT NULL,
    sort integer NOT NULL DEFAULT 0,
    lock_version bigint NOT NULL DEFAULT 1,
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 1,
    is_deleted smallint NOT NULL DEFAULT 0,
    CONSTRAINT uq_c_product_tenant_id UNIQUE (tenant_id,id),
    CONSTRAINT uq_c_product_code UNIQUE (tenant_id,code),
    PRIMARY KEY (id),
    CONSTRAINT ck_c_product_1 CHECK (delivery_type IN ('CARD','FILE','SERVICE')),
    CONSTRAINT ck_c_product_2 CHECK (lock_version >= 1),
    CONSTRAINT ck_c_product_3 CHECK (status IN (1,2,3)),
    CONSTRAINT ck_c_product_4 CHECK (is_deleted IN (0,1)),
    CONSTRAINT ck_c_product_5 CHECK (id > 0),
    CONSTRAINT ck_c_product_6 CHECK (CHAR_LENGTH(tenant_id) BETWEEN 1 AND 12),
    CONSTRAINT fk_c_product_1 FOREIGN KEY (tenant_id,category_id) REFERENCES blade_commerce_category (tenant_id,id) ON DELETE RESTRICT ON UPDATE RESTRICT
);
CREATE UNIQUE INDEX uq_c_product_code_padspace ON blade_commerce_product (rtrim(tenant_id), rtrim(code));
CREATE INDEX ix_c_product_shop ON blade_commerce_product (tenant_id,is_deleted,status,category_id,sort,id);
COMMENT ON TABLE blade_commerce_product IS '商品';

CREATE TABLE blade_commerce_sku (
    id bigint NOT NULL,
    product_id bigint NOT NULL,
    code varchar(64) COLLATE "C" NOT NULL,
    name varchar(200) COLLATE "C" NOT NULL,
    points_price bigint NOT NULL,
    sale_revision bigint NOT NULL DEFAULT 1,
    lock_version bigint NOT NULL DEFAULT 1,
    sort integer NOT NULL DEFAULT 0,
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 1,
    is_deleted smallint NOT NULL DEFAULT 0,
    CONSTRAINT uq_c_sku_tenant_id UNIQUE (tenant_id,id),
    CONSTRAINT uq_c_sku_code UNIQUE (tenant_id,code),
    PRIMARY KEY (id),
    CONSTRAINT ck_c_sku_1 CHECK (points_price > 0),
    CONSTRAINT ck_c_sku_2 CHECK (sale_revision >= 1),
    CONSTRAINT ck_c_sku_3 CHECK (lock_version >= 1),
    CONSTRAINT ck_c_sku_4 CHECK (status IN (1,2)),
    CONSTRAINT ck_c_sku_5 CHECK (is_deleted IN (0,1)),
    CONSTRAINT ck_c_sku_6 CHECK (id > 0),
    CONSTRAINT ck_c_sku_7 CHECK (CHAR_LENGTH(tenant_id) BETWEEN 1 AND 12),
    CONSTRAINT fk_c_sku_1 FOREIGN KEY (tenant_id,product_id) REFERENCES blade_commerce_product (tenant_id,id) ON DELETE RESTRICT ON UPDATE RESTRICT
);
CREATE UNIQUE INDEX uq_c_sku_code_padspace ON blade_commerce_sku (rtrim(tenant_id), rtrim(code));
CREATE INDEX ix_c_sku_product ON blade_commerce_sku (tenant_id,product_id,is_deleted,status,sort,id);
COMMENT ON TABLE blade_commerce_sku IS '商品规格';

CREATE TABLE blade_commerce_product_asset (
    id bigint NOT NULL,
    sku_id bigint NOT NULL,
    version bigint NOT NULL,
    attach_id bigint NOT NULL,
    resource_version varchar(64) COLLATE "C" NOT NULL,
    display_name varchar(200) COLLATE "C" NOT NULL,
    content_sha256 char(64) COLLATE "C" NOT NULL,
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    CONSTRAINT uq_c_product_asset_tenant_id UNIQUE (tenant_id,id),
    CONSTRAINT uq_c_product_asset_version UNIQUE (tenant_id,sku_id,version),
    PRIMARY KEY (id),
    CONSTRAINT ck_c_product_asset_1 CHECK (version >= 1),
    CONSTRAINT ck_c_product_asset_2 CHECK (id > 0),
    CONSTRAINT ck_c_product_asset_3 CHECK (CHAR_LENGTH(tenant_id) BETWEEN 1 AND 12),
    CONSTRAINT fk_c_product_asset_1 FOREIGN KEY (tenant_id,sku_id) REFERENCES blade_commerce_sku (tenant_id,id) ON DELETE RESTRICT ON UPDATE RESTRICT
);
CREATE UNIQUE INDEX uq_c_product_asset_version_padspace ON blade_commerce_product_asset (rtrim(tenant_id), sku_id, version);
COMMENT ON TABLE blade_commerce_product_asset IS '不可变资料绑定版本';

CREATE TABLE blade_commerce_card_batch (
    id bigint NOT NULL,
    sku_id bigint NOT NULL,
    request_id varchar(64) COLLATE "C" NOT NULL,
    source_name varchar(100) COLLATE "C" NOT NULL,
    content_digest char(64) COLLATE "C" NOT NULL,
    card_count integer NOT NULL,
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 1,
    is_deleted smallint NOT NULL DEFAULT 0,
    CONSTRAINT uq_c_card_batch_tenant_id UNIQUE (tenant_id,id),
    PRIMARY KEY (id),
    CONSTRAINT ck_c_card_batch_1 CHECK (card_count BETWEEN 1 AND 5000),
    CONSTRAINT ck_c_card_batch_2 CHECK (status = 1),
    CONSTRAINT ck_c_card_batch_3 CHECK (is_deleted IN (0,1)),
    CONSTRAINT ck_c_card_batch_4 CHECK (id > 0),
    CONSTRAINT ck_c_card_batch_5 CHECK (CHAR_LENGTH(tenant_id) BETWEEN 1 AND 12),
    CONSTRAINT fk_c_card_batch_1 FOREIGN KEY (tenant_id,sku_id) REFERENCES blade_commerce_sku (tenant_id,id) ON DELETE RESTRICT ON UPDATE RESTRICT
);
CREATE INDEX ix_c_card_batch_sku ON blade_commerce_card_batch (tenant_id,sku_id,create_time,id);
COMMENT ON TABLE blade_commerce_card_batch IS '卡密导入批次';

CREATE TABLE blade_commerce_asset_account (
    id bigint NOT NULL,
    owner_id bigint NOT NULL,
    owner_dept_id bigint NOT NULL DEFAULT 0,
    asset_type varchar(16) COLLATE "C" NOT NULL,
    available bigint NOT NULL DEFAULT 0,
    lock_version bigint NOT NULL DEFAULT 0,
    state_revision bigint NOT NULL DEFAULT 1,
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 1,
    is_deleted smallint NOT NULL DEFAULT 0,
    CONSTRAINT uq_c_asset_account_tenant_id UNIQUE (tenant_id,id),
    CONSTRAINT uq_c_asset_account_owner UNIQUE (tenant_id,owner_id,asset_type),
    PRIMARY KEY (id),
    CONSTRAINT ck_c_asset_account_1 CHECK (asset_type = 'POINTS'),
    CONSTRAINT ck_c_asset_account_2 CHECK (available >= 0),
    CONSTRAINT ck_c_asset_account_3 CHECK (lock_version >= 0),
    CONSTRAINT ck_c_asset_account_4 CHECK (state_revision >= 1),
    CONSTRAINT ck_c_asset_account_5 CHECK (is_deleted = 0),
    CONSTRAINT ck_c_asset_account_6 CHECK (status IN (1,2)),
    CONSTRAINT ck_c_asset_account_7 CHECK (is_deleted IN (0,1)),
    CONSTRAINT ck_c_asset_account_8 CHECK (id > 0),
    CONSTRAINT ck_c_asset_account_9 CHECK (CHAR_LENGTH(tenant_id) BETWEEN 1 AND 12)
);
CREATE UNIQUE INDEX uq_c_asset_account_owner_padspace ON blade_commerce_asset_account (rtrim(tenant_id), owner_id, rtrim(asset_type));
CREATE INDEX ix_c_asset_account_scope ON blade_commerce_asset_account (tenant_id,is_deleted,status,owner_dept_id,owner_id);
COMMENT ON TABLE blade_commerce_asset_account IS '积分账户';

CREATE TABLE blade_commerce_order (
    id bigint NOT NULL,
    order_no varchar(32) COLLATE "C" NOT NULL,
    buyer_id bigint NOT NULL,
    buyer_dept_id bigint NOT NULL DEFAULT 0,
    settlement_method varchar(16) COLLATE "C" NOT NULL,
    unit varchar(8) COLLATE "C" NOT NULL,
    total_points bigint NOT NULL,
    completed_time timestamp(3) without time zone NOT NULL,
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 1,
    is_deleted smallint NOT NULL DEFAULT 0,
    CONSTRAINT uq_c_order_tenant_id UNIQUE (tenant_id,id),
    CONSTRAINT uq_c_order_no UNIQUE (order_no),
    PRIMARY KEY (id),
    CONSTRAINT ck_c_order_1 CHECK (settlement_method = 'POINTS'),
    CONSTRAINT ck_c_order_2 CHECK (unit = 'POINT'),
    CONSTRAINT ck_c_order_3 CHECK (total_points > 0),
    CONSTRAINT ck_c_order_4 CHECK (is_deleted = 0),
    CONSTRAINT ck_c_order_5 CHECK (status = 1),
    CONSTRAINT ck_c_order_6 CHECK (is_deleted IN (0,1)),
    CONSTRAINT ck_c_order_7 CHECK (id > 0),
    CONSTRAINT ck_c_order_8 CHECK (CHAR_LENGTH(tenant_id) BETWEEN 1 AND 12)
);
CREATE UNIQUE INDEX uq_c_order_no_padspace ON blade_commerce_order (rtrim(order_no));
CREATE INDEX ix_c_order_buyer ON blade_commerce_order (tenant_id,buyer_id,completed_time,id);
CREATE INDEX ix_c_order_admin ON blade_commerce_order (tenant_id,buyer_dept_id,completed_time,id);
COMMENT ON TABLE blade_commerce_order IS '已完成兑换订单';

CREATE TABLE blade_commerce_order_item (
    id bigint NOT NULL,
    order_id bigint NOT NULL,
    product_id bigint NOT NULL,
    sku_id bigint NOT NULL,
    product_name varchar(200) COLLATE "C" NOT NULL,
    sku_name varchar(200) COLLATE "C" NOT NULL,
    sku_code varchar(64) COLLATE "C" NOT NULL,
    sale_revision bigint NOT NULL,
    delivery_type varchar(8) COLLATE "C" NOT NULL,
    points_price bigint NOT NULL,
    quantity integer NOT NULL,
    total_points bigint NOT NULL,
    product_asset_id bigint NULL DEFAULT NULL,
    asset_display_name varchar(200) COLLATE "C" NULL DEFAULT NULL,
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    CONSTRAINT uq_c_order_item_tenant_id UNIQUE (tenant_id,id),
    CONSTRAINT uq_c_order_item_order UNIQUE (tenant_id,order_id),
    PRIMARY KEY (id),
    CONSTRAINT ck_c_order_item_1 CHECK (delivery_type IN ('CARD','FILE','SERVICE')),
    CONSTRAINT ck_c_order_item_2 CHECK (sale_revision >= 1),
    CONSTRAINT ck_c_order_item_3 CHECK (points_price > 0),
    CONSTRAINT ck_c_order_item_4 CHECK (total_points > 0),
    CONSTRAINT ck_c_order_item_5 CHECK (quantity BETWEEN 1 AND 100),
    CONSTRAINT ck_c_order_item_6 CHECK ((delivery_type IN ('CARD','SERVICE') AND product_asset_id IS NULL AND asset_display_name IS NULL) OR (delivery_type = 'FILE' AND quantity = 1 AND product_asset_id IS NOT NULL AND asset_display_name IS NOT NULL)),
    CONSTRAINT ck_c_order_item_7 CHECK (id > 0),
    CONSTRAINT ck_c_order_item_8 CHECK (CHAR_LENGTH(tenant_id) BETWEEN 1 AND 12),
    CONSTRAINT fk_c_order_item_1 FOREIGN KEY (tenant_id,order_id) REFERENCES blade_commerce_order (tenant_id,id) ON DELETE RESTRICT ON UPDATE RESTRICT,
    CONSTRAINT fk_c_order_item_2 FOREIGN KEY (tenant_id,product_id) REFERENCES blade_commerce_product (tenant_id,id) ON DELETE RESTRICT ON UPDATE RESTRICT,
    CONSTRAINT fk_c_order_item_3 FOREIGN KEY (tenant_id,sku_id) REFERENCES blade_commerce_sku (tenant_id,id) ON DELETE RESTRICT ON UPDATE RESTRICT,
    CONSTRAINT fk_c_order_item_4 FOREIGN KEY (tenant_id,product_asset_id) REFERENCES blade_commerce_product_asset (tenant_id,id) ON DELETE RESTRICT ON UPDATE RESTRICT
);
CREATE UNIQUE INDEX uq_c_order_item_order_padspace ON blade_commerce_order_item (rtrim(tenant_id), order_id);
COMMENT ON TABLE blade_commerce_order_item IS '不可变成交快照';

CREATE TABLE blade_commerce_card (
    id bigint NOT NULL,
    sku_id bigint NOT NULL,
    batch_id bigint NOT NULL,
    ciphertext bytea NOT NULL,
    key_version varchar(32) COLLATE "C" NOT NULL,
    content_hash char(64) COLLATE "C" NOT NULL,
    order_item_id bigint NULL DEFAULT NULL,
    sold_time timestamp(3) without time zone NULL DEFAULT NULL,
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 1,
    is_deleted smallint NOT NULL DEFAULT 0,
    CONSTRAINT uq_c_card_tenant_id UNIQUE (tenant_id,id),
    CONSTRAINT uq_c_card_hash UNIQUE (tenant_id,sku_id,content_hash),
    PRIMARY KEY (id),
    CONSTRAINT ck_c_card_1 CHECK ((status = 2 AND order_item_id IS NOT NULL AND sold_time IS NOT NULL) OR (status IN (1,3) AND order_item_id IS NULL AND sold_time IS NULL)),
    CONSTRAINT ck_c_card_2 CHECK (is_deleted = 0),
    CONSTRAINT ck_c_card_3 CHECK (status IN (1,2,3)),
    CONSTRAINT ck_c_card_4 CHECK (is_deleted IN (0,1)),
    CONSTRAINT ck_c_card_5 CHECK (id > 0),
    CONSTRAINT ck_c_card_6 CHECK (CHAR_LENGTH(tenant_id) BETWEEN 1 AND 12),
    CONSTRAINT fk_c_card_1 FOREIGN KEY (tenant_id,sku_id) REFERENCES blade_commerce_sku (tenant_id,id) ON DELETE RESTRICT ON UPDATE RESTRICT,
    CONSTRAINT fk_c_card_2 FOREIGN KEY (tenant_id,batch_id) REFERENCES blade_commerce_card_batch (tenant_id,id) ON DELETE RESTRICT ON UPDATE RESTRICT,
    CONSTRAINT fk_c_card_3 FOREIGN KEY (tenant_id,order_item_id) REFERENCES blade_commerce_order_item (tenant_id,id) ON DELETE RESTRICT ON UPDATE RESTRICT,
    CHECK (octet_length(ciphertext) <= 1024)
);
CREATE UNIQUE INDEX uq_c_card_hash_padspace ON blade_commerce_card (rtrim(tenant_id), sku_id, content_hash);
CREATE INDEX ix_c_card_available ON blade_commerce_card (tenant_id,sku_id,is_deleted,status,id);
CREATE INDEX ix_c_card_batch ON blade_commerce_card (tenant_id,batch_id,id);
COMMENT ON TABLE blade_commerce_card IS '加密卡密库存';

CREATE TABLE blade_commerce_asset_entry (
    id bigint NOT NULL,
    account_id bigint NOT NULL,
    account_revision bigint NOT NULL,
    delta bigint NOT NULL,
    before_value bigint NOT NULL,
    after_value bigint NOT NULL,
    source_type varchar(16) COLLATE "C" NOT NULL,
    source_id bigint NOT NULL,
    reason varchar(500) COLLATE "C" NOT NULL,
    reversal_of_id bigint NULL DEFAULT NULL,
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    CONSTRAINT uq_c_asset_entry_tenant_id UNIQUE (tenant_id,id),
    CONSTRAINT uq_c_asset_entry_revision UNIQUE (tenant_id,account_id,account_revision),
    CONSTRAINT uq_c_asset_entry_source UNIQUE (tenant_id,account_id,source_type,source_id),
    CONSTRAINT uq_c_asset_entry_reversal UNIQUE (tenant_id,reversal_of_id),
    PRIMARY KEY (id),
    CONSTRAINT ck_c_asset_entry_1 CHECK (account_revision >= 1),
    CONSTRAINT ck_c_asset_entry_2 CHECK (delta <> 0),
    CONSTRAINT ck_c_asset_entry_3 CHECK (before_value >= 0),
    CONSTRAINT ck_c_asset_entry_4 CHECK (after_value >= 0),
    CONSTRAINT ck_c_asset_entry_5 CHECK (source_type IN ('MANUAL','REVERSAL','REDEMPTION')),
    CONSTRAINT ck_c_asset_entry_6 CHECK ((source_type = 'REVERSAL' AND reversal_of_id IS NOT NULL) OR (source_type <> 'REVERSAL' AND reversal_of_id IS NULL)),
    CONSTRAINT ck_c_asset_entry_7 CHECK (id > 0),
    CONSTRAINT ck_c_asset_entry_8 CHECK (CHAR_LENGTH(tenant_id) BETWEEN 1 AND 12),
    CONSTRAINT fk_c_asset_entry_1 FOREIGN KEY (tenant_id,account_id) REFERENCES blade_commerce_asset_account (tenant_id,id) ON DELETE RESTRICT ON UPDATE RESTRICT,
    CONSTRAINT fk_c_asset_entry_2 FOREIGN KEY (tenant_id,reversal_of_id) REFERENCES blade_commerce_asset_entry (tenant_id,id) ON DELETE RESTRICT ON UPDATE RESTRICT
);
CREATE UNIQUE INDEX uq_c_asset_entry_revision_padspace ON blade_commerce_asset_entry (rtrim(tenant_id), account_id, account_revision);
CREATE UNIQUE INDEX uq_c_asset_entry_source_padspace ON blade_commerce_asset_entry (rtrim(tenant_id), account_id, rtrim(source_type), source_id);
CREATE UNIQUE INDEX uq_c_asset_entry_reversal_padspace ON blade_commerce_asset_entry (rtrim(tenant_id), reversal_of_id);
COMMENT ON TABLE blade_commerce_asset_entry IS '不可变资产账本';

CREATE TABLE blade_commerce_settlement (
    id bigint NOT NULL,
    order_id bigint NOT NULL,
    method varchar(16) COLLATE "C" NOT NULL,
    unit varchar(8) COLLATE "C" NOT NULL,
    amount bigint NOT NULL,
    asset_entry_id bigint NOT NULL,
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    CONSTRAINT uq_c_settlement_tenant_id UNIQUE (tenant_id,id),
    CONSTRAINT uq_c_settlement_order UNIQUE (tenant_id,order_id),
    CONSTRAINT uq_c_settlement_entry UNIQUE (tenant_id,asset_entry_id),
    PRIMARY KEY (id),
    CONSTRAINT ck_c_settlement_1 CHECK (method = 'POINTS'),
    CONSTRAINT ck_c_settlement_2 CHECK (unit = 'POINT'),
    CONSTRAINT ck_c_settlement_3 CHECK (amount > 0),
    CONSTRAINT ck_c_settlement_4 CHECK (id > 0),
    CONSTRAINT ck_c_settlement_5 CHECK (CHAR_LENGTH(tenant_id) BETWEEN 1 AND 12),
    CONSTRAINT fk_c_settlement_1 FOREIGN KEY (tenant_id,order_id) REFERENCES blade_commerce_order (tenant_id,id) ON DELETE RESTRICT ON UPDATE RESTRICT,
    CONSTRAINT fk_c_settlement_2 FOREIGN KEY (tenant_id,asset_entry_id) REFERENCES blade_commerce_asset_entry (tenant_id,id) ON DELETE RESTRICT ON UPDATE RESTRICT
);
CREATE UNIQUE INDEX uq_c_settlement_order_padspace ON blade_commerce_settlement (rtrim(tenant_id), order_id);
CREATE UNIQUE INDEX uq_c_settlement_entry_padspace ON blade_commerce_settlement (rtrim(tenant_id), asset_entry_id);
COMMENT ON TABLE blade_commerce_settlement IS '不可变结算事实';

CREATE TABLE blade_commerce_entitlement (
    id bigint NOT NULL,
    buyer_id bigint NOT NULL,
    buyer_dept_id bigint NOT NULL DEFAULT 0,
    order_item_id bigint NOT NULL,
    product_asset_id bigint NOT NULL,
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 1,
    is_deleted smallint NOT NULL DEFAULT 0,
    CONSTRAINT uq_c_entitlement_tenant_id UNIQUE (tenant_id,id),
    CONSTRAINT uq_c_entitlement_item UNIQUE (tenant_id,order_item_id),
    PRIMARY KEY (id),
    CONSTRAINT ck_c_entitlement_1 CHECK (is_deleted = 0),
    CONSTRAINT ck_c_entitlement_2 CHECK (status = 1),
    CONSTRAINT ck_c_entitlement_3 CHECK (is_deleted IN (0,1)),
    CONSTRAINT ck_c_entitlement_4 CHECK (id > 0),
    CONSTRAINT ck_c_entitlement_5 CHECK (CHAR_LENGTH(tenant_id) BETWEEN 1 AND 12),
    CONSTRAINT fk_c_entitlement_1 FOREIGN KEY (tenant_id,order_item_id) REFERENCES blade_commerce_order_item (tenant_id,id) ON DELETE RESTRICT ON UPDATE RESTRICT,
    CONSTRAINT fk_c_entitlement_2 FOREIGN KEY (tenant_id,product_asset_id) REFERENCES blade_commerce_product_asset (tenant_id,id) ON DELETE RESTRICT ON UPDATE RESTRICT
);
CREATE UNIQUE INDEX uq_c_entitlement_item_padspace ON blade_commerce_entitlement (rtrim(tenant_id), order_item_id);
CREATE INDEX ix_c_entitlement_buyer ON blade_commerce_entitlement (tenant_id,buyer_id,status,id);
COMMENT ON TABLE blade_commerce_entitlement IS '成交资料权益';

CREATE TABLE blade_commerce_delivery (
    id bigint NOT NULL,
    order_item_id bigint NOT NULL,
    unit_no integer NOT NULL,
    delivery_type varchar(8) COLLATE "C" NOT NULL,
    card_id bigint NULL DEFAULT NULL,
    entitlement_id bigint NULL DEFAULT NULL,
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    CONSTRAINT uq_c_delivery_tenant_id UNIQUE (tenant_id,id),
    CONSTRAINT uq_c_delivery_unit UNIQUE (tenant_id,order_item_id,unit_no),
    CONSTRAINT uq_c_delivery_card UNIQUE (tenant_id,card_id),
    CONSTRAINT uq_c_delivery_entitlement UNIQUE (tenant_id,entitlement_id),
    PRIMARY KEY (id),
    CONSTRAINT ck_c_delivery_1 CHECK (unit_no BETWEEN 1 AND 100),
    CONSTRAINT ck_c_delivery_2 CHECK ((delivery_type = 'CARD' AND card_id IS NOT NULL AND entitlement_id IS NULL) OR (delivery_type = 'FILE' AND unit_no = 1 AND card_id IS NULL AND entitlement_id IS NOT NULL)),
    CONSTRAINT ck_c_delivery_3 CHECK (id > 0),
    CONSTRAINT ck_c_delivery_4 CHECK (CHAR_LENGTH(tenant_id) BETWEEN 1 AND 12),
    CONSTRAINT fk_c_delivery_1 FOREIGN KEY (tenant_id,order_item_id) REFERENCES blade_commerce_order_item (tenant_id,id) ON DELETE RESTRICT ON UPDATE RESTRICT,
    CONSTRAINT fk_c_delivery_2 FOREIGN KEY (tenant_id,card_id) REFERENCES blade_commerce_card (tenant_id,id) ON DELETE RESTRICT ON UPDATE RESTRICT,
    CONSTRAINT fk_c_delivery_3 FOREIGN KEY (tenant_id,entitlement_id) REFERENCES blade_commerce_entitlement (tenant_id,id) ON DELETE RESTRICT ON UPDATE RESTRICT
);
CREATE UNIQUE INDEX uq_c_delivery_unit_padspace ON blade_commerce_delivery (rtrim(tenant_id), order_item_id, unit_no);
CREATE UNIQUE INDEX uq_c_delivery_card_padspace ON blade_commerce_delivery (rtrim(tenant_id), card_id);
CREATE UNIQUE INDEX uq_c_delivery_entitlement_padspace ON blade_commerce_delivery (rtrim(tenant_id), entitlement_id);
COMMENT ON TABLE blade_commerce_delivery IS '不可变逐份交付事实';

CREATE TABLE blade_commerce_service_binding (
    sku_id bigint NOT NULL,
    provider_code varchar(32) COLLATE "C" NOT NULL,
    version_id varchar(128) COLLATE "C" NOT NULL,
    display_json json NOT NULL,
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL,
    update_time timestamp(3) without time zone NOT NULL,
    PRIMARY KEY (tenant_id,sku_id),
    CONSTRAINT fk_c_service_binding_1 FOREIGN KEY (tenant_id,sku_id) REFERENCES blade_commerce_sku (tenant_id,id) ON DELETE RESTRICT ON UPDATE RESTRICT
);
CREATE UNIQUE INDEX blade_commerce_service_binding_pkey_padspace ON blade_commerce_service_binding (rtrim(tenant_id), sku_id);

CREATE TABLE blade_commerce_fulfillment_task (
    id bigint NOT NULL,
    order_id bigint NOT NULL,
    buyer_id bigint NOT NULL,
    provider_code varchar(32) COLLATE "C" NOT NULL,
    version_id varchar(128) COLLATE "C" NOT NULL,
    quantity integer NOT NULL,
    display_json json NOT NULL,
    state smallint NOT NULL DEFAULT 0,
    resource_id varchar(128) COLLATE "C" NOT NULL DEFAULT '',
    failure_code varchar(64) COLLATE "C" NOT NULL DEFAULT '',
    next_attempt timestamp(3) without time zone NULL,
    lease_token bigint NOT NULL DEFAULT 0,
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_time timestamp(3) without time zone NOT NULL,
    update_time timestamp(3) without time zone NOT NULL,
    CONSTRAINT uk_c_fulfillment_order UNIQUE (tenant_id,order_id),
    PRIMARY KEY (id),
    CONSTRAINT ck_c_fulfillment_state CHECK (state BETWEEN 0 AND 4),
    CONSTRAINT ck_c_fulfillment_quantity CHECK (quantity BETWEEN 1 AND 100),
    CONSTRAINT fk_c_fulfillment_order FOREIGN KEY (tenant_id,order_id) REFERENCES blade_commerce_order (tenant_id,id) ON DELETE RESTRICT ON UPDATE RESTRICT
);
CREATE UNIQUE INDEX uk_c_fulfillment_order_padspace ON blade_commerce_fulfillment_task (rtrim(tenant_id), order_id);
CREATE INDEX idx_c_fulfillment_due ON blade_commerce_fulfillment_task (tenant_id,next_attempt,id);

CREATE TABLE blade_commerce_request (
    id bigint NOT NULL,
    actor_id bigint NOT NULL,
    operation varchar(32) COLLATE "C" NOT NULL,
    request_id varchar(64) COLLATE "C" NOT NULL,
    params_digest char(64) COLLATE "C" NOT NULL,
    result_type varchar(16) COLLATE "C" NOT NULL,
    result_id bigint NOT NULL,
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    CONSTRAINT uq_c_request_tenant_id UNIQUE (tenant_id,id),
    CONSTRAINT uq_c_request_key UNIQUE (tenant_id,actor_id,operation,request_id),
    PRIMARY KEY (id),
    CONSTRAINT ck_c_request_1 CHECK (operation IN ('REDEEM','ADJUST','REVERSE','IMPORT_CARDS')),
    CONSTRAINT ck_c_request_2 CHECK (result_type IN ('ORDER','ENTRY','BATCH')),
    CONSTRAINT ck_c_request_3 CHECK (actor_id > 0),
    CONSTRAINT ck_c_request_4 CHECK (result_id > 0),
    CONSTRAINT ck_c_request_5 CHECK (id > 0),
    CONSTRAINT ck_c_request_6 CHECK (CHAR_LENGTH(tenant_id) BETWEEN 1 AND 12)
);
CREATE UNIQUE INDEX uq_c_request_key_padspace ON blade_commerce_request (rtrim(tenant_id), actor_id, rtrim(operation), rtrim(request_id));
COMMENT ON TABLE blade_commerce_request IS '成功业务幂等凭据';

CREATE TABLE blade_vpn_account (
    id bigint NOT NULL,
    panel_key varchar(32) COLLATE "C" NOT NULL,
    username varchar(32) COLLATE blade_ci_ai NOT NULL,
    remote_created_at varchar(35) COLLATE "C" NOT NULL,
    owner_user_id bigint NOT NULL,
    owner_dept_id bigint NOT NULL DEFAULT 0,
    tenant_id varchar(12) COLLATE blade_ci_ai NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 1,
    is_deleted smallint NOT NULL DEFAULT 0,
    CONSTRAINT uk_vpn_account_remote UNIQUE (panel_key, username),
    PRIMARY KEY (id),
    CHECK (octet_length(panel_key) = char_length(panel_key)),
    CHECK (octet_length(username) = char_length(username)),
    CHECK (octet_length(remote_created_at) = char_length(remote_created_at))
);
CREATE UNIQUE INDEX uk_vpn_account_remote_padspace ON blade_vpn_account (rtrim(panel_key), rtrim(username));
CREATE INDEX idx_vpn_account_page ON blade_vpn_account (tenant_id, panel_key, is_deleted, status, id);
CREATE INDEX idx_vpn_account_user ON blade_vpn_account (tenant_id, owner_user_id, is_deleted);
CREATE INDEX idx_vpn_account_dept ON blade_vpn_account (tenant_id, owner_dept_id, is_deleted);

CREATE TABLE blade_vpn_account_operation (
    id bigint NOT NULL,
    request_id varchar(64) COLLATE "C" NOT NULL,
    action varchar(12) COLLATE "C" NOT NULL,
    account_id bigint NOT NULL,
    panel_key varchar(32) COLLATE "C" NOT NULL DEFAULT 'hk',
    username varchar(32) COLLATE blade_ci_ai NOT NULL,
    remote_created_at varchar(35) COLLATE "C" NOT NULL DEFAULT '',
    creation_marker varchar(64) COLLATE "C" NOT NULL DEFAULT '',
    protocol varchar(12) COLLATE "C" NOT NULL DEFAULT '',
    owner_user_id bigint NOT NULL,
    owner_dept_id bigint NOT NULL DEFAULT 0,
    desired_enabled boolean NULL,
    quota_bytes bigint NULL,
    expires_at bigint NULL,
    reason varchar(32) COLLATE "C" NOT NULL DEFAULT '',
    active_account_id bigint GENERATED ALWAYS AS (CASE WHEN status IN (1,2,3) AND is_deleted = 0 THEN account_id ELSE NULL END) STORED,
    tenant_id varchar(12) COLLATE blade_ci_ai NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 1,
    is_deleted smallint NOT NULL DEFAULT 0,
    CONSTRAINT uk_vpn_operation_request UNIQUE (tenant_id, create_user, request_id),
    CONSTRAINT uk_vpn_operation_active UNIQUE (active_account_id),
    PRIMARY KEY (id),
    CONSTRAINT chk_vpn_operation_status CHECK (status IN (1,2,3,4,5)),
    CONSTRAINT chk_vpn_operation_action CHECK (action IN ('create','state','quota','expiry')),
    CONSTRAINT chk_vpn_operation_values CHECK ((quota_bytes IS NULL OR quota_bytes >= 0) AND (expires_at IS NULL OR expires_at >= 0)),
    CHECK (octet_length(request_id) = char_length(request_id)),
    CHECK (octet_length(action) = char_length(action)),
    CHECK (octet_length(panel_key) = char_length(panel_key)),
    CHECK (octet_length(username) = char_length(username)),
    CHECK (octet_length(remote_created_at) = char_length(remote_created_at)),
    CHECK (octet_length(creation_marker) = char_length(creation_marker)),
    CHECK (octet_length(protocol) = char_length(protocol)),
    CHECK (octet_length(reason) = char_length(reason))
);
CREATE UNIQUE INDEX uk_vpn_operation_request_padspace ON blade_vpn_account_operation (tenant_id, create_user, rtrim(request_id));
CREATE INDEX idx_vpn_operation_recent ON blade_vpn_account_operation (tenant_id, create_user, is_deleted, id);
CREATE INDEX idx_vpn_operation_panel_active ON blade_vpn_account_operation (panel_key, status, is_deleted);

CREATE TABLE blade_vpn_plan (
    id bigint NOT NULL,
    code varchar(32) COLLATE "C" NOT NULL,
    published_version_id bigint DEFAULT NULL,
    draft_version_id bigint DEFAULT NULL,
    default_panel_id bigint NULL,
    revision bigint NOT NULL DEFAULT 1,
    tenant_id varchar(12) COLLATE blade_ci_ai NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 1,
    is_deleted smallint NOT NULL DEFAULT 0,
    CONSTRAINT uk_vpn_plan_code UNIQUE (tenant_id, code),
    CONSTRAINT uk_vpn_plan_tenant_id UNIQUE (tenant_id, id),
    PRIMARY KEY (id),
    CONSTRAINT chk_vpn_plan_status CHECK (status IN (1,2,3)),
    CONSTRAINT chk_vpn_plan_revision CHECK (revision > 0),
    CHECK (octet_length(code) = char_length(code))
);
CREATE UNIQUE INDEX uk_vpn_plan_code_padspace ON blade_vpn_plan (tenant_id, rtrim(code));
CREATE INDEX idx_vpn_plan_list ON blade_vpn_plan (tenant_id, is_deleted, id);

CREATE TABLE blade_vpn_plan_version (
    id bigint NOT NULL,
    plan_id bigint NOT NULL,
    version_no integer NOT NULL,
    name varchar(80) COLLATE blade_ci_ai NOT NULL,
    duration_days integer NOT NULL,
    quota_bytes bigint NOT NULL,
    pool_key varchar(32) COLLATE "C" NOT NULL,
    published_at timestamp(3) without time zone DEFAULT NULL,
    tenant_id varchar(12) COLLATE blade_ci_ai NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    CONSTRAINT uk_vpn_plan_version_no UNIQUE (tenant_id, plan_id, version_no),
    PRIMARY KEY (id),
    CONSTRAINT fk_vpn_plan_version FOREIGN KEY (tenant_id, plan_id) REFERENCES blade_vpn_plan (tenant_id, id) ON DELETE RESTRICT ON UPDATE RESTRICT,
    CONSTRAINT chk_vpn_plan_version_terms CHECK (version_no > 0 AND duration_days BETWEEN 1 AND 3650 AND quota_bytes > 0),
    CHECK (octet_length(pool_key) = char_length(pool_key))
);

CREATE TABLE blade_vpn_panel (
    id bigint NOT NULL,
    panel_key varchar(32) COLLATE "C" NOT NULL,
    name varchar(80) COLLATE blade_ci_ai NOT NULL,
    origin varchar(255) COLLATE "C" NOT NULL,
    admin_username bytea NOT NULL,
    admin_password bytea NOT NULL,
    create_protocol varchar(12) COLLATE "C" NOT NULL DEFAULT '',
    revision bigint NOT NULL,
    probe_status smallint NOT NULL DEFAULT 0,
    probe_version varchar(64) COLLATE "C" NOT NULL DEFAULT '',
    sampled_at timestamp(3) without time zone NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL,
    is_deleted smallint NOT NULL DEFAULT 0,
    CONSTRAINT uk_vpn_panel_key UNIQUE (panel_key),
    PRIMARY KEY (id),
    CONSTRAINT chk_vpn_panel_status CHECK (status IN (1,2)),
    CONSTRAINT chk_vpn_panel_probe CHECK (probe_status BETWEEN 0 AND 4),
    CONSTRAINT chk_vpn_panel_protocol CHECK (create_protocol IN ('','vless','vmess','trojan')),
    CHECK (octet_length(panel_key) = char_length(panel_key)),
    CHECK (octet_length(origin) = char_length(origin)),
    CHECK (octet_length(admin_username) <= 192),
    CHECK (octet_length(admin_password) <= 576),
    CHECK (octet_length(create_protocol) = char_length(create_protocol)),
    CHECK (octet_length(probe_version) = char_length(probe_version))
);
CREATE UNIQUE INDEX uk_vpn_panel_key_padspace ON blade_vpn_panel (rtrim(panel_key));
CREATE INDEX idx_vpn_panel_page ON blade_vpn_panel (is_deleted,id);

CREATE TABLE blade_vpn_panel_plan (
    panel_id bigint NOT NULL,
    plan_id bigint NOT NULL,
    tenant_id varchar(12) COLLATE blade_ci_ai NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL,
    PRIMARY KEY (panel_id, tenant_id, plan_id),
    CONSTRAINT fk_vpn_panel_plan_panel FOREIGN KEY (panel_id) REFERENCES blade_vpn_panel (id) ON DELETE RESTRICT ON UPDATE RESTRICT,
    CONSTRAINT fk_vpn_panel_plan_plan FOREIGN KEY (tenant_id, plan_id) REFERENCES blade_vpn_plan (tenant_id, id) ON DELETE RESTRICT ON UPDATE RESTRICT,
    CONSTRAINT chk_vpn_panel_plan_status CHECK (status IN (1,2))
);
CREATE INDEX idx_vpn_panel_plan_candidates ON blade_vpn_panel_plan (tenant_id, plan_id, status, panel_id);

CREATE TABLE blade_auth_email_binding (
    id bigint PRIMARY KEY,
    tenant_id varchar(12) COLLATE blade_ci_ai NOT NULL,
    email varchar(254) COLLATE blade_ci_ai NOT NULL,
    user_id bigint NOT NULL,
    profile_revision bigint NOT NULL DEFAULT 0,
    CONSTRAINT uk_email_binding UNIQUE (tenant_id,email),
    CONSTRAINT uk_email_user UNIQUE (tenant_id,user_id)
);
CREATE UNIQUE INDEX uk_email_binding_padspace ON blade_auth_email_binding (rtrim(tenant_id), rtrim(email));
CREATE UNIQUE INDEX uk_email_user_padspace ON blade_auth_email_binding (rtrim(tenant_id), user_id);

CREATE TABLE blade_auth_email_code (
    key varchar(64) COLLATE blade_ci_ai PRIMARY KEY,
    tenant_id varchar(12) COLLATE blade_ci_ai NOT NULL,
    user_id bigint NOT NULL,
    profile_revision bigint NOT NULL DEFAULT 0,
    digest varchar(64) COLLATE blade_ci_ai NOT NULL,
    nonce varchar(64) COLLATE blade_ci_ai NOT NULL,
    expires_at bigint NOT NULL,
    attempts integer NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX blade_auth_email_code_pkey_padspace ON blade_auth_email_code (rtrim(key));
CREATE INDEX idx_email_code_user ON blade_auth_email_code (tenant_id,user_id);

CREATE TABLE blade_auth_email_rate (
    key varchar(64) COLLATE blade_ci_ai PRIMARY KEY,
    tenant_id varchar(12) COLLATE blade_ci_ai NOT NULL,
    count bigint NOT NULL,
    expires_at bigint NOT NULL
);
CREATE UNIQUE INDEX blade_auth_email_rate_pkey_padspace ON blade_auth_email_rate (rtrim(key));

CREATE TABLE blade_auth_email_flow (
    key varchar(64) COLLATE blade_ci_ai PRIMARY KEY,
    slot varchar(64) COLLATE blade_ci_ai NOT NULL,
    tenant_id varchar(12) COLLATE blade_ci_ai NOT NULL,
    user_id bigint NOT NULL,
    purpose varchar(24) COLLATE blade_ci_ai NOT NULL,
    email varchar(254) COLLATE blade_ci_ai NOT NULL,
    revision bigint NOT NULL DEFAULT 0,
    password_digest varchar(64) COLLATE blade_ci_ai NOT NULL,
    challenge varchar(64) COLLATE blade_ci_ai NOT NULL DEFAULT '',
    digest varchar(64) COLLATE blade_ci_ai NOT NULL,
    expires_at bigint NOT NULL,
    attempts integer NOT NULL DEFAULT 0,
    CONSTRAINT uk_email_flow_slot UNIQUE (slot)
);
CREATE UNIQUE INDEX blade_auth_email_flow_pkey_padspace ON blade_auth_email_flow (rtrim(key));
CREATE UNIQUE INDEX uk_email_flow_slot_padspace ON blade_auth_email_flow (rtrim(slot));
CREATE INDEX idx_email_flow_tenant ON blade_auth_email_flow (tenant_id);
CREATE INDEX idx_email_flow_user ON blade_auth_email_flow (user_id);
CREATE INDEX idx_email_flow_expiry ON blade_auth_email_flow (expires_at);

CREATE TABLE blade_auth_email_recovery (
    id bigint PRIMARY KEY,
    tenant_id varchar(12) COLLATE blade_ci_ai NOT NULL,
    user_id bigint NOT NULL,
    actor_id bigint NOT NULL,
    revision bigint NOT NULL,
    reference varchar(80) COLLATE blade_ci_ai NOT NULL,
    created_at bigint NOT NULL,
    expires_at bigint NOT NULL
);
CREATE INDEX idx_recovery_user ON blade_auth_email_recovery (tenant_id, user_id);

CREATE TABLE blade_auth_browser_session (
    id varchar(64) COLLATE blade_ci_ai PRIMARY KEY,
    owner_tenant varchar(12) COLLATE blade_ci_ai NOT NULL,
    user_id bigint NOT NULL,
    family_id varchar(64) COLLATE blade_ci_ai NOT NULL,
    authentication_method varchar(24) COLLATE blade_ci_ai NOT NULL,
    authenticated_at bigint NOT NULL,
    absolute_expires_at bigint NOT NULL,
    last_used_at bigint NOT NULL,
    remembered boolean NOT NULL,
    policy_version bigint NOT NULL,
    security_revision bigint NOT NULL,
    tenant_revision bigint NOT NULL,
    email_revision bigint NOT NULL,
    password_digest varchar(64) COLLATE blade_ci_ai NOT NULL,
    credential_digest varchar(64) COLLATE blade_ci_ai NOT NULL,
    version bigint NOT NULL,
    revoked_at bigint NOT NULL DEFAULT 0,
    CONSTRAINT uk_browser_session_family UNIQUE (family_id)
);
CREATE UNIQUE INDEX blade_auth_browser_session_pkey_padspace ON blade_auth_browser_session (rtrim(id));
CREATE UNIQUE INDEX uk_browser_session_family_padspace ON blade_auth_browser_session (rtrim(family_id));
CREATE INDEX idx_session_owner ON blade_auth_browser_session (owner_tenant, user_id);
CREATE INDEX idx_session_expiry ON blade_auth_browser_session (absolute_expires_at);

CREATE TABLE blade_auth_session_consumed (
    session_id varchar(64) COLLATE blade_ci_ai NOT NULL,
    digest varchar(64) COLLATE blade_ci_ai NOT NULL,
    expires_at bigint NOT NULL,
    PRIMARY KEY(session_id, digest)
);
CREATE UNIQUE INDEX blade_auth_session_consumed_pkey_padspace ON blade_auth_session_consumed (rtrim(session_id), rtrim(digest));
CREATE INDEX idx_consumed_expiry ON blade_auth_session_consumed (expires_at);

CREATE TABLE blade_vpn_subscription (
    id bigint NOT NULL,
    source varchar(8) COLLATE "C" NOT NULL,
    request_id varchar(64) COLLATE "C" NOT NULL,
    order_id bigint NOT NULL DEFAULT 0,
    owner_user_id bigint NOT NULL,
    owner_dept_id bigint NOT NULL DEFAULT 0,
    version_id bigint NOT NULL,
    plan_id bigint NOT NULL DEFAULT 0,
    version_no integer NOT NULL DEFAULT 0,
    plan_name varchar(120) COLLATE blade_ci_ai NOT NULL DEFAULT '',
    duration_days integer NOT NULL DEFAULT 0,
    quota_bytes bigint NOT NULL DEFAULT 0,
    panel_id bigint NOT NULL DEFAULT 0,
    panel_key varchar(32) COLLATE "C" NOT NULL DEFAULT '',
    protocol varchar(12) COLLATE "C" NOT NULL DEFAULT '',
    creation_marker varchar(80) COLLATE "C" NOT NULL DEFAULT '',
    remote_created_at varchar(40) COLLATE "C" NOT NULL DEFAULT '',
    provisional_expiry bigint NOT NULL DEFAULT 0,
    starts_at bigint NOT NULL DEFAULT 0,
    expires_at bigint NOT NULL DEFAULT 0,
    failure_code varchar(40) COLLATE "C" NOT NULL DEFAULT '',
    holds_slot smallint NOT NULL DEFAULT 0,
    active_owner bigint GENERATED ALWAYS AS (CASE WHEN holds_slot = 1 AND is_deleted = 0 THEN owner_user_id ELSE NULL END) STORED,
    next_attempt timestamp(3) without time zone NULL,
    lease_token bigint NOT NULL DEFAULT 0,
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 1,
    is_deleted smallint NOT NULL DEFAULT 0,
    CONSTRAINT uk_vpn_sub_request UNIQUE (tenant_id,source,create_user,request_id),
    CONSTRAINT uk_vpn_sub_active_owner UNIQUE (tenant_id,active_owner),
    PRIMARY KEY (id),
    CONSTRAINT ck_vpn_sub_status CHECK (status BETWEEN 1 AND 6),
    CONSTRAINT ck_vpn_sub_source CHECK ((source = 'operator' AND order_id = 0 AND create_user > 0) OR (source = 'commerce' AND order_id > 0 AND create_user = 0)),
    CHECK (holds_slot BETWEEN -128 AND 127)
);
CREATE UNIQUE INDEX uk_vpn_sub_request_padspace ON blade_vpn_subscription (rtrim(tenant_id), rtrim(source), create_user, rtrim(request_id));
CREATE UNIQUE INDEX uk_vpn_sub_active_owner_padspace ON blade_vpn_subscription (rtrim(tenant_id), active_owner);
CREATE INDEX idx_vpn_sub_owner ON blade_vpn_subscription (tenant_id,owner_user_id,id);
CREATE INDEX idx_vpn_sub_due ON blade_vpn_subscription (next_attempt,id);
CREATE INDEX idx_vpn_sub_panel ON blade_vpn_subscription (panel_key,status);

CREATE TABLE blade_auth_client_operation (
    id bigint PRIMARY KEY,
    tenant_id varchar(12) COLLATE blade_ci_ai NOT NULL,
    operation_key varchar(80) COLLATE blade_ci_ai NOT NULL,
    record_id bigint NOT NULL,
    request_hash varchar(64) COLLATE blade_ci_ai NOT NULL,
    request_body text COLLATE blade_ci_ai NOT NULL,
    state varchar(20) COLLATE blade_ci_ai NOT NULL,
    actor_id bigint NOT NULL,
    CONSTRAINT uk_client_operation UNIQUE (tenant_id,operation_key)
);
CREATE UNIQUE INDEX uk_client_operation_padspace ON blade_auth_client_operation (rtrim(tenant_id), rtrim(operation_key));

CREATE TABLE blade_report_design_session (
    digest varchar(64) COLLATE blade_ci_ai PRIMARY KEY,
    tenant_id varchar(12) COLLATE blade_ci_ai NOT NULL,
    user_id bigint NOT NULL,
    report_id bigint NOT NULL,
    revision bigint NOT NULL,
    token_id varchar(255) COLLATE blade_ci_ai NOT NULL,
    expires_at bigint NOT NULL
);
CREATE UNIQUE INDEX blade_report_design_session_pkey_padspace ON blade_report_design_session (rtrim(digest));
CREATE INDEX idx_report_design_expiry ON blade_report_design_session (tenant_id,expires_at);
