-- Wave 2 (MSG-BE-04)：统一通知触达中台核心表迁移（幂等事件记录、多渠道模板覆写、全渠道投递审计）。
-- 严格遵守数据库红线：0 外键、0 业务 CHECK、0 触发器/业务函数、0 GENERATED STORED 生成列。
-- 物理列序：id -> 核心业务字段 -> tenant_id -> 基础元数据。

-- 1. 扩展 blade_desk_inbox 元数据列。
ALTER TABLE blade_desk_inbox
    ADD COLUMN IF NOT EXISTS event_code varchar(64) COLLATE "C" NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS priority varchar(8) COLLATE "C" NOT NULL DEFAULT 'P1',
    ADD COLUMN IF NOT EXISTS group_key varchar(128) COLLATE "C" NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS metadata_json text NOT NULL DEFAULT '{}';

-- 2. 扩展 blade_desk_notification_preference 邮件聚合模式列。
ALTER TABLE blade_desk_notification_preference
    ADD COLUMN IF NOT EXISTS email_digest_mode varchar(16) COLLATE "C" NOT NULL DEFAULT 'IMMEDIATE';

-- 3. 新建通知事件接入幂等记录表。
CREATE TABLE IF NOT EXISTS blade_notif_event_record (
    id bigint NOT NULL,
    idempotency_key varchar(128) COLLATE "C" NOT NULL,
    event_code varchar(64) COLLATE "C" NOT NULL,
    source_service varchar(64) COLLATE "C" NOT NULL DEFAULT '',
    biz_type varchar(64) COLLATE "C" NOT NULL DEFAULT '',
    biz_id bigint NOT NULL DEFAULT 0,
    priority varchar(8) COLLATE "C" NOT NULL DEFAULT 'P1',
    audience_json text NOT NULL DEFAULT '{}',
    vars_json text NOT NULL DEFAULT '{}',
    locale_hint varchar(16) COLLATE "C" NOT NULL DEFAULT '',
    dispatch_state varchar(24) COLLATE "C" NOT NULL DEFAULT 'ACCEPTED',
    resolved_recipient_count integer NOT NULL DEFAULT 0,
    error_summary varchar(500) NOT NULL DEFAULT '',
    trace_id varchar(64) COLLATE "C" NOT NULL DEFAULT '',
    payload_digest varchar(64) COLLATE "C" NOT NULL DEFAULT '',
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 1,
    is_deleted smallint NOT NULL DEFAULT 0,
    CONSTRAINT pk_notif_event_record PRIMARY KEY (id)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_notif_event_idempotency
    ON blade_notif_event_record (tenant_id, idempotency_key)
    WHERE is_deleted = 0;

CREATE INDEX IF NOT EXISTS ix_notif_event_list
    ON blade_notif_event_record (tenant_id, create_time DESC, id DESC)
    WHERE is_deleted = 0;

COMMENT ON TABLE blade_notif_event_record IS '统一通知事件接入幂等记录表';

-- 4. 新建统一多渠道通知模板覆写表。
CREATE TABLE IF NOT EXISTS blade_notif_template (
    id bigint NOT NULL,
    event_code varchar(64) COLLATE "C" NOT NULL,
    channel varchar(24) COLLATE "C" NOT NULL,
    locale varchar(16) COLLATE "C" NOT NULL,
    title_tpl varchar(255) NOT NULL DEFAULT '',
    body_tpl text NOT NULL DEFAULT '',
    action_url_tpl varchar(256) COLLATE "C" NOT NULL DEFAULT '',
    format varchar(16) COLLATE "C" NOT NULL DEFAULT 'TEXT',
    lock_version bigint NOT NULL DEFAULT 1,
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 1,
    is_deleted smallint NOT NULL DEFAULT 0,
    CONSTRAINT pk_notif_template PRIMARY KEY (id)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_notif_template_key
    ON blade_notif_template (tenant_id, event_code, channel, locale)
    WHERE is_deleted = 0;

COMMENT ON TABLE blade_notif_template IS '统一多渠道通知模板租户覆写表';

-- 5. 新建全渠道脱敏投递审计与死信重放表。
CREATE TABLE IF NOT EXISTS blade_notif_delivery (
    id bigint NOT NULL,
    event_record_id bigint NOT NULL,
    event_code varchar(64) COLLATE "C" NOT NULL,
    channel varchar(24) COLLATE "C" NOT NULL,
    target_type varchar(24) COLLATE "C" NOT NULL DEFAULT 'USER',
    target_id bigint NOT NULL DEFAULT 0,
    target_masked varchar(128) NOT NULL DEFAULT '',
    delivery_status varchar(24) COLLATE "C" NOT NULL DEFAULT 'PENDING',
    suppress_reason varchar(48) COLLATE "C" NOT NULL DEFAULT '',
    retry_count integer NOT NULL DEFAULT 0,
    error_code varchar(64) COLLATE "C" NOT NULL DEFAULT '',
    error_message varchar(500) NOT NULL DEFAULT '',
    provider_receipt varchar(128) COLLATE "C" NOT NULL DEFAULT '',
    latency_ms integer NOT NULL DEFAULT 0,
    trace_id varchar(64) COLLATE "C" NOT NULL DEFAULT '',
    last_attempt_at timestamp(3) without time zone NULL DEFAULT NULL,
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 1,
    is_deleted smallint NOT NULL DEFAULT 0,
    CONSTRAINT pk_notif_delivery PRIMARY KEY (id)
);

CREATE INDEX IF NOT EXISTS ix_notif_delivery_list
    ON blade_notif_delivery (tenant_id, delivery_status, channel, create_time DESC, id DESC)
    WHERE is_deleted = 0;

CREATE INDEX IF NOT EXISTS ix_notif_delivery_cleanup
    ON blade_notif_delivery (create_time, id)
    WHERE is_deleted = 0 AND delivery_status IN ('SENT', 'SUPPRESSED');

COMMENT ON TABLE blade_notif_delivery IS '全渠道脱敏通知投递审计与死信重放表';
