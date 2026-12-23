-- Wave 3 (MSG-BE-09)：通知摘要聚合桶表迁移（邮件与 Webhook Digest 聚合）。
-- 严格遵守数据库红线：0 外键、0 业务 CHECK、0 触发器/业务函数、0 GENERATED STORED 生成列。
-- 物理列序：id -> 核心业务字段 -> tenant_id -> 基础元数据。

CREATE TABLE IF NOT EXISTS blade_notif_digest_bucket (
    id bigint NOT NULL,
    bucket_key varchar(192) COLLATE "C" NOT NULL,
    channel varchar(24) COLLATE "C" NOT NULL,
    target_type varchar(24) COLLATE "C" NOT NULL DEFAULT 'USER',
    target_id bigint NOT NULL DEFAULT 0,
    event_code varchar(64) COLLATE "C" NOT NULL,
    digest_mode varchar(16) COLLATE "C" NOT NULL DEFAULT 'DIGEST_5M',
    window_end_at timestamp(3) without time zone NOT NULL,
    item_count integer NOT NULL DEFAULT 0,
    overflow_count integer NOT NULL DEFAULT 0,
    items_json text NOT NULL DEFAULT '[]',
    bucket_state varchar(16) COLLATE "C" NOT NULL DEFAULT 'COLLECTING',
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 1,
    is_deleted smallint NOT NULL DEFAULT 0,
    CONSTRAINT pk_notif_digest_bucket PRIMARY KEY (id)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_notif_digest_collecting
    ON blade_notif_digest_bucket (tenant_id, bucket_key)
    WHERE is_deleted = 0 AND bucket_state = 'COLLECTING';

CREATE INDEX IF NOT EXISTS ix_notif_digest_due
    ON blade_notif_digest_bucket (window_end_at, id)
    WHERE is_deleted = 0 AND bucket_state = 'COLLECTING';

COMMENT ON TABLE blade_notif_digest_bucket IS '邮件与 Webhook 通知摘要聚合桶表';
