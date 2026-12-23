-- Wave 1 (MSG-BE-03)：收件箱单调增量游标 sync_seq、用户通知水位线表与公告读扩散已读明细表。
-- 严格遵守数据库红线：0 外键、0 业务 CHECK、0 触发器/业务函数、0 GENERATED STORED 生成列。
-- 物理列序：id -> 核心业务字段 -> tenant_id -> 基础元数据。

-- 1. 收件箱增量同步单调序列。
CREATE SEQUENCE IF NOT EXISTS blade_desk_inbox_sync_seq;

-- 2. 扩展 blade_desk_inbox 增量同步游标列、存量回填与部分索引。
ALTER TABLE blade_desk_inbox
    ADD COLUMN IF NOT EXISTS sync_seq bigint NOT NULL DEFAULT 0;

UPDATE blade_desk_inbox
SET sync_seq = nextval('blade_desk_inbox_sync_seq')
WHERE sync_seq = 0;

CREATE INDEX IF NOT EXISTS ix_desk_inbox_sync
    ON blade_desk_inbox (tenant_id, recipient_user_id, sync_seq)
    WHERE is_deleted = 0;

-- 3. 新建用户通知水位线与免打扰设置表。
CREATE TABLE IF NOT EXISTS blade_notif_user_state (
    id bigint NOT NULL,
    user_id bigint NOT NULL,
    notice_read_watermark timestamp(3) without time zone NULL DEFAULT NULL,
    quiet_hours_enabled boolean NOT NULL DEFAULT false,
    quiet_start_min smallint NOT NULL DEFAULT 1320,
    quiet_end_min smallint NOT NULL DEFAULT 480,
    timezone varchar(64) COLLATE "C" NOT NULL DEFAULT 'Asia/Shanghai',
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 1,
    is_deleted smallint NOT NULL DEFAULT 0,
    CONSTRAINT pk_notif_user_state PRIMARY KEY (id)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_notif_user_state_tenant_user
    ON blade_notif_user_state (tenant_id, user_id)
    WHERE is_deleted = 0;

COMMENT ON TABLE blade_notif_user_state IS '用户通知水位线与免打扰设置表';

-- 4. 新建公告读扩散已读明细表。
CREATE TABLE IF NOT EXISTS blade_notice_read (
    id bigint NOT NULL,
    user_id bigint NOT NULL,
    notice_id bigint NOT NULL,
    read_time timestamp(3) without time zone NOT NULL,
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 1,
    is_deleted smallint NOT NULL DEFAULT 0,
    CONSTRAINT pk_notice_read PRIMARY KEY (id)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_notice_read_tenant_user_notice
    ON blade_notice_read (tenant_id, user_id, notice_id)
    WHERE is_deleted = 0;

CREATE INDEX IF NOT EXISTS ix_notice_read_notice
    ON blade_notice_read (tenant_id, notice_id)
    WHERE is_deleted = 0;

COMMENT ON TABLE blade_notice_read IS '公告读扩散用户已读明细表';

-- 5. 将 blade_notice.create_time 精度从 timestamp(0) 提升至 timestamp(3)，
--    与 blade_notif_user_state.notice_read_watermark 保持毫秒一致，消除四舍五入导致的漏读或吞公告。
ALTER TABLE blade_notice
    ALTER COLUMN create_time TYPE timestamp(3) without time zone;
