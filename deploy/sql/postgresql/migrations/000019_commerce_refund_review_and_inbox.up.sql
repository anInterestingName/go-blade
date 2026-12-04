-- Phase 1：服务商退款策略、买家充值退款审核状态机、商品不可退与消费留痕、工作台个人定向收件箱与订阅偏好。

-- 1. 工作台个人定向通知收件箱（严格遵循 id -> 核心业务字段 -> tenant_id -> 基础元数据物理列序）。
CREATE TABLE blade_desk_inbox (
    id bigint NOT NULL,
    recipient_user_id bigint NOT NULL,
    event_type varchar(48) COLLATE "C" NOT NULL,
    biz_type varchar(32) COLLATE "C" NOT NULL,
    biz_id bigint NOT NULL,
    title varchar(200) NOT NULL,
    summary varchar(500) NOT NULL DEFAULT '',
    action_url varchar(256) COLLATE "C" NOT NULL DEFAULT '',
    action_status varchar(16) COLLATE "C" NOT NULL DEFAULT 'OPEN',
    handled_by bigint NULL DEFAULT NULL,
    handled_by_name varchar(100) NOT NULL DEFAULT '',
    handled_at timestamp(3) without time zone NULL DEFAULT NULL,
    handle_result varchar(32) COLLATE "C" NOT NULL DEFAULT '',
    is_read boolean NOT NULL DEFAULT false,
    read_time timestamp(3) without time zone NULL DEFAULT NULL,
    channel_mask smallint NOT NULL DEFAULT 1,
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 1,
    is_deleted smallint NOT NULL DEFAULT 0,
    CONSTRAINT pk_desk_inbox PRIMARY KEY (id),
    CONSTRAINT ck_desk_inbox_id CHECK (id > 0),
    CONSTRAINT uq_desk_inbox_idempotent UNIQUE (tenant_id, recipient_user_id, event_type, biz_type, biz_id),
    CONSTRAINT ck_desk_inbox_tenant CHECK (tenant_id <> '' AND tenant_id = btrim(tenant_id)),
    CONSTRAINT ck_desk_inbox_recipient CHECK (recipient_user_id > 0 AND biz_id > 0),
    CONSTRAINT ck_desk_inbox_event CHECK (event_type IN ('PAYMENT_REFUND_PENDING', 'PAYMENT_REFUND_RESULT')),
    CONSTRAINT ck_desk_inbox_action_status CHECK (action_status IN ('OPEN', 'HANDLED', 'INFO')),
    CONSTRAINT ck_desk_inbox_read CHECK (is_read = (read_time IS NOT NULL)),
    CONSTRAINT ck_desk_inbox_handled CHECK ((action_status = 'HANDLED') = (handled_at IS NOT NULL)),
    CONSTRAINT ck_desk_inbox_meta CHECK (status = 1 AND is_deleted IN (0, 1) AND channel_mask >= 1)
);
CREATE INDEX ix_desk_inbox_recipient_list ON blade_desk_inbox (tenant_id, recipient_user_id, is_deleted, create_time DESC, id DESC);
CREATE INDEX ix_desk_inbox_unread ON blade_desk_inbox (tenant_id, recipient_user_id, action_status) WHERE is_deleted = 0 AND is_read = false;
CREATE INDEX ix_desk_inbox_open_biz ON blade_desk_inbox (tenant_id, biz_type, biz_id) WHERE is_deleted = 0 AND action_status = 'OPEN';
COMMENT ON TABLE blade_desk_inbox IS '工作台个人定向通知收件箱';

-- 2. 工作台个人通知订阅偏好。
CREATE TABLE blade_desk_notification_preference (
    id bigint NOT NULL,
    user_id bigint NOT NULL,
    event_type varchar(48) COLLATE "C" NOT NULL,
    inbox_enabled boolean NOT NULL DEFAULT true,
    email_enabled boolean NOT NULL DEFAULT false,
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 1,
    is_deleted smallint NOT NULL DEFAULT 0,
    CONSTRAINT pk_desk_notif_pref PRIMARY KEY (id),
    CONSTRAINT ck_desk_notif_pref_id CHECK (id > 0),
    CONSTRAINT uq_desk_notif_pref_user_event UNIQUE (tenant_id, user_id, event_type),
    CONSTRAINT ck_desk_notif_pref_user CHECK (user_id > 0 AND tenant_id <> '' AND tenant_id = btrim(tenant_id)),
    CONSTRAINT ck_desk_notif_pref_event CHECK (event_type IN ('PAYMENT_REFUND_PENDING', 'PAYMENT_REFUND_RESULT')),
    CONSTRAINT ck_desk_notif_pref_meta CHECK (status = 1 AND is_deleted = 0)
);
COMMENT ON TABLE blade_desk_notification_preference IS '工作台个人通知订阅偏好';

-- 3. 扩展支付商户表：新增实例级退款开关与渠道联动约束。
ALTER TABLE blade_commerce_payment_merchant
    ADD COLUMN allow_refund boolean NOT NULL DEFAULT false,
    ADD COLUMN allow_user_refund boolean NOT NULL DEFAULT false,
    ADD CONSTRAINT ck_c_payment_merchant_refund_policy CHECK (
        (channel <> 'EPAY' OR (NOT allow_refund AND NOT allow_user_refund))
        AND (NOT allow_user_refund OR allow_refund)
    );

-- 4. 扩展充值退款表：新增审核元数据并回填存量 hold_mode，随后切换显式命名状态机约束与索引。
ALTER TABLE blade_commerce_payment_refund
    ADD COLUMN initiator_type varchar(16) COLLATE "C" NOT NULL DEFAULT 'ADMIN',
    ADD COLUMN hold_mode varchar(16) COLLATE "C" NOT NULL DEFAULT 'NONE',
    ADD COLUMN revision bigint NOT NULL DEFAULT 1,
    ADD COLUMN reviewed_by bigint NULL DEFAULT NULL,
    ADD COLUMN reviewed_at timestamp(3) without time zone NULL DEFAULT NULL,
    ADD COLUMN review_note varchar(500) NOT NULL DEFAULT '',
    ADD COLUMN cancelled_at timestamp(3) without time zone NULL DEFAULT NULL;

UPDATE blade_commerce_payment_refund AS f
SET hold_mode = CASE
    WHEN f.hold_entry_id IS NOT NULL THEN 'POINTS'
    WHEN EXISTS (
        SELECT 1
        FROM blade_commerce_payment_order AS p
        JOIN blade_commerce_recharge_order AS r
          ON r.tenant_id = p.tenant_id AND r.id = p.recharge_id
        WHERE p.tenant_id = f.tenant_id
          AND p.id = f.payment_id
          AND r.credit_state IN ('REFUND_HELD', 'CANCELLED')
    ) THEN 'CREDIT_PAUSE'
    ELSE 'NONE'
END;

DO $$
DECLARE r RECORD;
BEGIN
    FOR r IN
        SELECT conname
        FROM pg_constraint
        WHERE conrelid = 'blade_commerce_payment_refund'::regclass
          AND contype = 'c'
          AND (
              pg_get_constraintdef(oid) LIKE '%NEEDS_REVIEW%'
              OR pg_get_constraintdef(oid) LIKE '%RESTORE_PENDING%'
              OR pg_get_constraintdef(oid) LIKE '%release_entry_id%'
              OR pg_get_constraintdef(oid) LIKE '%refunded_at%'
          )
    LOOP
        EXECUTE format('ALTER TABLE blade_commerce_payment_refund DROP CONSTRAINT %I', r.conname);
    END LOOP;
END $$;

ALTER TABLE blade_commerce_payment_refund
    ADD CONSTRAINT ck_c_payment_refund_state CHECK (
        state IN ('PENDING_REVIEW', 'REJECTED', 'CANCELLED', 'NEEDS_REVIEW', 'PENDING', 'UNKNOWN', 'RESTORE_PENDING', 'SUCCEEDED', 'FAILED')
    ),
    ADD CONSTRAINT ck_c_payment_refund_initiator CHECK (initiator_type IN ('ADMIN', 'USER')),
    ADD CONSTRAINT ck_c_payment_refund_hold_mode CHECK (hold_mode IN ('NONE', 'POINTS', 'CREDIT_PAUSE')),
    ADD CONSTRAINT ck_c_payment_refund_revision CHECK (revision > 0),
    ADD CONSTRAINT ck_c_payment_refund_hold_consistency CHECK ((hold_mode = 'POINTS') = (hold_entry_id IS NOT NULL)),
    ADD CONSTRAINT ck_c_payment_refund_succeeded CHECK ((state = 'SUCCEEDED') = (refunded_at IS NOT NULL)),
    ADD CONSTRAINT ck_c_payment_refund_release CHECK ((state IN ('FAILED', 'REJECTED', 'CANCELLED') AND hold_entry_id IS NOT NULL) = (release_entry_id IS NOT NULL)),
    ADD CONSTRAINT ck_c_payment_refund_restore CHECK (state <> 'RESTORE_PENDING' OR hold_entry_id IS NOT NULL),
    ADD CONSTRAINT ck_c_payment_refund_needs_review CHECK (state <> 'NEEDS_REVIEW' OR (hold_entry_id IS NULL AND initiator_type = 'ADMIN')),
    ADD CONSTRAINT ck_c_payment_refund_cancel CHECK ((state = 'CANCELLED') = (cancelled_at IS NOT NULL)),
    ADD CONSTRAINT ck_c_payment_refund_review CHECK ((state <> 'REJECTED') OR (reviewed_at IS NOT NULL AND reviewed_by IS NOT NULL AND btrim(review_note) <> ''));

DROP INDEX uq_c_payment_refund_active;
CREATE UNIQUE INDEX uq_c_payment_refund_active
    ON blade_commerce_payment_refund (tenant_id, payment_id)
    WHERE state NOT IN ('FAILED', 'REJECTED', 'CANCELLED');
CREATE INDEX ix_c_payment_refund_review
    ON blade_commerce_payment_refund (tenant_id, state, create_time DESC, id DESC)
    WHERE state = 'PENDING_REVIEW';

-- 5. 扩展商品、订单项、交付与权益表（可退标识与消费留痕）。
ALTER TABLE blade_commerce_product
    ADD COLUMN refundable boolean NOT NULL DEFAULT false;

ALTER TABLE blade_commerce_order_item
    ADD COLUMN refundable boolean NOT NULL DEFAULT false;

ALTER TABLE blade_commerce_delivery
    ADD COLUMN first_viewed_at timestamp(3) without time zone NULL DEFAULT NULL,
    ADD CONSTRAINT ck_c_delivery_first_viewed CHECK (delivery_type = 'CARD' OR first_viewed_at IS NULL);

ALTER TABLE blade_commerce_entitlement
    ADD COLUMN first_downloaded_at timestamp(3) without time zone NULL DEFAULT NULL,
    ADD COLUMN download_count integer NOT NULL DEFAULT 0,
    ADD CONSTRAINT ck_c_entitlement_download CHECK (download_count >= 0 AND (download_count = 0) = (first_downloaded_at IS NULL));
