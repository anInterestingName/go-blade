-- Commerce 充值优惠码与营销活动（REQ-2026-041）：
-- 1. 新增活动规则、发码批次、优惠码实例、使用与预占事实 4 张租户表（严格遵循 id → 核心业务字段 → tenant_id → 基础元数据列序）；
-- 2. 扩展 blade_commerce_recharge_order 并回填存量订单 original_amount_fen = amount_fen；
-- 3. 幂等写入管理菜单（1420）及 4 个精确权限动作（1421-1424）。

CREATE TABLE blade_commerce_promo_campaign (
    id bigint PRIMARY KEY CHECK (id > 0),
    scene varchar(16) COLLATE "C" NOT NULL DEFAULT 'RECHARGE' CHECK (scene IN ('RECHARGE')),
    name varchar(100) NOT NULL CHECK (btrim(name) <> ''),
    benefit_type varchar(24) COLLATE "C" NOT NULL
        CHECK (benefit_type IN ('CASH_OFF','CASH_DISCOUNT','BONUS_POINTS_FIXED','BONUS_POINTS_PCT')),
    apply_pricing_mode varchar(16) COLLATE "C" NOT NULL DEFAULT 'ALL'
        CHECK (apply_pricing_mode IN ('ALL','PACKAGE','CUSTOM')),
    discount_fen bigint NOT NULL DEFAULT 0 CHECK (discount_fen >= 0),
    discount_bps integer NOT NULL DEFAULT 0 CHECK (discount_bps >= 0 AND discount_bps <= 9999),
    max_discount_fen bigint NOT NULL DEFAULT 0 CHECK (max_discount_fen >= 0),
    bonus_points bigint NOT NULL DEFAULT 0 CHECK (bonus_points >= 0),
    bonus_bps integer NOT NULL DEFAULT 0 CHECK (bonus_bps >= 0 AND bonus_bps <= 100000),
    max_bonus_points bigint NOT NULL DEFAULT 0 CHECK (max_bonus_points >= 0),
    min_order_amount_fen bigint NOT NULL DEFAULT 0 CHECK (min_order_amount_fen >= 0),
    min_payable_fen bigint NOT NULL DEFAULT 100 CHECK (min_payable_fen >= 1 AND min_payable_fen <= 100000000),
    allow_stack_tier_bonus boolean NOT NULL DEFAULT true,
    allow_epay boolean NOT NULL DEFAULT true,
    total_quota integer NOT NULL DEFAULT 0 CHECK (total_quota >= 0),
    reserved_count integer NOT NULL DEFAULT 0 CHECK (reserved_count >= 0),
    used_count integer NOT NULL DEFAULT 0 CHECK (used_count >= 0),
    late_committed_count integer NOT NULL DEFAULT 0 CHECK (late_committed_count >= 0),
    per_user_limit integer NOT NULL DEFAULT 1 CHECK (per_user_limit >= 0),
    valid_from timestamp(3) without time zone NOT NULL,
    valid_to timestamp(3) without time zone NOT NULL,
    campaign_state varchar(16) COLLATE "C" NOT NULL DEFAULT 'DRAFT'
        CHECK (campaign_state IN ('DRAFT','ACTIVE','PAUSED','ENDED')),
    lock_version bigint NOT NULL DEFAULT 1 CHECK (lock_version > 0),
    tenant_id varchar(12) COLLATE "C" NOT NULL CHECK (tenant_id <> '' AND tenant_id = btrim(tenant_id)),
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 1 CHECK (status IN (1,2)),
    is_deleted smallint NOT NULL DEFAULT 0 CHECK (is_deleted IN (0,1)),
    UNIQUE (tenant_id, id),
    CONSTRAINT ck_c_promo_campaign_valid_window CHECK (valid_to > valid_from),
    CONSTRAINT ck_c_promo_campaign_benefit_params CHECK (
        (benefit_type = 'CASH_OFF'
            AND discount_fen > 0 AND discount_bps = 0 AND max_discount_fen = 0
            AND bonus_points = 0 AND bonus_bps = 0 AND max_bonus_points = 0)
        OR (benefit_type = 'CASH_DISCOUNT'
            AND discount_bps BETWEEN 1 AND 9999 AND max_discount_fen >= 0
            AND discount_fen = 0 AND bonus_points = 0 AND bonus_bps = 0 AND max_bonus_points = 0)
        OR (benefit_type = 'BONUS_POINTS_FIXED'
            AND bonus_points > 0 AND discount_fen = 0 AND discount_bps = 0 AND max_discount_fen = 0
            AND bonus_bps = 0 AND max_bonus_points = 0)
        OR (benefit_type = 'BONUS_POINTS_PCT'
            AND bonus_bps BETWEEN 1 AND 100000 AND max_bonus_points >= 0
            AND discount_fen = 0 AND discount_bps = 0 AND max_discount_fen = 0 AND bonus_points = 0)
    ),
    CONSTRAINT ck_c_promo_campaign_quota CHECK (
        total_quota = 0 OR reserved_count::bigint + used_count::bigint <= total_quota::bigint
    )
);
CREATE INDEX ix_c_promo_campaign_list
    ON blade_commerce_promo_campaign (tenant_id, is_deleted, campaign_state, valid_to DESC, id DESC);

CREATE TABLE blade_commerce_promo_batch (
    id bigint PRIMARY KEY CHECK (id > 0),
    campaign_id bigint NOT NULL,
    source_name varchar(100) NOT NULL CHECK (btrim(source_name) <> ''),
    create_mode varchar(16) COLLATE "C" NOT NULL CHECK (create_mode IN ('CUSTOM','GENERATED')),
    code_prefix varchar(16) COLLATE "C" NOT NULL DEFAULT ''
        CHECK (code_prefix = '' OR code_prefix ~ '^[A-Z0-9]{1,12}-?$'),
    code_count integer NOT NULL CHECK (code_count BETWEEN 1 AND 5000),
    request_id varchar(128) COLLATE "C" NOT NULL CHECK (request_id ~ '^[A-Za-z0-9_-]{16,128}$'),
    batch_state varchar(16) COLLATE "C" NOT NULL DEFAULT 'ACTIVE'
        CHECK (batch_state IN ('ACTIVE','REVOKED')),
    tenant_id varchar(12) COLLATE "C" NOT NULL CHECK (tenant_id <> '' AND tenant_id = btrim(tenant_id)),
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 1 CHECK (status IN (1,2)),
    is_deleted smallint NOT NULL DEFAULT 0 CHECK (is_deleted IN (0,1)),
    UNIQUE (tenant_id, id),
    UNIQUE (tenant_id, campaign_id, request_id),
    CONSTRAINT ck_c_promo_batch_custom_count CHECK (create_mode <> 'CUSTOM' OR code_count = 1),
    FOREIGN KEY (tenant_id, campaign_id) REFERENCES blade_commerce_promo_campaign (tenant_id, id)
);
CREATE INDEX ix_c_promo_batch_campaign
    ON blade_commerce_promo_batch (tenant_id, campaign_id, create_time DESC, id DESC);

CREATE TABLE blade_commerce_promo_code (
    id bigint PRIMARY KEY CHECK (id > 0),
    campaign_id bigint NOT NULL,
    batch_id bigint NOT NULL,
    normalized_code varchar(32) COLLATE "C" NOT NULL CHECK (normalized_code ~ '^[A-Z0-9]{4,32}$'),
    display_code varchar(40) COLLATE "C" NOT NULL CHECK (display_code <> '' AND display_code = btrim(display_code)),
    max_uses integer NOT NULL CHECK (max_uses >= 0),
    per_user_limit integer CHECK (per_user_limit IS NULL OR per_user_limit >= 0),
    reserved_count integer NOT NULL DEFAULT 0 CHECK (reserved_count >= 0),
    used_count integer NOT NULL DEFAULT 0 CHECK (used_count >= 0),
    late_committed_count integer NOT NULL DEFAULT 0 CHECK (late_committed_count >= 0),
    expires_at timestamp(3) without time zone,
    code_state varchar(16) COLLATE "C" NOT NULL DEFAULT 'ACTIVE'
        CHECK (code_state IN ('ACTIVE','REVOKED')),
    tenant_id varchar(12) COLLATE "C" NOT NULL CHECK (tenant_id <> '' AND tenant_id = btrim(tenant_id)),
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 1 CHECK (status IN (1,2)),
    is_deleted smallint NOT NULL DEFAULT 0 CHECK (is_deleted IN (0,1)),
    UNIQUE (tenant_id, id),
    UNIQUE (tenant_id, normalized_code),
    CONSTRAINT ck_c_promo_code_quota CHECK (
        max_uses = 0 OR reserved_count::bigint + used_count::bigint <= max_uses::bigint
    ),
    FOREIGN KEY (tenant_id, campaign_id) REFERENCES blade_commerce_promo_campaign (tenant_id, id),
    FOREIGN KEY (tenant_id, batch_id) REFERENCES blade_commerce_promo_batch (tenant_id, id)
);
CREATE INDEX ix_c_promo_code_campaign
    ON blade_commerce_promo_code (tenant_id, campaign_id, code_state, id DESC);
CREATE INDEX ix_c_promo_code_batch
    ON blade_commerce_promo_code (tenant_id, batch_id, id DESC);

CREATE TABLE blade_commerce_promo_usage (
    id bigint PRIMARY KEY CHECK (id > 0),
    scene varchar(16) COLLATE "C" NOT NULL DEFAULT 'RECHARGE' CHECK (scene IN ('RECHARGE')),
    campaign_id bigint NOT NULL,
    batch_id bigint NOT NULL,
    code_id bigint NOT NULL,
    user_id bigint NOT NULL CHECK (user_id > 0),
    biz_ref_type varchar(24) COLLATE "C" NOT NULL DEFAULT 'RECHARGE_ORDER'
        CHECK (biz_ref_type IN ('RECHARGE_ORDER')),
    biz_ref_id bigint NOT NULL CHECK (biz_ref_id > 0),
    state varchar(16) COLLATE "C" NOT NULL DEFAULT 'RESERVED'
        CHECK (state IN ('RESERVED','COMMITTED','RELEASED','LATE_COMMITTED')),
    original_amount_fen bigint NOT NULL CHECK (original_amount_fen > 0),
    discount_amount_fen bigint NOT NULL DEFAULT 0 CHECK (discount_amount_fen >= 0),
    payable_amount_fen bigint NOT NULL CHECK (payable_amount_fen > 0),
    promo_bonus_points bigint NOT NULL DEFAULT 0 CHECK (promo_bonus_points >= 0),
    benefit_snapshot_json text NOT NULL DEFAULT '{}',
    release_reason varchar(64) COLLATE "C" NOT NULL DEFAULT '' CHECK (release_reason = btrim(release_reason)),
    reserved_at timestamp(3) without time zone NOT NULL,
    committed_at timestamp(3) without time zone,
    released_at timestamp(3) without time zone,
    tenant_id varchar(12) COLLATE "C" NOT NULL CHECK (tenant_id <> '' AND tenant_id = btrim(tenant_id)),
    create_time timestamp(3) without time zone NOT NULL,
    update_time timestamp(3) without time zone NOT NULL,
    UNIQUE (tenant_id, id),
    UNIQUE (tenant_id, biz_ref_type, biz_ref_id),
    CONSTRAINT ck_c_promo_usage_amount_identity CHECK (original_amount_fen = payable_amount_fen + discount_amount_fen),
    CONSTRAINT ck_c_promo_usage_committed_time CHECK (
        (state IN ('COMMITTED','LATE_COMMITTED')) = (committed_at IS NOT NULL)
    ),
    CONSTRAINT ck_c_promo_usage_released_time CHECK (
        (state IN ('RELEASED','LATE_COMMITTED')) = (released_at IS NOT NULL)
    ),
    FOREIGN KEY (tenant_id, campaign_id) REFERENCES blade_commerce_promo_campaign (tenant_id, id),
    FOREIGN KEY (tenant_id, batch_id) REFERENCES blade_commerce_promo_batch (tenant_id, id),
    FOREIGN KEY (tenant_id, code_id) REFERENCES blade_commerce_promo_code (tenant_id, id)
);
CREATE UNIQUE INDEX uk_c_promo_usage_active_reserve
    ON blade_commerce_promo_usage (tenant_id, user_id, scene)
    WHERE state = 'RESERVED';
CREATE INDEX ix_c_promo_usage_user_campaign
    ON blade_commerce_promo_usage (tenant_id, campaign_id, user_id, state);
CREATE INDEX ix_c_promo_usage_code_user
    ON blade_commerce_promo_usage (tenant_id, code_id, user_id, state);
CREATE INDEX ix_c_promo_usage_list
    ON blade_commerce_promo_usage (tenant_id, campaign_id, state, reserved_at DESC, id DESC);

-- 扩展充值订单表：先加临时可空 original_amount_fen，回填历史订单后再收紧 NOT NULL 与资金/加赠恒等式约束。
ALTER TABLE blade_commerce_recharge_order
    ADD COLUMN original_amount_fen bigint,
    ADD COLUMN discount_amount_fen bigint NOT NULL DEFAULT 0,
    ADD COLUMN promo_bonus_points bigint NOT NULL DEFAULT 0,
    ADD COLUMN promo_usage_id bigint,
    ADD COLUMN promo_code_snapshot varchar(40) COLLATE "C" NOT NULL DEFAULT '';

UPDATE blade_commerce_recharge_order
SET original_amount_fen = amount_fen
WHERE original_amount_fen IS NULL;

ALTER TABLE blade_commerce_recharge_order
    ALTER COLUMN original_amount_fen SET NOT NULL,
    DROP CONSTRAINT blade_commerce_recharge_order_bonus_points_check,
    ADD CONSTRAINT blade_commerce_recharge_order_original_amount_check CHECK (original_amount_fen > 0),
    ADD CONSTRAINT blade_commerce_recharge_order_discount_amount_check CHECK (discount_amount_fen >= 0),
    ADD CONSTRAINT blade_commerce_recharge_order_amount_identity_check CHECK (
        original_amount_fen = amount_fen + discount_amount_fen
    ),
    ADD CONSTRAINT blade_commerce_recharge_order_promo_bonus_points_check CHECK (promo_bonus_points >= 0),
    ADD CONSTRAINT blade_commerce_recharge_order_bonus_points_check CHECK (
        bonus_points >= 0 AND bonus_points + promo_bonus_points < points
    ),
    ADD CONSTRAINT blade_commerce_recharge_order_promo_snapshot_check CHECK (
        promo_code_snapshot = btrim(promo_code_snapshot)
        AND ((promo_usage_id IS NULL) = (promo_code_snapshot = ''))
    ),
    ADD CONSTRAINT uq_c_recharge_order_promo_usage UNIQUE (tenant_id, promo_usage_id),
    ADD CONSTRAINT fk_c_recharge_order_promo_usage FOREIGN KEY (tenant_id, promo_usage_id)
        REFERENCES blade_commerce_promo_usage (tenant_id, id);

-- 幂等写入充值优惠码管理菜单（1420）及 4 个精确权限动作（1421-1424），不自动修改现有角色授权。
INSERT INTO blade_menu (id, parent_id, code, name, path, component, icon, sort, category, action, status, is_deleted) VALUES
    (1123598815738681420, 1123598815738681000, 'promoCodes', '充值优惠码', '/commerce/promo-codes', 'views/commerce/promo-codes', 'el-icon-Ticket', 8, 1, '', 1, 0),
    (1123598815738681421, 1123598815738681420, 'commerce_promo_view', '查看充值优惠活动', '', '', '', 1, 2, 'commerce:promo:view', 1, 0),
    (1123598815738681422, 1123598815738681420, 'commerce_promo_edit', '维护充值优惠活动', '', '', '', 2, 2, 'commerce:promo:edit', 1, 0),
    (1123598815738681423, 1123598815738681420, 'commerce_promo_code_generate', '生成与作废优惠码', '', '', '', 3, 2, 'commerce:promo:code:generate', 1, 0),
    (1123598815738681424, 1123598815738681420, 'commerce_promo_code_export', '导出优惠码', '', '', '', 4, 2, 'commerce:promo:code:export', 1, 0)
ON CONFLICT (id) DO NOTHING;
