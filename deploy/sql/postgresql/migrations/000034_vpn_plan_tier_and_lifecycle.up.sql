-- 000034_vpn_plan_tier_and_lifecycle.up.sql
-- VPN 套餐等级与订阅生命周期（升级折抵、预约降级、取消、流量重置）及商城升级报价基线迁移。
-- 严守架构红线：0 外键、0 业务 CHECK、0 触发器、0 生成列。

-- 1. 收回 vpn:account:bind 角色授权（保留 blade_menu 与后端代码兼容性）
DELETE FROM blade_role_menu
WHERE menu_id IN (
    SELECT id
    FROM blade_menu
    WHERE id = 1123598815738681304
       OR code = 'vpn_account_bind'
);

-- 2. blade_vpn_plan 与 blade_vpn_plan_version 新增 tier 字段及部分索引
ALTER TABLE blade_vpn_plan
    ADD COLUMN IF NOT EXISTS tier integer NOT NULL DEFAULT 0;

ALTER TABLE blade_vpn_plan_version
    ADD COLUMN IF NOT EXISTS tier integer NOT NULL DEFAULT 0;

CREATE INDEX IF NOT EXISTS idx_vpn_plan_tier
    ON blade_vpn_plan (tenant_id, tier, id)
    WHERE is_deleted = 0;

-- 3. blade_vpn_subscription 新增套餐等级、变更类型、源/替代订阅关联与取消/重置状态字段
ALTER TABLE blade_vpn_subscription
    ADD COLUMN IF NOT EXISTS plan_tier integer NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS change_type varchar(16) COLLATE "C" NOT NULL DEFAULT 'activate',
    ADD COLUMN IF NOT EXISTS source_subscription_id bigint NULL DEFAULT NULL,
    ADD COLUMN IF NOT EXISTS superseded_by_id bigint NULL DEFAULT NULL,
    ADD COLUMN IF NOT EXISTS superseded_at bigint NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS cancel_state smallint NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS cancelled_at bigint NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS cancel_reason varchar(64) COLLATE "C" NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS reset_state smallint NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS reset_pre_offset bigint NOT NULL DEFAULT 0;

UPDATE blade_vpn_subscription
SET change_type = 'renew'
WHERE renewal_subscription_id IS NOT NULL
  AND change_type = 'activate';

CREATE INDEX IF NOT EXISTS idx_vpn_sub_source_change
    ON blade_vpn_subscription (tenant_id, source_subscription_id, change_type, id)
    WHERE is_deleted = 0 AND source_subscription_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_vpn_sub_pending_downgrade
    ON blade_vpn_subscription (tenant_id, owner_user_id, starts_at, id)
    WHERE is_deleted = 0 AND change_type = 'downgrade' AND cancel_state = 0;

CREATE INDEX IF NOT EXISTS idx_vpn_sub_cancel_state
    ON blade_vpn_subscription (tenant_id, cancel_state, id)
    WHERE is_deleted = 0 AND cancel_state > 0;

-- 4. blade_commerce_order 新增原价、升级折抵、源订单/订阅、折抵锁与 VPN 变更动作字段
ALTER TABLE blade_commerce_order
    ADD COLUMN IF NOT EXISTS original_points bigint NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS credit_points bigint NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS credit_source_order_id bigint NULL DEFAULT NULL,
    ADD COLUMN IF NOT EXISTS credit_source_subscription_id bigint NULL DEFAULT NULL,
    ADD COLUMN IF NOT EXISTS credit_detail_json text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS upgrade_credit_locked boolean NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS vpn_change_action varchar(16) COLLATE "C" NOT NULL DEFAULT '';

UPDATE blade_commerce_order
SET original_points = total_points
WHERE original_points = 0
  AND total_points > 0;

CREATE INDEX IF NOT EXISTS ix_c_order_credit_source
    ON blade_commerce_order (tenant_id, credit_source_order_id, id)
    WHERE is_deleted = 0 AND credit_source_order_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS ix_c_order_credit_sub
    ON blade_commerce_order (tenant_id, credit_source_subscription_id, id)
    WHERE is_deleted = 0 AND credit_source_subscription_id IS NOT NULL;

-- 5. blade_commerce_direct_purchase 新增原价、升级折抵、报价到期时间与 VPN 变更动作字段
ALTER TABLE blade_commerce_direct_purchase
    ADD COLUMN IF NOT EXISTS original_points bigint NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS credit_points bigint NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS credit_source_order_id bigint NULL DEFAULT NULL,
    ADD COLUMN IF NOT EXISTS credit_source_subscription_id bigint NULL DEFAULT NULL,
    ADD COLUMN IF NOT EXISTS credit_detail_json text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS quote_expires_at timestamp(3) without time zone NULL DEFAULT NULL,
    ADD COLUMN IF NOT EXISTS vpn_change_action varchar(16) COLLATE "C" NOT NULL DEFAULT '';

UPDATE blade_commerce_direct_purchase
SET original_points = total_points
WHERE original_points = 0
  AND total_points > 0;

-- 6. blade_commerce_settlement 支持 0 元全额折抵（允许 asset_entry_id 为 NULL，改建部分唯一索引）
ALTER TABLE blade_commerce_settlement DROP CONSTRAINT IF EXISTS uq_c_settlement_entry;
DROP INDEX IF EXISTS uq_c_settlement_entry_padspace;
ALTER TABLE blade_commerce_settlement ALTER COLUMN asset_entry_id DROP NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS uq_c_settlement_entry_active
    ON blade_commerce_settlement (rtrim(tenant_id), asset_entry_id)
    WHERE asset_entry_id IS NOT NULL;

-- 7. 新建商城升级折抵报价单表（物理列序：id -> 核心业务字段 -> tenant_id -> 基础元数据）
CREATE TABLE IF NOT EXISTS blade_commerce_upgrade_quote (
    id bigint PRIMARY KEY,
    quote_token varchar(64) COLLATE "C" NOT NULL,
    buyer_id bigint NOT NULL,
    product_id bigint NOT NULL,
    sku_id bigint NOT NULL,
    sale_revision bigint NOT NULL,
    version_id varchar(128) COLLATE "C" NOT NULL,
    source_subscription_id bigint NOT NULL,
    source_order_id bigint NOT NULL DEFAULT 0,
    source_tier integer NOT NULL,
    target_tier integer NOT NULL,
    source_starts_at bigint NOT NULL,
    source_expires_at bigint NOT NULL,
    source_quota_bytes bigint NOT NULL,
    source_used_bytes bigint NOT NULL,
    original_points bigint NOT NULL,
    credit_points bigint NOT NULL,
    payable_points bigint NOT NULL,
    detail_json text NOT NULL DEFAULT '',
    quoted_at timestamp(3) without time zone NOT NULL,
    expires_at timestamp(3) without time zone NOT NULL,
    consumed_order_id bigint NULL DEFAULT NULL,
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 1,
    is_deleted smallint NOT NULL DEFAULT 0
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_c_upgrade_quote_token
    ON blade_commerce_upgrade_quote (tenant_id, quote_token);

CREATE INDEX IF NOT EXISTS ix_c_upgrade_quote_buyer
    ON blade_commerce_upgrade_quote (tenant_id, buyer_id, expires_at DESC)
    WHERE is_deleted = 0;

CREATE INDEX IF NOT EXISTS ix_c_upgrade_quote_expired_cleanup
    ON blade_commerce_upgrade_quote (tenant_id, expires_at, id)
    WHERE consumed_order_id IS NULL;

COMMENT ON TABLE blade_commerce_upgrade_quote IS 'VPN 套餐升级折抵报价单';
