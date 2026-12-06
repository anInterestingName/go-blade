-- 000026_commerce_direct_pay.up.sql
-- 商城商品在线直付意图快照、订单支付构成显式化、收款场景隔离与余额心智默认菜单同步。
-- 严守架构红线：0 外键、0 业务 CHECK、0 触发器、0 生成列。

-- 1. 新增直付意图快照表（物理列序：id -> 核心业务字段 -> tenant_id -> 基础元数据）
CREATE TABLE blade_commerce_direct_purchase (
    id bigint PRIMARY KEY,
    recharge_id bigint NOT NULL,
    buyer_id bigint NOT NULL,
    buyer_dept_id bigint NOT NULL DEFAULT 0,
    product_id bigint NOT NULL,
    sku_id bigint NOT NULL,
    sale_revision bigint NOT NULL,
    delivery_type varchar(8) COLLATE "C" NOT NULL,
    product_name varchar(200) NOT NULL,
    sku_name varchar(200) NOT NULL,
    quantity integer NOT NULL,
    unit_points bigint NOT NULL,
    total_points bigint NOT NULL,
    use_balance boolean NOT NULL DEFAULT false,
    expected_balance_points bigint NOT NULL DEFAULT 0,
    cash_points bigint NOT NULL,
    cash_amount_fen bigint NOT NULL,
    cash_method varchar(16) COLLATE "C" NOT NULL,
    vpn_confirmation varchar(128) COLLATE "C" NOT NULL DEFAULT '',
    intent_state varchar(24) COLLATE "C" NOT NULL DEFAULT 'UNPAID',
    order_id bigint NULL DEFAULT NULL,
    fallback_reason varchar(64) COLLATE "C" NOT NULL DEFAULT '',
    fulfill_attempts integer NOT NULL DEFAULT 0,
    fulfilled_at timestamp(3) without time zone NULL DEFAULT NULL,
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 1,
    is_deleted smallint NOT NULL DEFAULT 0
);

CREATE UNIQUE INDEX uq_c_direct_purchase_recharge
    ON blade_commerce_direct_purchase (tenant_id, recharge_id);
CREATE UNIQUE INDEX uk_c_direct_purchase_order
    ON blade_commerce_direct_purchase (tenant_id, order_id)
    WHERE order_id IS NOT NULL;
CREATE INDEX ix_c_direct_purchase_buyer
    ON blade_commerce_direct_purchase (tenant_id, buyer_id, create_time DESC, id DESC)
    WHERE is_deleted = 0;
CREATE INDEX ix_c_direct_purchase_state
    ON blade_commerce_direct_purchase (tenant_id, intent_state, create_time DESC, id DESC)
    WHERE is_deleted = 0;

COMMENT ON TABLE blade_commerce_direct_purchase IS '商城商品在线直付与组合支付意图快照';

-- 2. 扩展商品订单付款方式与金额构成
ALTER TABLE blade_commerce_order
    ADD COLUMN balance_points bigint NOT NULL DEFAULT 0,
    ADD COLUMN cash_points bigint NOT NULL DEFAULT 0,
    ADD COLUMN cash_amount_fen bigint NOT NULL DEFAULT 0,
    ADD COLUMN cash_method varchar(16) COLLATE "C" NOT NULL DEFAULT '',
    ADD COLUMN direct_purchase_id bigint NULL DEFAULT NULL;

UPDATE blade_commerce_order
SET balance_points = total_points
WHERE balance_points = 0
  AND cash_points = 0
  AND direct_purchase_id IS NULL;

CREATE UNIQUE INDEX uk_c_order_direct_purchase
    ON blade_commerce_order (tenant_id, direct_purchase_id)
    WHERE direct_purchase_id IS NOT NULL;
CREATE INDEX ix_c_order_settlement_method
    ON blade_commerce_order (tenant_id, settlement_method, completed_time DESC, id DESC)
    WHERE is_deleted = 0;

-- 3. 扩展收款总单业务场景并建隔离索引
ALTER TABLE blade_commerce_recharge_order
    ADD COLUMN order_scene varchar(16) COLLATE "C" NOT NULL DEFAULT 'RECHARGE';

CREATE INDEX ix_c_recharge_order_buyer_scene
    ON blade_commerce_recharge_order (tenant_id, buyer_id, order_scene, create_time DESC, id DESC)
    WHERE is_deleted = 0;
CREATE INDEX ix_c_recharge_order_scene
    ON blade_commerce_recharge_order (tenant_id, order_scene, create_time DESC, id DESC)
    WHERE is_deleted = 0;

-- 4. 调整余额账本收款防重部分唯一索引并增补筛选索引
DROP INDEX IF EXISTS uq_c_asset_entry_payment_source;
CREATE UNIQUE INDEX uq_c_asset_entry_payment_source
    ON blade_commerce_asset_entry (rtrim(tenant_id), source_type, source_id)
    WHERE source_type IN ('RECHARGE', 'DIRECT_PAY', 'REFUND_HOLD', 'REFUND_RELEASE');

CREATE INDEX ix_c_asset_entry_account_source
    ON blade_commerce_asset_entry (tenant_id, account_id, source_type, account_revision DESC);

-- 5. 幂等统一默认商城菜单及权限按钮显示名称为“余额/购买”心智
UPDATE blade_menu SET name = '在线商城', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681000 AND name = '积分商城' AND is_deleted = 0;

UPDATE blade_menu SET name = '余额管理', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681003 AND name = '积分管理' AND is_deleted = 0;

UPDATE blade_menu SET name = '商城选购', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681200 AND name = '商品兑换' AND is_deleted = 0;

UPDATE blade_menu SET name = '我的余额', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681201 AND name = '我的积分' AND is_deleted = 0;

UPDATE blade_menu SET name = '查看余额账户', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681108 AND name = '查看积分账户' AND is_deleted = 0;

UPDATE blade_menu SET name = '调整余额', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681109 AND name = '调整积分' AND is_deleted = 0;

UPDATE blade_menu SET name = '撤销余额变动', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681110 AND name = '撤销积分变动' AND is_deleted = 0;

UPDATE blade_menu SET name = '查看我的余额', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681212 AND name = '查看我的积分' AND is_deleted = 0;
