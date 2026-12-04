ALTER TABLE blade_commerce_product
    ADD COLUMN highlights text COLLATE "C" NOT NULL DEFAULT '[]',
    ADD COLUMN notice_mode varchar(16) COLLATE "C" NOT NULL DEFAULT 'default',
    ADD COLUMN exchange_notice text COLLATE "C" NOT NULL DEFAULT '',
    ADD CONSTRAINT ck_c_product_notice_mode CHECK (notice_mode IN ('default', 'prepend', 'override')),
    ADD CONSTRAINT ck_c_product_notice_length CHECK (char_length(exchange_notice) <= 2000),
    DROP CONSTRAINT ck_c_product_card_usage,
    ADD CONSTRAINT ck_c_product_card_usage CHECK (delivery_type = 'CARD' OR (usage_button_text = '' AND redeem_url = ''));

ALTER TABLE blade_commerce_order_item
    ADD COLUMN exchange_notice text COLLATE "C" NOT NULL DEFAULT '',
    DROP CONSTRAINT ck_c_order_item_card_usage,
    ADD CONSTRAINT ck_c_order_item_card_usage CHECK (delivery_type = 'CARD' OR (usage_button_text = '' AND redeem_url = ''));

COMMENT ON COLUMN blade_commerce_product.usage_guide IS '全品类使用指引说明（按行分步展示）';
COMMENT ON COLUMN blade_commerce_order_item.usage_guide IS '成交快照：全品类使用指引说明';
COMMENT ON COLUMN blade_commerce_order_item.exchange_notice IS '成交快照：下单时的生效兑换须知';

CREATE TABLE blade_commerce_shop_policy (
    id bigint PRIMARY KEY,
    default_exchange_notice text COLLATE "C" NOT NULL DEFAULT '',
    lock_version bigint NOT NULL DEFAULT 0,
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 1,
    is_deleted smallint NOT NULL DEFAULT 0,
    CONSTRAINT ck_c_shop_policy_notice_length CHECK (char_length(default_exchange_notice) <= 2000),
    CONSTRAINT ck_c_shop_policy_version CHECK (lock_version >= 0),
    CONSTRAINT ck_c_shop_policy_state CHECK (status = 1 AND is_deleted IN (0, 1))
);

CREATE UNIQUE INDEX uk_c_shop_policy_tenant ON blade_commerce_shop_policy (tenant_id) WHERE is_deleted = 0;
