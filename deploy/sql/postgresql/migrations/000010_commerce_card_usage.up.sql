ALTER TABLE blade_commerce_product
    ADD COLUMN usage_button_text varchar(40) COLLATE "C" NOT NULL DEFAULT '',
    ADD COLUMN redeem_url varchar(500) COLLATE "C" NOT NULL DEFAULT '',
    ADD COLUMN usage_guide text COLLATE "C" NOT NULL DEFAULT '',
    ADD CONSTRAINT ck_c_product_card_usage CHECK (
        delivery_type = 'CARD' OR (usage_button_text = '' AND redeem_url = '' AND usage_guide = '')
    );

COMMENT ON COLUMN blade_commerce_product.usage_button_text IS '卡密主使用按钮文案，空串表示使用默认文案';
COMMENT ON COLUMN blade_commerce_product.redeem_url IS '卡密外部兑换链接模板，可选包含 {code} 占位符';
COMMENT ON COLUMN blade_commerce_product.usage_guide IS '卡密使用指引说明（按行分步展示）';

ALTER TABLE blade_commerce_order_item
    ADD COLUMN usage_button_text varchar(40) COLLATE "C" NOT NULL DEFAULT '',
    ADD COLUMN redeem_url varchar(500) COLLATE "C" NOT NULL DEFAULT '',
    ADD COLUMN usage_guide text COLLATE "C" NOT NULL DEFAULT '',
    ADD CONSTRAINT ck_c_order_item_card_usage CHECK (
        delivery_type = 'CARD' OR (usage_button_text = '' AND redeem_url = '' AND usage_guide = '')
    );

COMMENT ON COLUMN blade_commerce_order_item.usage_button_text IS '成交快照：卡密主使用按钮文案';
COMMENT ON COLUMN blade_commerce_order_item.redeem_url IS '成交快照：卡密外部兑换链接模板';
COMMENT ON COLUMN blade_commerce_order_item.usage_guide IS '成交快照：卡密使用指引说明';

ALTER TABLE blade_commerce_delivery
    ADD COLUMN buyer_used_time timestamp(3) without time zone NULL DEFAULT NULL,
    ADD CONSTRAINT ck_c_delivery_buyer_used CHECK (delivery_type = 'CARD' OR buyer_used_time IS NULL);

COMMENT ON COLUMN blade_commerce_delivery.buyer_used_time IS '买家自助标记卡密已使用时间，NULL 表示未使用';
