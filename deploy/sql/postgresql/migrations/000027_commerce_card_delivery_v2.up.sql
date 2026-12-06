-- 000027: 卡密多规格一对一交付、复合卡密格式模板与未售逻辑删除后重导支持（REQ-2026-047）
-- 严守 go-blade/AGENTS.md §3.5.5：零外键、零业务 CHECK、零触发器、零生成列；全部枚举与格式校验收敛在应用层。

ALTER TABLE blade_commerce_product
    ADD COLUMN card_format_json text COLLATE "C" NOT NULL DEFAULT '';

COMMENT ON COLUMN blade_commerce_product.card_format_json IS '商品默认卡密格式模板JSON；空串表示单行原样plain';

ALTER TABLE blade_commerce_sku
    ADD COLUMN usage_button_text varchar(40) COLLATE "C" NOT NULL DEFAULT '',
    ADD COLUMN redeem_url varchar(500) COLLATE "C" NOT NULL DEFAULT '',
    ADD COLUMN usage_guide_mode varchar(16) COLLATE "C" NOT NULL DEFAULT 'inherit',
    ADD COLUMN usage_guide text COLLATE "C" NOT NULL DEFAULT '',
    ADD COLUMN notice_mode varchar(16) COLLATE "C" NOT NULL DEFAULT 'inherit',
    ADD COLUMN exchange_notice text COLLATE "C" NOT NULL DEFAULT '',
    ADD COLUMN card_format_mode varchar(16) COLLATE "C" NOT NULL DEFAULT 'inherit',
    ADD COLUMN card_format_json text COLLATE "C" NOT NULL DEFAULT '';

COMMENT ON COLUMN blade_commerce_sku.usage_button_text IS '规格专属卡密主使用按钮文案，空串表示继承商品默认';
COMMENT ON COLUMN blade_commerce_sku.redeem_url IS '规格专属卡密外部兑换链接模板，空串表示继承商品默认';
COMMENT ON COLUMN blade_commerce_sku.usage_guide_mode IS '规格使用说明模式：inherit=继承商品默认，custom=规格独立';
COMMENT ON COLUMN blade_commerce_sku.usage_guide IS '规格独立使用说明（仅custom模式有效）';
COMMENT ON COLUMN blade_commerce_sku.notice_mode IS '规格兑换须知模式：inherit=继承，prepend=前置追加，override=完全覆盖';
COMMENT ON COLUMN blade_commerce_sku.exchange_notice IS '规格独立或前置追加的兑换须知正文';
COMMENT ON COLUMN blade_commerce_sku.card_format_mode IS '规格卡密格式模式：inherit=继承商品默认，custom=规格独立';
COMMENT ON COLUMN blade_commerce_sku.card_format_json IS '规格独立卡密格式模板JSON（仅custom模式有效）';

ALTER TABLE blade_commerce_order_item
    ADD COLUMN card_format_json text COLLATE "C" NOT NULL DEFAULT '';

COMMENT ON COLUMN blade_commerce_order_item.card_format_json IS '成交快照：下单时生效的卡密格式模板JSON（空串表示单行原样plain）';

ALTER TABLE blade_commerce_card DROP CONSTRAINT IF EXISTS uq_c_card_hash;
DROP INDEX IF EXISTS uq_c_card_hash_padspace;

CREATE UNIQUE INDEX uq_c_card_hash_live
    ON blade_commerce_card (rtrim(tenant_id), sku_id, content_hash)
    WHERE is_deleted = 0;

CREATE INDEX ix_c_card_tenant_hash_live
    ON blade_commerce_card (tenant_id, content_hash)
    WHERE is_deleted = 0;

CREATE INDEX ix_c_card_order_item
    ON blade_commerce_card (tenant_id, order_item_id)
    WHERE order_item_id IS NOT NULL;
