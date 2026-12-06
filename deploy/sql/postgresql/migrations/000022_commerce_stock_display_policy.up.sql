ALTER TABLE blade_commerce_shop_policy
    ADD COLUMN stock_display_mode varchar(16) COLLATE "C" NOT NULL DEFAULT 'exact',
    ADD COLUMN low_stock_threshold integer NOT NULL DEFAULT 5;

COMMENT ON COLUMN blade_commerce_shop_policy.stock_display_mode IS '买家端卡密库存展示模式：exact=精确数量，level=状态提示';
COMMENT ON COLUMN blade_commerce_shop_policy.low_stock_threshold IS '买家端卡密低库存阈值（1..999999），小于等于该值展示少量提示';
