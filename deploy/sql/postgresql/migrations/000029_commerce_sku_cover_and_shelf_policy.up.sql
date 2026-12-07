ALTER TABLE blade_commerce_sku
    ADD COLUMN cover_attach_id bigint;

COMMENT ON COLUMN blade_commerce_sku.cover_attach_id IS '规格专属封面附件ID；为空表示沿用所属商品主图';

ALTER TABLE blade_commerce_order_item
    ADD COLUMN cover_attach_id bigint;

COMMENT ON COLUMN blade_commerce_order_item.cover_attach_id IS '成交快照：下单时生效的规格或商品封面附件ID；历史存量或无封面为空';

ALTER TABLE blade_commerce_shop_policy
    ADD COLUMN shelf_display_mode varchar(16) COLLATE "C" NOT NULL DEFAULT 'flat';

COMMENT ON COLUMN blade_commerce_shop_policy.shelf_display_mode IS '买家端货架展示模式：flat=按规格平铺（默认兼容老习惯），grouped=按商品聚合';
