-- 000038_commerce_user_menu_icons.up.sql
-- 区分普通用户商城子菜单（我的积分 / 我的订单）默认图标，仅更新仍为旧占位图标 el-icon-Goods 的记录。

UPDATE blade_menu SET icon='el-icon-coin',update_time=CURRENT_TIMESTAMP
WHERE (id=1123598815738681201 OR path='/commerce/my-assets') AND icon='el-icon-Goods' AND is_deleted=0;

UPDATE blade_menu SET icon='el-icon-tickets',update_time=CURRENT_TIMESTAMP
WHERE (id=1123598815738681202 OR path='/commerce/my-orders') AND icon='el-icon-Goods' AND is_deleted=0;
