-- 000006_commerce_menu_icons.up.sql
-- 为商城父目录及各业务子菜单配置语义化 Element Plus 图标，区分功能入口（幂等更新，仅替换旧占位图标）。

UPDATE blade_menu SET icon = 'el-icon-Shop', update_time = CURRENT_TIMESTAMP
WHERE (id = 1123598815738681000 OR path = '/commerce') AND icon = 'el-icon-Goods' AND is_deleted = 0;

UPDATE blade_menu SET icon = 'el-icon-Box', update_time = CURRENT_TIMESTAMP
WHERE (id = 1123598815738681001 OR path = '/commerce/catalog') AND icon = 'el-icon-Goods' AND is_deleted = 0;

UPDATE blade_menu SET icon = 'el-icon-Key', update_time = CURRENT_TIMESTAMP
WHERE (id = 1123598815738681002 OR path = '/commerce/inventory') AND icon = 'el-icon-Goods' AND is_deleted = 0;

UPDATE blade_menu SET icon = 'el-icon-Wallet', update_time = CURRENT_TIMESTAMP
WHERE (id = 1123598815738681003 OR path = '/commerce/points') AND icon = 'el-icon-Goods' AND is_deleted = 0;

UPDATE blade_menu SET icon = 'el-icon-List', update_time = CURRENT_TIMESTAMP
WHERE (id = 1123598815738681004 OR path = '/commerce/orders') AND icon = 'el-icon-Goods' AND is_deleted = 0;

UPDATE blade_menu SET icon = 'el-icon-DocumentChecked', update_time = CURRENT_TIMESTAMP
WHERE (id = 1123598815738681005 OR path = '/commerce/reconciliation') AND icon = 'el-icon-Goods' AND is_deleted = 0;

UPDATE blade_menu SET icon = 'el-icon-ShoppingBag', update_time = CURRENT_TIMESTAMP
WHERE (id = 1123598815738681200 OR path = '/commerce/shop') AND icon = 'el-icon-Goods' AND is_deleted = 0;

UPDATE blade_menu SET icon = 'el-icon-Coin', update_time = CURRENT_TIMESTAMP
WHERE (id = 1123598815738681201 OR path = '/commerce/my-assets') AND icon IN ('el-icon-Goods', 'el-icon-coin') AND is_deleted = 0;

UPDATE blade_menu SET icon = 'el-icon-Tickets', update_time = CURRENT_TIMESTAMP
WHERE (id = 1123598815738681202 OR path = '/commerce/my-orders') AND icon IN ('el-icon-Goods', 'el-icon-tickets') AND is_deleted = 0;
