-- 000007_menu_copy_polish.up.sql
-- 统一优化菜单目录与权限按钮显示名称，清理英文权限原码与历史“(网关权限)”后缀（幂等更新，仅替换旧默认名称，不改动 code/path/action）。

-- 1. 一级/二级菜单显示名对齐
UPDATE blade_menu SET name = '操作审计日志', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738675213 AND name = 'API审计日志' AND is_deleted = 0;

UPDATE blade_menu SET name = '业务运行日志', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738675215 AND name = '通用业务日志' AND is_deleted = 0;

UPDATE blade_menu SET name = '顶部导航', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738675209 AND name = '顶部菜单' AND is_deleted = 0;

UPDATE blade_menu SET name = 'AI 管理', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738675217 AND name = '资产管理' AND is_deleted = 0;

UPDATE blade_menu SET name = '对象存储', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738675377 AND name = 'OSS配置' AND is_deleted = 0;

UPDATE blade_menu SET name = '接入应用', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738675400 AND name = '客户端管理' AND is_deleted = 0;

UPDATE blade_menu SET name = '积分商城', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681000 AND name = '商城' AND is_deleted = 0;

UPDATE blade_menu SET name = '积分管理', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681003 AND name = '积分账户' AND is_deleted = 0;

UPDATE blade_menu SET name = '订单管理', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681004 AND name = '兑换订单' AND is_deleted = 0;

UPDATE blade_menu SET name = '账目核对', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681005 AND name = '只读核对' AND is_deleted = 0;

UPDATE blade_menu SET name = 'VPN 服务', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681330 AND name = 'VPN' AND is_deleted = 0;

UPDATE blade_menu SET name = '节点面板', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681300 AND name = 'VPN 面板' AND is_deleted = 0;

UPDATE blade_menu SET name = '套餐管理', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681310 AND name = 'VPN 套餐' AND is_deleted = 0;

UPDATE blade_menu SET name = '账户管理', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681302 AND name = 'VPN 账户' AND is_deleted = 0;

UPDATE blade_menu SET name = '我的订阅', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681320 AND name = '我的 VPN 订阅' AND is_deleted = 0;

UPDATE blade_menu SET name = '服务设置', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681324 AND name = 'VPN 设置' AND is_deleted = 0;

-- 2. 商城 14 个英文权限按钮中文化
UPDATE blade_menu SET name = '查看商品', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681100 AND name = 'commerce_catalog_view' AND is_deleted = 0;

UPDATE blade_menu SET name = '编辑商品与类目', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681101 AND name = 'commerce_catalog_edit' AND is_deleted = 0;

UPDATE blade_menu SET name = '删除商品与类目', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681102 AND name = 'commerce_catalog_delete' AND is_deleted = 0;

UPDATE blade_menu SET name = '上下架商品', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681103 AND name = 'commerce_catalog_publish' AND is_deleted = 0;

UPDATE blade_menu SET name = '关联电子资料', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681104 AND name = 'commerce_catalog_file' AND is_deleted = 0;

UPDATE blade_menu SET name = '查看卡密库存', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681105 AND name = 'commerce_inventory_view' AND is_deleted = 0;

UPDATE blade_menu SET name = '导入卡密', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681106 AND name = 'commerce_inventory_import' AND is_deleted = 0;

UPDATE blade_menu SET name = '启停卡密', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681107 AND name = 'commerce_inventory_edit' AND is_deleted = 0;

UPDATE blade_menu SET name = '查看积分账户', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681108 AND name = 'commerce_asset_view' AND is_deleted = 0;

UPDATE blade_menu SET name = '调整积分', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681109 AND name = 'commerce_asset_adjust' AND is_deleted = 0;

UPDATE blade_menu SET name = '撤销积分变动', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681110 AND name = 'commerce_asset_reverse' AND is_deleted = 0;

UPDATE blade_menu SET name = '冻结与解冻账户', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681111 AND name = 'commerce_asset_freeze' AND is_deleted = 0;

UPDATE blade_menu SET name = '查看订单', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681112 AND name = 'commerce_order_view' AND is_deleted = 0;

UPDATE blade_menu SET name = '账目核对', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681113 AND name = 'commerce_reconcile_view' AND is_deleted = 0;

-- 3. 商城自助与 VPN 权限按钮名同步通俗化
UPDATE blade_menu SET name = '查看我的积分', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681212 AND name = '查阅本人积分' AND is_deleted = 0;

UPDATE blade_menu SET name = '查看我的订单', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681213 AND name = '查阅本人订单' AND is_deleted = 0;

UPDATE blade_menu SET name = '查看交付内容', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681214 AND name = '查看本人交付' AND is_deleted = 0;

UPDATE blade_menu SET name = '导入已有账户', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681304 AND name = '认领存量账户' AND is_deleted = 0;

UPDATE blade_menu SET name = '新增账户', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681305 AND name = '创建账户' AND is_deleted = 0;

UPDATE blade_menu SET name = '启停账户', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681306 AND name = '停用和恢复' AND is_deleted = 0;

UPDATE blade_menu SET name = '查看操作记录', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681309 AND name = '查看和核实操作' AND is_deleted = 0;

UPDATE blade_menu SET name = '新增套餐', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681312 AND name = '创建套餐' AND is_deleted = 0;

UPDATE blade_menu SET name = '下架套餐', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681315 AND name = '停售套餐' AND is_deleted = 0;

UPDATE blade_menu SET name = '手动开通订阅', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681321 AND name = '发放订阅' AND is_deleted = 0;

UPDATE blade_menu SET name = '查看我的订阅', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681322 AND name = '查看本人订阅' AND is_deleted = 0;

UPDATE blade_menu SET name = '获取订阅链接', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681323 AND name = '获取原生订阅链接' AND is_deleted = 0;

UPDATE blade_menu SET name = '查看服务设置', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681325 AND name = '查看 VPN 设置' AND is_deleted = 0;

UPDATE blade_menu SET name = '修改服务设置', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681326 AND name = '修改 VPN 设置' AND is_deleted = 0;

-- 4. 清理历史 “(网关权限)” 后缀
UPDATE blade_menu SET name = '用户保存接口', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738675314 AND name = '用户提交(网关权限)' AND is_deleted = 0;

UPDATE blade_menu SET name = '用户删除接口', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738675315 AND name = '用户删除(网关权限)' AND is_deleted = 0;

UPDATE blade_menu SET name = '部门保存接口', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738675316 AND name = '部门提交(网关权限)' AND is_deleted = 0;

UPDATE blade_menu SET name = '部门删除接口', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738675317 AND name = '部门删除(网关权限)' AND is_deleted = 0;

UPDATE blade_menu SET name = '角色保存接口', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738675318 AND name = '角色提交(网关权限)' AND is_deleted = 0;

UPDATE blade_menu SET name = '角色删除接口', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738675319 AND name = '角色删除(网关权限)' AND is_deleted = 0;

UPDATE blade_menu SET name = '分配角色权限', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738675320 AND name = '角色授权(网关权限)' AND is_deleted = 0;

UPDATE blade_menu SET name = '菜单保存接口', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738675321 AND name = '菜单提交(网关权限)' AND is_deleted = 0;

UPDATE blade_menu SET name = '菜单删除接口', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738675322 AND name = '菜单删除(网关权限)' AND is_deleted = 0;

UPDATE blade_menu SET name = '字典保存接口', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738675323 AND name = '字典提交(网关权限)' AND is_deleted = 0;

UPDATE blade_menu SET name = '字典删除接口', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738675324 AND name = '字典删除(网关权限)' AND is_deleted = 0;

UPDATE blade_menu SET name = '租户保存', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738675325 AND name = '租户提交(网关权限)' AND is_deleted = 0;

UPDATE blade_menu SET name = '租户删除', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738675326 AND name = '租户删除(网关权限)' AND is_deleted = 0;

UPDATE blade_menu SET name = '参数保存', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738675327 AND name = '参数提交(网关权限)' AND is_deleted = 0;

UPDATE blade_menu SET name = '参数删除', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738675328 AND name = '参数删除(网关权限)' AND is_deleted = 0;

UPDATE blade_menu SET name = '公告保存', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738675329 AND name = '公告提交(网关权限)' AND is_deleted = 0;

UPDATE blade_menu SET name = '公告删除', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738675330 AND name = '公告删除(网关权限)' AND is_deleted = 0;

UPDATE blade_menu SET name = '重置密码', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738675331 AND name = '重置密码(网关权限)' AND is_deleted = 0;

UPDATE blade_menu SET name = '附件删除', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738675332 AND name = '附件删除(网关权限)' AND is_deleted = 0;

UPDATE blade_menu SET name = '存储配置保存', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738675333 AND name = 'OSS配置提交(网关权限)' AND is_deleted = 0;

UPDATE blade_menu SET name = '存储配置删除', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738675334 AND name = 'OSS配置删除(网关权限)' AND is_deleted = 0;

UPDATE blade_menu SET name = '岗位保存', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738675335 AND name = '岗位提交(网关权限)' AND is_deleted = 0;

UPDATE blade_menu SET name = '岗位删除', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738675336 AND name = '岗位删除(网关权限)' AND is_deleted = 0;

UPDATE blade_menu SET name = '行政区划保存', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738675337 AND name = '行政区划提交(网关权限)' AND is_deleted = 0;

UPDATE blade_menu SET name = '行政区划删除', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738675338 AND name = '行政区划删除(网关权限)' AND is_deleted = 0;
