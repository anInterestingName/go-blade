-- 000028_commerce_unified_payment_ux.up.sql
-- 1. 新增统一支付平台租户策略表（零外键、零业务 CHECK、零触发器、零生成列）；
-- 2. 重组商城双栏菜单（在线商城 + 商城运营），恢复统一支付平台独立菜单并幂等回填授权与顶部菜单；
-- 3. 严守存量金额零换算（固定 100 分）。

-- 1. 租户统一支付平台策略表（物理列序：id -> 核心业务字段 -> tenant_id -> 基础元数据）
CREATE TABLE blade_commerce_payment_policy (
    id bigint PRIMARY KEY,
    balance_pay_enabled boolean NOT NULL DEFAULT true,
    balance_pay_sort integer NOT NULL DEFAULT 0,
    combo_pay_enabled boolean NOT NULL DEFAULT true,
    default_method varchar(16) COLLATE "C" NOT NULL DEFAULT 'AUTO',
    revision bigint NOT NULL DEFAULT 1,
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 1,
    is_deleted smallint NOT NULL DEFAULT 0
);

CREATE UNIQUE INDEX uq_c_payment_policy_tenant
    ON blade_commerce_payment_policy (tenant_id)
    WHERE is_deleted = 0;

COMMENT ON TABLE blade_commerce_payment_policy IS '租户统一支付平台全局策略';

-- 2. 新增顶级目录「商城运营」(1430)
INSERT INTO blade_menu (id, parent_id, code, name, alias, path, component, icon, sort, category, action, status, is_deleted)
VALUES (1123598815738681430, 0, 'commerceOps', '商城运营', '', '/commerce-ops', 'Layout', 'el-icon-Briefcase', 2, 1, '', 1, 0)
ON CONFLICT (id) DO NOTHING;

-- 3. 调整「在线商城」(1000) 及买家子菜单排序与默认名称（不覆盖租户自定义名称）
UPDATE blade_menu SET sort = 1, update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681000 AND is_deleted = 0;

UPDATE blade_menu
SET name = CASE WHEN name IN ('商品兑换', '商城选购') THEN '商城选购' ELSE name END,
    sort = 1,
    icon = 'el-icon-ShoppingBag',
    update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681200 AND is_deleted = 0;

UPDATE blade_menu
SET sort = 2,
    update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681202 AND is_deleted = 0;

UPDATE blade_menu
SET name = CASE WHEN name IN ('我的积分', '我的余额') THEN '我的余额' ELSE name END,
    sort = 3,
    icon = 'el-icon-Wallet',
    update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681201 AND is_deleted = 0;

-- 4. 将运营子菜单迁入「商城运营」(1430) 并更新排序与默认名称
UPDATE blade_menu SET parent_id = 1123598815738681430, sort = 1, update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681001 AND is_deleted = 0;

UPDATE blade_menu SET parent_id = 1123598815738681430, sort = 2, update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681002 AND is_deleted = 0;

UPDATE blade_menu SET parent_id = 1123598815738681430, sort = 3, update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681004 AND is_deleted = 0;

UPDATE blade_menu SET name = '订单与售后', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681004 AND name IN ('兑换订单', '订单管理') AND is_deleted = 0;

UPDATE blade_menu SET parent_id = 1123598815738681430, sort = 4, icon = 'el-icon-Wallet', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681003 AND is_deleted = 0;

UPDATE blade_menu SET name = '用户余额', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681003 AND name IN ('积分账户', '积分管理', '余额管理') AND is_deleted = 0;

-- 5. 恢复独立「统一支付平台」(1408) 并挂入「商城运营」，回迁 1401/1402 支付权限按钮
UPDATE blade_menu
SET parent_id = 1123598815738681430,
    name = CASE WHEN name IN ('支付设置', '统一支付平台') THEN '统一支付平台' ELSE name END,
    icon = 'el-icon-CreditCard',
    sort = 5,
    status = 1,
    is_deleted = 0,
    update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681408;

UPDATE blade_menu
SET parent_id = 1123598815738681408,
    update_time = CURRENT_TIMESTAMP
WHERE id IN (1123598815738681401, 1123598815738681402) AND is_deleted = 0;

UPDATE blade_menu SET parent_id = 1123598815738681430, sort = 6, update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681005 AND is_deleted = 0;

UPDATE blade_menu SET name = '账目对账', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681005 AND name IN ('只读核对', '账目核对') AND is_deleted = 0;

UPDATE blade_menu SET parent_id = 1123598815738681430, sort = 7, update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681420 AND is_deleted = 0;

UPDATE blade_menu SET parent_id = 1123598815738681430, sort = 8, update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681327 AND is_deleted = 0;

-- 6. 幂等清理旧默认按钮名称中的“积分/兑换”
UPDATE blade_menu SET name = '浏览商城商品', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681210 AND name = '浏览可兑换商品' AND is_deleted = 0;

UPDATE blade_menu SET name = '下单购买', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681211 AND name = '提交兑换' AND is_deleted = 0;

UPDATE blade_menu SET name = '查看统一支付平台', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681401 AND name = '查看支付设置' AND is_deleted = 0;

UPDATE blade_menu SET name = '管理统一支付平台', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681402 AND name = '配置支付与充值档位' AND is_deleted = 0;

UPDATE blade_menu SET name = '余额充值与记录', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681403 AND name = '积分充值与本人查询' AND is_deleted = 0;

UPDATE blade_menu SET name = '查看收款订单', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681404 AND name = '查看充值订单' AND is_deleted = 0;

UPDATE blade_menu SET name = '审核与发起退款', update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738681405 AND name = '发起充值退款' AND is_deleted = 0;

-- 7. 幂等回填 role_menu：为已持 1401/1402 的角色恢复 1408 入口（避开 000024 已占用的 760000 号段）
INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738780000::bigint + row_number() OVER (ORDER BY roles.role_id),
       roles.role_id,
       1123598815738681408
FROM (
    SELECT DISTINCT role_id
    FROM blade_role_menu
    WHERE menu_id IN (1123598815738681401, 1123598815738681402)
) AS roles
WHERE NOT EXISTS (
    SELECT 1
    FROM blade_role_menu AS existing
    WHERE existing.role_id = roles.role_id
      AND existing.menu_id = 1123598815738681408
);

-- 8. 幂等回填 role_menu：为已持任意商城运营页面/按钮的角色补齐 1430 顶级目录
INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738790000::bigint + row_number() OVER (ORDER BY roles.role_id),
       roles.role_id,
       1123598815738681430
FROM (
    SELECT DISTINCT role_id
    FROM blade_role_menu
    WHERE menu_id IN (
        1123598815738681001, 1123598815738681002, 1123598815738681003,
        1123598815738681004, 1123598815738681005, 1123598815738681327,
        1123598815738681408, 1123598815738681420,
        1123598815738681401, 1123598815738681402
    )
) AS roles
WHERE NOT EXISTS (
    SELECT 1
    FROM blade_role_menu AS existing
    WHERE existing.role_id = roles.role_id
      AND existing.menu_id = 1123598815738681430
);

-- 9. 幂等补齐顶部导航：已绑定 1000 的顶部导航按 (tenant_id, top_menu_id) 同步加入 1430
INSERT INTO blade_top_menu_setting (id, tenant_id, top_menu_id, menu_id)
SELECT 1123598818738780000::bigint + row_number() OVER (ORDER BY top_menus.tenant_id, top_menus.top_menu_id),
       top_menus.tenant_id,
       top_menus.top_menu_id,
       1123598815738681430
FROM (
    SELECT DISTINCT tenant_id, top_menu_id
    FROM blade_top_menu_setting
    WHERE menu_id = 1123598815738681000
) AS top_menus
WHERE NOT EXISTS (
    SELECT 1
    FROM blade_top_menu_setting AS existing
    WHERE existing.tenant_id = top_menus.tenant_id
      AND existing.top_menu_id = top_menus.top_menu_id
      AND existing.menu_id = 1123598815738681430
);
