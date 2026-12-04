-- 将独立支付设置菜单（1408）下的支付配置权限迁回统一「商城设置」（1327），
-- 为存量支付配置角色补齐 1327 菜单入口（不授予通用商城设置动作 1328/1329），并逻辑下线 1408。

UPDATE blade_menu
SET parent_id = 1123598815738681327
WHERE id IN (1123598815738681401, 1123598815738681402);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738750000::bigint + row_number() OVER (ORDER BY roles.role_id),
       roles.role_id,
       1123598815738681327
FROM (
    SELECT DISTINCT role_id
    FROM blade_role_menu
    WHERE menu_id IN (1123598815738681401, 1123598815738681402, 1123598815738681408)
) AS roles
WHERE NOT EXISTS (
    SELECT 1
    FROM blade_role_menu AS existing
    WHERE existing.role_id = roles.role_id
      AND existing.menu_id = 1123598815738681327
);

DELETE FROM blade_role_menu
WHERE menu_id = 1123598815738681408;

DELETE FROM blade_top_menu_setting
WHERE menu_id = 1123598815738681408;

UPDATE blade_menu
SET status = 0,
    is_deleted = 1
WHERE id = 1123598815738681408;
