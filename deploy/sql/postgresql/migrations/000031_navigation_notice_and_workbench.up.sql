-- 000031: 通知公告迁入系统管理目录及工作台(/desk)目录收敛（纯幂等 DML）

-- 1. 将通知公告（101）迁入系统管理（200），sort = 12，保留既有 path/component/code/name
UPDATE blade_menu
SET parent_id = 1123598815738675200,
    sort = 12,
    update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738675101
  AND is_deleted = 0
  AND (parent_id <> 1123598815738675200 OR sort <> 12);

-- 2. 保护自定义子菜单：仅当原 /desk 目录（100）下已无其他有效子菜单或按钮时，将其逻辑下线
UPDATE blade_menu
SET is_deleted = 1,
    update_time = CURRENT_TIMESTAMP
WHERE id = 1123598815738675100
  AND is_deleted = 0
  AND NOT EXISTS (
      SELECT 1
      FROM blade_menu AS child
      WHERE child.parent_id = 1123598815738675100
        AND child.id <> 1123598815738675100
        AND child.is_deleted = 0
  );

-- 3. 为持有公告写权限（329/330 或有效 action IN ('notice:add', 'notice:delete')）的管理角色幂等补齐系统管理（200）与通知公告（101）
INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT GREATEST(1123598817738810000::bigint, COALESCE((SELECT MAX(id) FROM blade_role_menu), 0))
       + row_number() OVER (ORDER BY roles.role_id),
       roles.role_id,
       1123598815738675200
FROM (
    SELECT DISTINCT rm.role_id
    FROM blade_role_menu AS rm
    LEFT JOIN blade_menu AS m
      ON m.id = rm.menu_id
     AND m.is_deleted = 0
    WHERE rm.menu_id IN (1123598815738675329, 1123598815738675330)
       OR m.action IN ('notice:add', 'notice:delete')
) AS roles
WHERE NOT EXISTS (
    SELECT 1
    FROM blade_role_menu AS existing
    WHERE existing.role_id = roles.role_id
      AND existing.menu_id = 1123598815738675200
);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT GREATEST(1123598817738820000::bigint, COALESCE((SELECT MAX(id) FROM blade_role_menu), 0))
       + row_number() OVER (ORDER BY roles.role_id),
       roles.role_id,
       1123598815738675101
FROM (
    SELECT DISTINCT rm.role_id
    FROM blade_role_menu AS rm
    LEFT JOIN blade_menu AS m
      ON m.id = rm.menu_id
     AND m.is_deleted = 0
    WHERE rm.menu_id IN (1123598815738675329, 1123598815738675330)
       OR m.action IN ('notice:add', 'notice:delete')
) AS roles
WHERE NOT EXISTS (
    SELECT 1
    FROM blade_role_menu AS existing
    WHERE existing.role_id = roles.role_id
      AND existing.menu_id = 1123598815738675101
);

-- 4. 授权树回流防护：对既不持有系统管理（200）也不持有公告写权限的纯读者角色清理 101 与 313
DELETE FROM blade_role_menu AS rm
WHERE rm.menu_id IN (1123598815738675101, 1123598815738675313)
  AND NOT EXISTS (
      SELECT 1
      FROM blade_role_menu AS sys
      WHERE sys.role_id = rm.role_id
        AND sys.menu_id = 1123598815738675200
  )
  AND NOT EXISTS (
      SELECT 1
      FROM blade_role_menu AS writer
      LEFT JOIN blade_menu AS wm
        ON wm.id = writer.menu_id
       AND wm.is_deleted = 0
      WHERE writer.role_id = rm.role_id
        AND (
            writer.menu_id IN (1123598815738675329, 1123598815738675330)
            OR wm.action IN ('notice:add', 'notice:delete')
        )
  );

-- 清理 /desk 目录（100）关联：已下线时全角色清理；若因自定义子菜单保留，则仅清理无 200、无公告写权限且无有效 100 子菜单的角色
DELETE FROM blade_role_menu AS rm
WHERE rm.menu_id = 1123598815738675100
  AND (
      EXISTS (
          SELECT 1
          FROM blade_menu AS m
          WHERE m.id = 1123598815738675100
            AND m.is_deleted = 1
      )
      OR (
          NOT EXISTS (
              SELECT 1
              FROM blade_role_menu AS sys
              WHERE sys.role_id = rm.role_id
                AND sys.menu_id = 1123598815738675200
          )
          AND NOT EXISTS (
              SELECT 1
              FROM blade_role_menu AS writer
              LEFT JOIN blade_menu AS wm
                ON wm.id = writer.menu_id
               AND wm.is_deleted = 0
              WHERE writer.role_id = rm.role_id
                AND (
                    writer.menu_id IN (1123598815738675329, 1123598815738675330)
                    OR wm.action IN ('notice:add', 'notice:delete')
                )
          )
          AND NOT EXISTS (
              SELECT 1
              FROM blade_role_menu AS child_rm
              JOIN blade_menu AS child
                ON child.id = child_rm.menu_id
              WHERE child_rm.role_id = rm.role_id
                AND child.parent_id = 1123598815738675100
                AND child.id <> 1123598815738675100
                AND child.is_deleted = 0
          )
      )
  );

-- 5. 顶部导航关联（blade_top_menu_setting）幂等改绑：为绑定过 100 的 (tenant_id, top_menu_id) 补齐 101，并在 100 下线后移除 100
INSERT INTO blade_top_menu_setting (id, tenant_id, top_menu_id, menu_id)
SELECT GREATEST(1123598818738810000::bigint, COALESCE((SELECT MAX(id) FROM blade_top_menu_setting), 0))
       + row_number() OVER (ORDER BY top_menus.tenant_id, top_menus.top_menu_id),
       top_menus.tenant_id,
       top_menus.top_menu_id,
       1123598815738675101
FROM (
    SELECT DISTINCT tenant_id, top_menu_id
    FROM blade_top_menu_setting
    WHERE menu_id = 1123598815738675100
) AS top_menus
WHERE NOT EXISTS (
    SELECT 1
    FROM blade_top_menu_setting AS existing
    WHERE existing.tenant_id = top_menus.tenant_id
      AND existing.top_menu_id = top_menus.top_menu_id
      AND existing.menu_id = 1123598815738675101
);

DELETE FROM blade_top_menu_setting
WHERE menu_id = 1123598815738675100
  AND EXISTS (
      SELECT 1
      FROM blade_menu AS m
      WHERE m.id = 1123598815738675100
        AND m.is_deleted = 1
  );
