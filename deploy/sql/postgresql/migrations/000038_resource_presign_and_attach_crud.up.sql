-- 000038_resource_presign_and_attach_crud.up.sql
-- 附件与预签名文件管理及基础增删改查迁移：
-- 1. 扩展 blade_oss 与 blade_attach；
-- 2. 新建 blade_attach_upload_session 托管直传会话；
-- 3. 幂等写入附件上传与编辑启停按钮菜单及管理员授权。

-- 1. blade_oss 增量列
ALTER TABLE blade_oss
    ADD COLUMN IF NOT EXISTS public_endpoint varchar(255) COLLATE "C" NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS use_path_style smallint NOT NULL DEFAULT 1,
    ADD COLUMN IF NOT EXISTS max_file_size bigint NOT NULL DEFAULT 0;

-- 2. blade_attach 增量列与部分索引
ALTER TABLE blade_attach
    ADD COLUMN IF NOT EXISTS remark varchar(500) NOT NULL DEFAULT '';

CREATE INDEX IF NOT EXISTS idx_attach_tenant_status_id
    ON blade_attach (tenant_id, status, id DESC)
    WHERE is_deleted = 0;

-- 3. 新建附件预签名直传会话表（列序：id -> 核心业务列 -> tenant_id -> 基础元数据）
CREATE TABLE IF NOT EXISTS blade_attach_upload_session (
    id bigint PRIMARY KEY,
    object_key varchar(255) COLLATE "C" NOT NULL,
    original_name varchar(255) NOT NULL,
    extension varchar(32) COLLATE "C" NOT NULL DEFAULT '',
    declared_size bigint NOT NULL DEFAULT 0,
    declared_content_type varchar(128) COLLATE "C" NOT NULL DEFAULT '',
    remark varchar(500) NOT NULL DEFAULT '',
    storage_config_id bigint NOT NULL DEFAULT 0,
    storage_fingerprint varchar(64) COLLATE "C" NOT NULL DEFAULT '',
    attach_id bigint NOT NULL DEFAULT 0,
    expires_at timestamp(3) without time zone NOT NULL,
    completed_at timestamp(3) without time zone,
    tenant_id varchar(12) COLLATE "C" NOT NULL DEFAULT '000000',
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 1,
    is_deleted smallint NOT NULL DEFAULT 0
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_attach_upload_session_key
    ON blade_attach_upload_session (tenant_id, object_key)
    WHERE is_deleted = 0;

CREATE INDEX IF NOT EXISTS idx_attach_upload_session_pending
    ON blade_attach_upload_session (status, expires_at)
    WHERE status = 1 AND is_deleted = 0;

COMMENT ON TABLE blade_attach_upload_session IS '附件预签名直传会话表';

-- 4. 幂等写入附件管理按钮菜单 (1123598815738681520..1521) 并条件收敛既有 attach:delete (1123598815738675332)
INSERT INTO blade_menu (id, parent_id, code, name, alias, path, component, icon, sort, category, action, status, is_deleted) VALUES
    (1123598815738681520, 1123598815738675378, 'resource_attach_add', '附件上传', '', '', '', '', 2, 2, 'attach:add', 1, 0),
    (1123598815738681521, 1123598815738675378, 'resource_attach_edit', '附件编辑与启停', '', '', '', '', 3, 2, 'attach:edit', 1, 0)
ON CONFLICT (id) DO NOTHING;

UPDATE blade_menu
SET parent_id = 1123598815738675378,
    sort = 4,
    update_time = date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC')
WHERE id = 1123598815738675332
  AND is_deleted = 0
  AND parent_id = 1123598815738675200;

-- 5. 最小授权原则：仅向默认管理员角色幂等补授 1520、1521
INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT GREATEST(1123598817738900000::bigint, COALESCE((SELECT MAX(id) FROM blade_role_menu), 0))
       + row_number() OVER (ORDER BY admin_roles.role_id, new_menus.menu_id),
       admin_roles.role_id,
       new_menus.menu_id
FROM (
    SELECT r.id AS role_id
    FROM blade_role AS r
    WHERE r.is_deleted = 0
      AND (r.id = 1123598816738675201 OR lower(trim(r.role_alias)) IN ('administrator', 'admin'))
) AS admin_roles
CROSS JOIN (VALUES
    (1123598815738681520::bigint),
    (1123598815738681521::bigint)
) AS new_menus(menu_id)
WHERE NOT EXISTS (
    SELECT 1
    FROM blade_role_menu AS existing
    WHERE existing.role_id = admin_roles.role_id
      AND existing.menu_id = new_menus.menu_id
);
