-- 000038_resource_presign_and_attach_crud.down.sql
-- 回滚 000038 新增的上传会话表、增量列、部分索引与按钮菜单授权。

DELETE FROM blade_role_menu
WHERE menu_id IN (1123598815738681520, 1123598815738681521);

UPDATE blade_menu
SET parent_id = 1123598815738675200,
    sort = 9,
    update_time = date_trunc('second', CURRENT_TIMESTAMP AT TIME ZONE 'UTC')
WHERE id = 1123598815738675332
  AND is_deleted = 0
  AND parent_id = 1123598815738675378;

DELETE FROM blade_menu
WHERE id IN (1123598815738681520, 1123598815738681521);

DROP INDEX IF EXISTS idx_attach_upload_session_pending;
DROP INDEX IF EXISTS ux_attach_upload_session_key;
DROP TABLE IF EXISTS blade_attach_upload_session;

DROP INDEX IF EXISTS idx_attach_tenant_status_id;
ALTER TABLE blade_attach DROP COLUMN IF EXISTS remark;

ALTER TABLE blade_oss
    DROP COLUMN IF EXISTS max_file_size,
    DROP COLUMN IF EXISTS use_path_style,
    DROP COLUMN IF EXISTS public_endpoint;
