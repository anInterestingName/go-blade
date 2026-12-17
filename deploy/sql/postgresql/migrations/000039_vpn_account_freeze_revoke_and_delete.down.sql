-- 000039_vpn_account_freeze_revoke_and_delete.down.sql
-- 回滚 000039 新增的按钮菜单授权、局部索引和冻结扩展列。

DELETE FROM blade_role_menu
WHERE menu_id = 1123598815738681530;

DELETE FROM blade_menu
WHERE id = 1123598815738681530;

DROP INDEX IF EXISTS idx_vpn_account_frozen;

ALTER TABLE blade_vpn_account_operation
    DROP COLUMN IF EXISTS prev_freeze_reason,
    DROP COLUMN IF EXISTS prev_frozen;

ALTER TABLE blade_vpn_account
    DROP COLUMN IF EXISTS freeze_reason,
    DROP COLUMN IF EXISTS frozen;
