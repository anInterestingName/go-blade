-- 000036_be09_cleanup_and_reconcile.down.sql
-- 回滚 000036 新增索引与 reconciled_at 列。

DROP INDEX IF EXISTS ix_c_payment_refund_reconcile_recheck;
DROP INDEX IF EXISTS ix_c_payment_refund_unreconciled;
DROP INDEX IF EXISTS ix_c_payment_order_reconcile_recheck;
DROP INDEX IF EXISTS ix_c_payment_order_unreconciled;

ALTER TABLE blade_commerce_payment_refund
    DROP COLUMN IF EXISTS reconciled_at;

ALTER TABLE blade_commerce_payment_order
    DROP COLUMN IF EXISTS reconciled_at;

DROP INDEX IF EXISTS idx_user_role_ids_gin;
DROP INDEX IF EXISTS ix_desk_inbox_cleanup;
DROP INDEX IF EXISTS idx_report_design_session_expires;
DROP INDEX IF EXISTS idx_auth_email_rate_expires;
DROP INDEX IF EXISTS idx_auth_email_code_expires;
