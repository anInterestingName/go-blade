-- 000036_be09_cleanup_and_reconcile.up.sql
-- PERF-BE-09: 补齐 auth/desk/report 过期清理索引与 blade_user 角色 GIN 索引；
-- 为 blade_commerce_payment_order 与 blade_commerce_payment_refund 新增 reconciled_at 列及未对账/低频复核部分复合索引。

-- ============================================================================
-- 1. 过期清理与高频查询索引（auth / report / desk / system）
-- ============================================================================

CREATE INDEX IF NOT EXISTS idx_auth_email_code_expires
    ON blade_auth_email_code (expires_at);

CREATE INDEX IF NOT EXISTS idx_auth_email_rate_expires
    ON blade_auth_email_rate (expires_at);

CREATE INDEX IF NOT EXISTS idx_report_design_session_expires
    ON blade_report_design_session (expires_at);

CREATE INDEX IF NOT EXISTS ix_desk_inbox_cleanup
    ON blade_desk_inbox (create_time, id)
    WHERE is_deleted = 0 AND is_read = true AND action_status <> 'OPEN';

CREATE INDEX IF NOT EXISTS idx_user_role_ids_gin
    ON blade_user USING GIN (string_to_array(role_id, ','))
    WHERE is_deleted = 0 AND role_id <> '';

-- ============================================================================
-- 2. 支付订单与退款单新增 reconciled_at 及部分复合索引
-- ============================================================================

ALTER TABLE blade_commerce_payment_order
    ADD COLUMN IF NOT EXISTS reconciled_at timestamp(3) without time zone NULL DEFAULT NULL;

ALTER TABLE blade_commerce_payment_refund
    ADD COLUMN IF NOT EXISTS reconciled_at timestamp(3) without time zone NULL DEFAULT NULL;

CREATE INDEX IF NOT EXISTS ix_c_payment_order_unreconciled
    ON blade_commerce_payment_order (tenant_id, merchant_id, paid_at, id)
    WHERE state = 'PAID' AND reconciled_at IS NULL;

CREATE INDEX IF NOT EXISTS ix_c_payment_order_reconcile_recheck
    ON blade_commerce_payment_order (tenant_id, merchant_id, reconciled_at, paid_at, id)
    WHERE state = 'PAID' AND reconciled_at IS NOT NULL;

CREATE INDEX IF NOT EXISTS ix_c_payment_refund_unreconciled
    ON blade_commerce_payment_refund (tenant_id, merchant_id, refunded_at, id)
    WHERE state = 'SUCCEEDED' AND reconciled_at IS NULL;

CREATE INDEX IF NOT EXISTS ix_c_payment_refund_reconcile_recheck
    ON blade_commerce_payment_refund (tenant_id, merchant_id, reconciled_at, refunded_at, id)
    WHERE state = 'SUCCEEDED' AND reconciled_at IS NOT NULL;
