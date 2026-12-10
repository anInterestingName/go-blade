-- 000037_be09_index_and_role_whitespace_fix.down.sql
-- 将对账复核部分复合索引还原为 000036 定义（blade_user.role_id 空白清洗为幂等规范化，回滚保持清洗后状态）。

DROP INDEX IF EXISTS idx_user_tenant_update_time_id;

DROP INDEX IF EXISTS ix_c_payment_refund_reconcile_recheck;
CREATE INDEX IF NOT EXISTS ix_c_payment_refund_reconcile_recheck
    ON blade_commerce_payment_refund (tenant_id, merchant_id, reconciled_at, refunded_at, id)
    WHERE state = 'SUCCEEDED' AND reconciled_at IS NOT NULL;

DROP INDEX IF EXISTS ix_c_payment_order_reconcile_recheck;
CREATE INDEX IF NOT EXISTS ix_c_payment_order_reconcile_recheck
    ON blade_commerce_payment_order (tenant_id, merchant_id, reconciled_at, paid_at, id)
    WHERE state = 'PAID' AND reconciled_at IS NOT NULL;
