-- 000037_be09_index_and_role_whitespace_fix.up.sql
-- 修复 blade_user.role_id 历史逗号分隔字符串内残留空白，防止 PostgreSQL string_to_array 与 GIN 索引语义失配；
-- 重建支付订单与退款单对账复核部分复合索引，调整列序为 (tenant_id, merchant_id, paid_at/refunded_at, reconciled_at, id)。

UPDATE blade_user
SET role_id = array_to_string(
    array_remove(
        ARRAY(
            SELECT btrim(elem, E' \t\r\n\f\v')
            FROM unnest(string_to_array(role_id COLLATE "C", ',')) AS elem
        ),
        ''
    ),
    ','
)
WHERE role_id COLLATE "C" ~ '[[:space:]]';

DROP INDEX IF EXISTS ix_c_payment_order_reconcile_recheck;
CREATE INDEX IF NOT EXISTS ix_c_payment_order_reconcile_recheck
    ON blade_commerce_payment_order (tenant_id, merchant_id, paid_at, reconciled_at, id)
    WHERE state = 'PAID' AND reconciled_at IS NOT NULL;

DROP INDEX IF EXISTS ix_c_payment_refund_reconcile_recheck;
CREATE INDEX IF NOT EXISTS ix_c_payment_refund_reconcile_recheck
    ON blade_commerce_payment_refund (tenant_id, merchant_id, refunded_at, reconciled_at, id)
    WHERE state = 'SUCCEEDED' AND reconciled_at IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_user_tenant_update_time_id
    ON blade_user (tenant_id, update_time, id)
    WHERE is_deleted = 0;
