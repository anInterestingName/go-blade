-- 重新排队旧版已确认未交付的订单，由商城按原扣款补记退款。
UPDATE blade_commerce_fulfillment_task AS t
SET next_attempt = (CURRENT_TIMESTAMP AT TIME ZONE 'UTC')::timestamp(3)
WHERE t.state = 4 AND t.failure_code <> '' AND t.resource_id = '' AND t.next_attempt IS NULL
  AND EXISTS (
    SELECT 1 FROM blade_commerce_settlement AS s
    WHERE s.tenant_id = t.tenant_id AND s.order_id = t.order_id
      AND NOT EXISTS (
        SELECT 1 FROM blade_commerce_asset_entry AS e
        WHERE e.tenant_id = s.tenant_id AND e.reversal_of_id = s.asset_entry_id
          AND e.source_type = 'REVERSAL' AND e.source_id = t.id AND e.delta = s.amount
      )
  );
