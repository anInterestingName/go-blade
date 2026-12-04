-- 发布前暂停所有 VPN 写入并排空已受理开户。重复归属需由运营核对后处理。
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM (
            SELECT tenant_id COLLATE "C", owner_user_id FROM blade_vpn_account WHERE is_deleted = 0
            UNION ALL
            SELECT tenant_id COLLATE "C", owner_user_id FROM blade_vpn_account_operation
            WHERE is_deleted = 0 AND action = 'create' AND status IN (1, 2, 3)
            UNION ALL
            SELECT tenant_id, owner_user_id FROM blade_vpn_subscription
            WHERE is_deleted = 0 AND status BETWEEN 1 AND 4
        ) AS ownership
        GROUP BY tenant_id, owner_user_id HAVING count(*) > 1
    ) THEN
        RAISE EXCEPTION 'Conflicting VPN account bindings or pending creations. Reconcile owners before migrating.'
            USING ERRCODE = 'check_violation';
    END IF;
END
$$;

CREATE UNIQUE INDEX uk_vpn_account_owner
    ON blade_vpn_account (tenant_id COLLATE "C", owner_user_id) WHERE is_deleted = 0;

ALTER TABLE blade_vpn_subscription
    ADD COLUMN vpn_account_id bigint REFERENCES blade_vpn_account (id),
    ADD COLUMN usage_baseline bigint NOT NULL DEFAULT 0 CHECK (usage_baseline >= 0);

UPDATE blade_vpn_subscription AS sub
SET vpn_account_id = account.id
FROM blade_vpn_account AS account
WHERE sub.status = 5 AND account.id = sub.id
  AND account.tenant_id COLLATE "C" = sub.tenant_id
  AND account.owner_user_id = sub.owner_user_id;

ALTER TABLE blade_vpn_subscription ADD CONSTRAINT ck_vpn_sub_delivered_account
    CHECK (status <> 5 OR vpn_account_id IS NOT NULL);

CREATE INDEX idx_vpn_sub_account_period
    ON blade_vpn_subscription (tenant_id, vpn_account_id, starts_at DESC, id DESC)
    WHERE is_deleted = 0 AND vpn_account_id IS NOT NULL;

CREATE INDEX idx_vpn_operation_pending_owner
    ON blade_vpn_account_operation (tenant_id COLLATE "C", owner_user_id)
    WHERE is_deleted = 0 AND action = 'create' AND status IN (1, 2, 3);
