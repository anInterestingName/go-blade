ALTER TABLE blade_vpn_subscription
    ADD COLUMN product_id bigint NOT NULL DEFAULT 0 CHECK (product_id >= 0),
    ADD COLUMN service_expires_at bigint NOT NULL DEFAULT 0 CHECK (service_expires_at >= 0),
    ADD COLUMN request_digest varchar(64) COLLATE "C" NOT NULL DEFAULT '',
    ADD COLUMN renewal_subscription_id bigint NULL,
    ADD COLUMN renewal_conversion boolean NOT NULL DEFAULT false,
    ADD COLUMN traffic_state smallint NOT NULL DEFAULT 0 CHECK (traffic_state BETWEEN 0 AND 3),
    ADD COLUMN traffic_next_attempt timestamp(3) without time zone NULL,
    ADD CONSTRAINT ck_vpn_sub_conversion CHECK (NOT renewal_conversion OR renewal_subscription_id IS NOT NULL),
    ADD CONSTRAINT ck_vpn_sub_renewal_period CHECK (
        renewal_subscription_id IS NULL OR
        (source = 'commerce' AND renewal_subscription_id <> id AND product_id > 0 AND
         starts_at > 0 AND expires_at > starts_at AND service_expires_at = 0)
    );

CREATE INDEX idx_vpn_sub_renewal_target ON blade_vpn_subscription
    (tenant_id, renewal_subscription_id, starts_at, id)
    WHERE is_deleted = 0 AND renewal_subscription_id IS NOT NULL;

CREATE INDEX idx_vpn_sub_traffic_due ON blade_vpn_subscription (traffic_next_attempt, id)
    WHERE is_deleted = 0 AND traffic_next_attempt IS NOT NULL;
