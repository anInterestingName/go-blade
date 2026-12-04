-- Payment UX v2：自定义金额充值规则、档位角标、支付方式排序与自定义金额充值订单约束。

CREATE TABLE blade_commerce_custom_recharge_policy (
    id bigint PRIMARY KEY CHECK (id > 0),
    points_per_yuan bigint NOT NULL CHECK (points_per_yuan >= 1 AND points_per_yuan <= 10000000),
    min_amount_fen bigint NOT NULL CHECK (min_amount_fen >= 100),
    max_amount_fen bigint NOT NULL CHECK (max_amount_fen >= min_amount_fen AND max_amount_fen <= 100000000),
    integer_yuan_only boolean NOT NULL DEFAULT true,
    apply_tier_bonus boolean NOT NULL DEFAULT true,
    quick_amounts_fen text COLLATE "C" NOT NULL DEFAULT '[2000,5000,20000]',
    revision bigint NOT NULL DEFAULT 1 CHECK (revision > 0),
    tenant_id varchar(12) COLLATE "C" NOT NULL UNIQUE CHECK (tenant_id <> '' AND tenant_id = btrim(tenant_id)),
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 2 CHECK (status IN (1,2)),
    is_deleted smallint NOT NULL DEFAULT 0 CHECK (is_deleted = 0)
);

ALTER TABLE blade_commerce_recharge_package
    ADD COLUMN badge varchar(32) NOT NULL DEFAULT '' CHECK (badge = btrim(badge));

ALTER TABLE blade_commerce_payment_binding
    ADD COLUMN sort integer NOT NULL DEFAULT 0 CHECK (sort >= 0);

ALTER TABLE blade_commerce_recharge_order
    ADD COLUMN pricing_mode varchar(16) COLLATE "C" NOT NULL DEFAULT 'PACKAGE'
        CHECK (pricing_mode IN ('PACKAGE','CUSTOM')),
    ALTER COLUMN package_id DROP NOT NULL,
    DROP CONSTRAINT blade_commerce_recharge_order_package_revision_check,
    ADD CONSTRAINT blade_commerce_recharge_order_package_revision_check CHECK (package_revision >= 0),
    ADD COLUMN custom_policy_revision bigint NOT NULL DEFAULT 0 CHECK (custom_policy_revision >= 0),
    ADD COLUMN bonus_points bigint NOT NULL DEFAULT 0,
    ADD CONSTRAINT blade_commerce_recharge_order_bonus_points_check CHECK (bonus_points >= 0 AND bonus_points < points),
    ADD CONSTRAINT blade_commerce_recharge_order_pricing_package_id_check CHECK ((pricing_mode = 'PACKAGE') = (package_id IS NOT NULL)),
    ADD CONSTRAINT blade_commerce_recharge_order_pricing_package_rev_check CHECK ((pricing_mode = 'PACKAGE') = (package_revision > 0)),
    ADD CONSTRAINT blade_commerce_recharge_order_pricing_custom_rev_check CHECK ((pricing_mode = 'CUSTOM') = (custom_policy_revision > 0));
