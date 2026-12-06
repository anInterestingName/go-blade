-- 1. 扩展支付商户表：支持 EPAY_V2，允许 EPAY 与 EPAY_V2 按商户实例开启退款，保留双开关联动约束。
ALTER TABLE blade_commerce_payment_merchant
    DROP CONSTRAINT blade_commerce_payment_merchant_channel_check,
    DROP CONSTRAINT blade_commerce_payment_merchant_gateway_check,
    DROP CONSTRAINT ck_c_payment_merchant_refund_policy,
    ADD CONSTRAINT blade_commerce_payment_merchant_channel_check
        CHECK (channel IN ('ALIPAY', 'WECHAT', 'ALLINPAY', 'EPAY', 'EPAY_V2')),
    ADD CONSTRAINT blade_commerce_payment_merchant_gateway_check
        CHECK ((channel IN ('EPAY', 'EPAY_V2')) = (gateway_url <> '')),
    ADD CONSTRAINT ck_c_payment_merchant_refund_policy
        CHECK (NOT allow_user_refund OR allow_refund);

-- 2. 扩展支付方式绑定与支付单表的渠道校验约束。
ALTER TABLE blade_commerce_payment_binding
    DROP CONSTRAINT blade_commerce_payment_binding_check,
    ADD CONSTRAINT blade_commerce_payment_binding_check
        CHECK (channel IN (method, 'ALLINPAY', 'EPAY', 'EPAY_V2'));

ALTER TABLE blade_commerce_payment_order
    DROP CONSTRAINT blade_commerce_payment_order_channel_method_check,
    ADD CONSTRAINT blade_commerce_payment_order_channel_method_check
        CHECK (channel IN (method, 'ALLINPAY', 'EPAY', 'EPAY_V2'));

-- 3. 扩展充值退款单表：新增 MANUAL_CONFIRM 状态与人工核实结案审计字段。
ALTER TABLE blade_commerce_payment_refund
    ADD COLUMN manual_resolved_by bigint NULL DEFAULT NULL,
    ADD COLUMN manual_resolved_at timestamp(3) without time zone NULL DEFAULT NULL,
    ADD COLUMN manual_resolution_note varchar(500) NOT NULL DEFAULT '',
    DROP CONSTRAINT ck_c_payment_refund_state,
    ADD CONSTRAINT ck_c_payment_refund_state CHECK (
        state IN ('PENDING_REVIEW', 'REJECTED', 'CANCELLED', 'NEEDS_REVIEW', 'PENDING', 'UNKNOWN', 'MANUAL_CONFIRM', 'RESTORE_PENDING', 'SUCCEEDED', 'FAILED')
    ),
    ADD CONSTRAINT ck_c_payment_refund_manual_confirm CHECK (
        state <> 'MANUAL_CONFIRM' OR (next_check_at IS NULL AND hold_mode IN ('POINTS', 'CREDIT_PAUSE'))
    ),
    ADD CONSTRAINT ck_c_payment_refund_manual_resolve CHECK (
        ((manual_resolved_by IS NULL) = (manual_resolved_at IS NULL))
        AND ((manual_resolved_at IS NULL) = (btrim(manual_resolution_note) = ''))
        AND (manual_resolved_at IS NULL OR state IN ('SUCCEEDED', 'FAILED'))
    );

CREATE INDEX ix_c_payment_refund_manual_confirm
    ON blade_commerce_payment_refund (tenant_id, create_time DESC, id DESC)
    WHERE state = 'MANUAL_CONFIRM';
