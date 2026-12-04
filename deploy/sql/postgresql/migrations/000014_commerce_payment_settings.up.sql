ALTER TABLE blade_commerce_payment_merchant
    ADD COLUMN gateway_url varchar(512) NOT NULL DEFAULT '',
    DROP CONSTRAINT blade_commerce_payment_merchant_channel_check,
    ADD CONSTRAINT blade_commerce_payment_merchant_channel_check CHECK (channel IN ('ALIPAY','WECHAT','ALLINPAY','EPAY')),
    ADD CONSTRAINT blade_commerce_payment_merchant_gateway_check CHECK ((channel = 'EPAY') = (gateway_url <> ''));

CREATE OR REPLACE FUNCTION blade_commerce_guard_payment_merchant_identity() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF ROW(NEW.id, NEW.tenant_id, NEW.channel, NEW.merchant_ref, NEW.app_ref, NEW.gateway_url)
        IS DISTINCT FROM ROW(OLD.id, OLD.tenant_id, OLD.channel, OLD.merchant_ref, OLD.app_ref, OLD.gateway_url) THEN
        RAISE EXCEPTION 'payment merchant identity is immutable' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

ALTER TABLE blade_commerce_payment_binding
    DROP CONSTRAINT blade_commerce_payment_binding_check,
    ADD CONSTRAINT blade_commerce_payment_binding_check CHECK (channel IN (method,'ALLINPAY','EPAY'));
ALTER TABLE blade_commerce_payment_order
    DROP CONSTRAINT blade_commerce_payment_order_check,
    ADD CONSTRAINT blade_commerce_payment_order_channel_method_check CHECK (channel IN (method,'ALLINPAY','EPAY'));

CREATE TABLE blade_commerce_payment_address (
    id bigint PRIMARY KEY CHECK (id > 0),
    notify_origin varchar(512) NOT NULL,
    return_url varchar(1024) NOT NULL DEFAULT '',
    revision bigint NOT NULL DEFAULT 1 CHECK (revision > 0),
    tenant_id varchar(12) COLLATE "C" NOT NULL UNIQUE CHECK (tenant_id <> '' AND tenant_id = btrim(tenant_id)),
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 1 CHECK (status = 1),
    is_deleted smallint NOT NULL DEFAULT 0 CHECK (is_deleted = 0)
);

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted)
VALUES (1123598815738681408,1123598815738681000,'commercePaymentSettings','支付设置','/commerce/payment-settings','views/commerce/payment-settings','el-icon-Setting',8,1,'',1,0);

UPDATE blade_menu SET parent_id = 1123598815738681408 WHERE id IN (1123598815738681401,1123598815738681402);

-- 保留已获支付配置权限角色的菜单可达性。父级商城菜单和精确动作继续受原角色约束。
INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738740000::bigint + row_number() OVER (ORDER BY role_id), role_id, 1123598815738681408
FROM (SELECT DISTINCT role_id FROM blade_role_menu WHERE menu_id IN (1123598815738681401,1123598815738681402)) AS roles;
