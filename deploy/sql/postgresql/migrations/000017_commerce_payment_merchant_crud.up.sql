CREATE OR REPLACE FUNCTION blade_commerce_guard_payment_merchant_identity() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF ROW(NEW.id, NEW.tenant_id, NEW.channel)
        IS DISTINCT FROM ROW(OLD.id, OLD.tenant_id, OLD.channel) THEN
        RAISE EXCEPTION 'payment merchant channel identity is immutable' USING ERRCODE = '23514';
    END IF;

    IF ROW(NEW.merchant_ref, NEW.app_ref, NEW.gateway_url)
        IS DISTINCT FROM ROW(OLD.merchant_ref, OLD.app_ref, OLD.gateway_url) THEN
        IF EXISTS (
            SELECT 1 FROM blade_commerce_payment_order
            WHERE tenant_id = OLD.tenant_id AND merchant_id = OLD.id
        ) OR EXISTS (
            SELECT 1 FROM blade_commerce_payment_discrepancy
            WHERE tenant_id = OLD.tenant_id AND merchant_id = OLD.id
        ) THEN
            RAISE EXCEPTION 'payment merchant identity is locked after transactions exist' USING ERRCODE = '23514';
        END IF;
    END IF;

    RETURN NEW;
END;
$$;
