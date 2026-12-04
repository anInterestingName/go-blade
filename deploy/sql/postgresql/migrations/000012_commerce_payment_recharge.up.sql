-- 保留历史账本来源及冲正语义，充值分录采用单独的来源。
ALTER TABLE blade_commerce_asset_entry
    DROP CONSTRAINT ck_c_asset_entry_5,
    DROP CONSTRAINT ck_c_asset_entry_6,
    ADD CONSTRAINT ck_c_asset_entry_5 CHECK (
        source_type IN ('MANUAL','REVERSAL','REDEMPTION','RECHARGE','REFUND_HOLD','REFUND_RELEASE')
    ),
    ADD CONSTRAINT ck_c_asset_entry_6 CHECK (
        (source_type IN ('REVERSAL','REFUND_RELEASE')) = (reversal_of_id IS NOT NULL)
    ),
    ADD CONSTRAINT ck_c_asset_entry_recharge_sign CHECK (
        (source_type NOT IN ('RECHARGE','REFUND_RELEASE') OR delta > 0)
        AND (source_type <> 'REFUND_HOLD' OR delta < 0)
    );
CREATE UNIQUE INDEX uq_c_asset_entry_payment_source
    ON blade_commerce_asset_entry (rtrim(tenant_id),source_type,source_id)
    WHERE source_type IN ('RECHARGE','REFUND_HOLD','REFUND_RELEASE');

CREATE FUNCTION blade_commerce_guard_payment_reversal() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    original blade_commerce_asset_entry%ROWTYPE;
BEGIN
    IF NEW.reversal_of_id IS NULL THEN
        RETURN NEW;
    END IF;
    SELECT e.* INTO original FROM blade_commerce_asset_entry AS e
    WHERE e.id = NEW.reversal_of_id AND e.tenant_id = NEW.tenant_id;
    IF NEW.source_type = 'REFUND_RELEASE' THEN
        IF NOT FOUND OR original.source_type <> 'REFUND_HOLD' OR original.account_id <> NEW.account_id
            OR original.source_id <> NEW.source_id OR original.delta::numeric + NEW.delta::numeric <> 0 THEN
            RAISE EXCEPTION 'refund release must reverse its original hold' USING ERRCODE = '23514';
        END IF;
    ELSIF original.source_type IN ('RECHARGE','REFUND_HOLD','REFUND_RELEASE') THEN
        RAISE EXCEPTION 'payment entries use dedicated refund operations' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER guard_payment_reversal
BEFORE INSERT OR UPDATE ON blade_commerce_asset_entry
FOR EACH ROW EXECUTE FUNCTION blade_commerce_guard_payment_reversal();

CREATE TABLE blade_commerce_payment_merchant (
    id bigint PRIMARY KEY CHECK (id > 0),
    channel varchar(16) COLLATE "C" NOT NULL CHECK (channel IN ('ALIPAY','WECHAT','ALLINPAY')),
    merchant_ref varchar(128) COLLATE "C" NOT NULL CHECK (merchant_ref <> '' AND merchant_ref = btrim(merchant_ref)),
    app_ref varchar(128) COLLATE "C" NOT NULL DEFAULT '' CHECK (app_ref = btrim(app_ref)),
    name varchar(100) NOT NULL CHECK (btrim(name) <> ''),
    revision bigint NOT NULL DEFAULT 1 CHECK (revision > 0),
    tenant_id varchar(12) COLLATE "C" NOT NULL CHECK (tenant_id <> '' AND tenant_id = btrim(tenant_id)),
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 2 CHECK (status IN (1,2)),
    is_deleted smallint NOT NULL DEFAULT 0 CHECK (is_deleted = 0),
    UNIQUE (tenant_id,id,channel),
    UNIQUE (tenant_id,channel,merchant_ref,app_ref)
);

CREATE FUNCTION blade_commerce_guard_payment_merchant_identity() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF ROW(NEW.id, NEW.tenant_id, NEW.channel, NEW.merchant_ref, NEW.app_ref)
        IS DISTINCT FROM ROW(OLD.id, OLD.tenant_id, OLD.channel, OLD.merchant_ref, OLD.app_ref) THEN
        RAISE EXCEPTION 'payment merchant identity is immutable' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER guard_payment_merchant_identity
BEFORE UPDATE ON blade_commerce_payment_merchant
FOR EACH ROW EXECUTE FUNCTION blade_commerce_guard_payment_merchant_identity();

CREATE TABLE blade_commerce_payment_credential (
    id bigint PRIMARY KEY CHECK (id > 0),
    merchant_id bigint NOT NULL,
    channel varchar(16) COLLATE "C" NOT NULL,
    version bigint NOT NULL CHECK (version > 0),
    key_id varchar(64) COLLATE "C" NOT NULL CHECK (key_id <> ''),
    ciphertext bytea NOT NULL CHECK (octet_length(ciphertext) > 0),
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    UNIQUE (tenant_id,merchant_id,version),
    FOREIGN KEY (tenant_id,merchant_id,channel) REFERENCES blade_commerce_payment_merchant (tenant_id,id,channel)
);

CREATE TABLE blade_commerce_payment_binding (
    id bigint PRIMARY KEY CHECK (id > 0),
    method varchar(16) COLLATE "C" NOT NULL CHECK (method IN ('ALIPAY','WECHAT')),
    merchant_id bigint NOT NULL,
    channel varchar(16) COLLATE "C" NOT NULL,
    revision bigint NOT NULL DEFAULT 1 CHECK (revision > 0),
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 2 CHECK (status IN (1,2)),
    is_deleted smallint NOT NULL DEFAULT 0 CHECK (is_deleted = 0),
    UNIQUE (tenant_id,method),
    CHECK (channel IN (method,'ALLINPAY')),
    FOREIGN KEY (tenant_id,merchant_id,channel) REFERENCES blade_commerce_payment_merchant (tenant_id,id,channel)
);

CREATE TABLE blade_commerce_recharge_package (
    id bigint PRIMARY KEY CHECK (id > 0),
    name varchar(100) NOT NULL CHECK (btrim(name) <> ''),
    amount_fen bigint NOT NULL CHECK (amount_fen > 0),
    points bigint NOT NULL CHECK (points > 0),
    sort integer NOT NULL DEFAULT 0 CHECK (sort >= 0),
    revision bigint NOT NULL DEFAULT 1 CHECK (revision > 0),
    tenant_id varchar(12) COLLATE "C" NOT NULL CHECK (tenant_id <> '' AND tenant_id = btrim(tenant_id)),
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 2 CHECK (status IN (1,2)),
    is_deleted smallint NOT NULL DEFAULT 0 CHECK (is_deleted = 0),
    UNIQUE (tenant_id,id)
);
CREATE INDEX ix_c_recharge_package_list ON blade_commerce_recharge_package (tenant_id,status,sort,id);

CREATE TABLE blade_commerce_recharge_order (
    id bigint PRIMARY KEY CHECK (id > 0),
    buyer_id bigint NOT NULL CHECK (buyer_id > 0),
    buyer_dept_id bigint NOT NULL DEFAULT 0 CHECK (buyer_dept_id >= 0),
    account_id bigint NOT NULL,
    request_id varchar(128) COLLATE "C" NOT NULL CHECK (request_id ~ '^[A-Za-z0-9_-]{16,128}$'),
    request_hash bytea NOT NULL CHECK (octet_length(request_hash) = 32),
    package_id bigint NOT NULL,
    package_revision bigint NOT NULL CHECK (package_revision > 0),
    package_name varchar(100) NOT NULL CHECK (btrim(package_name) <> ''),
    amount_fen bigint NOT NULL CHECK (amount_fen > 0),
    currency varchar(3) COLLATE "C" NOT NULL DEFAULT 'CNY' CHECK (currency = 'CNY'),
    points bigint NOT NULL CHECK (points > 0),
    credit_state varchar(16) COLLATE "C" NOT NULL DEFAULT 'UNPAID'
        CHECK (credit_state IN ('UNPAID','PENDING','CREDITED','REFUND_HELD','CANCELLED')),
    credit_entry_id bigint,
    credit_failure_code varchar(64) COLLATE "C" NOT NULL DEFAULT '',
    next_credit_at timestamp(3) without time zone,
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_dept bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    status smallint NOT NULL DEFAULT 1 CHECK (status = 1),
    is_deleted smallint NOT NULL DEFAULT 0 CHECK (is_deleted = 0),
    UNIQUE (tenant_id,id),
    UNIQUE (tenant_id,buyer_id,request_id),
    UNIQUE (tenant_id,credit_entry_id),
    CHECK ((credit_state = 'CREDITED') = (credit_entry_id IS NOT NULL)),
    FOREIGN KEY (tenant_id,account_id) REFERENCES blade_commerce_asset_account (tenant_id,id),
    FOREIGN KEY (tenant_id,package_id) REFERENCES blade_commerce_recharge_package (tenant_id,id),
    FOREIGN KEY (tenant_id,credit_entry_id) REFERENCES blade_commerce_asset_entry (tenant_id,id)
);
CREATE INDEX ix_c_recharge_order_buyer ON blade_commerce_recharge_order (tenant_id,buyer_id,create_time DESC,id DESC);
CREATE INDEX ix_c_recharge_order_admin ON blade_commerce_recharge_order (tenant_id,create_time DESC,id DESC);
CREATE INDEX ix_c_recharge_order_credit ON blade_commerce_recharge_order (next_credit_at,id) WHERE credit_state = 'PENDING';

CREATE TABLE blade_commerce_payment_order (
    id bigint PRIMARY KEY CHECK (id > 0),
    recharge_id bigint NOT NULL,
    merchant_id bigint NOT NULL,
    channel varchar(16) COLLATE "C" NOT NULL,
    merchant_revision bigint NOT NULL CHECK (merchant_revision > 0),
    credential_version bigint NOT NULL,
    method varchar(16) COLLATE "C" NOT NULL CHECK (method IN ('ALIPAY','WECHAT')),
    terminal varchar(8) COLLATE "C" NOT NULL CHECK (terminal IN ('DESKTOP','MOBILE')),
    merchant_order_no varchar(32) COLLATE "C" NOT NULL UNIQUE CHECK (merchant_order_no ~ '^[A-Za-z0-9_-]{1,32}$'),
    channel_trade_no varchar(128) COLLATE "C" CHECK (channel_trade_no <> '' AND channel_trade_no = btrim(channel_trade_no)),
    state varchar(16) COLLATE "C" NOT NULL DEFAULT 'CREATED' CHECK (state IN ('CREATED','UNKNOWN','PENDING','PAID','CLOSED')),
    paid_at timestamp(3) without time zone,
    expires_at timestamp(3) without time zone NOT NULL,
    next_check_at timestamp(3) without time zone,
    checkout_kind varchar(8) COLLATE "C" CHECK (checkout_kind IN ('QR','REDIRECT')),
    checkout_value text CHECK (octet_length(checkout_value) BETWEEN 1 AND 4096),
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_time timestamp(3) without time zone NOT NULL,
    update_time timestamp(3) without time zone NOT NULL,
    UNIQUE (tenant_id,id,merchant_id),
    UNIQUE (tenant_id,recharge_id),
    UNIQUE (tenant_id,merchant_id,channel_trade_no),
    CHECK (channel IN (method,'ALLINPAY')),
    CHECK ((state = 'PAID') = (channel_trade_no IS NOT NULL AND paid_at IS NOT NULL)),
    CHECK ((channel_trade_no IS NULL) = (paid_at IS NULL)),
    CHECK ((checkout_kind IS NULL) = (checkout_value IS NULL)),
    FOREIGN KEY (tenant_id,recharge_id) REFERENCES blade_commerce_recharge_order (tenant_id,id),
    FOREIGN KEY (tenant_id,merchant_id,channel) REFERENCES blade_commerce_payment_merchant (tenant_id,id,channel),
    FOREIGN KEY (tenant_id,merchant_id,credential_version) REFERENCES blade_commerce_payment_credential (tenant_id,merchant_id,version)
);
CREATE INDEX ix_c_payment_order_check ON blade_commerce_payment_order (next_check_at,id) WHERE state IN ('CREATED','UNKNOWN','PENDING');

CREATE TABLE blade_commerce_payment_refund (
    id bigint PRIMARY KEY CHECK (id > 0),
    payment_id bigint NOT NULL,
    merchant_id bigint NOT NULL,
    request_id varchar(128) COLLATE "C" NOT NULL CHECK (request_id ~ '^[A-Za-z0-9_-]{16,128}$'),
    reason varchar(500) NOT NULL CHECK (btrim(reason) <> ''),
    merchant_refund_no varchar(32) COLLATE "C" NOT NULL UNIQUE CHECK (merchant_refund_no ~ '^[A-Za-z0-9_-]{1,32}$'),
    channel_refund_no varchar(128) COLLATE "C" CHECK (channel_refund_no <> '' AND channel_refund_no = btrim(channel_refund_no)),
    state varchar(16) COLLATE "C" NOT NULL CHECK (state IN ('NEEDS_REVIEW','PENDING','UNKNOWN','SUCCEEDED','RESTORE_PENDING','FAILED')),
    hold_entry_id bigint,
    release_entry_id bigint,
    failure_code varchar(64) COLLATE "C" NOT NULL DEFAULT '',
    refunded_at timestamp(3) without time zone,
    next_check_at timestamp(3) without time zone,
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_user bigint NOT NULL DEFAULT 0,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    UNIQUE (tenant_id,payment_id,request_id),
    UNIQUE (tenant_id,merchant_id,channel_refund_no),
    UNIQUE (tenant_id,hold_entry_id),
    UNIQUE (tenant_id,release_entry_id),
    CHECK ((state = 'SUCCEEDED') = (refunded_at IS NOT NULL)),
    CHECK ((state = 'FAILED' AND hold_entry_id IS NOT NULL) = (release_entry_id IS NOT NULL)),
    CHECK (state <> 'RESTORE_PENDING' OR hold_entry_id IS NOT NULL),
    CHECK (state <> 'NEEDS_REVIEW' OR hold_entry_id IS NULL),
    FOREIGN KEY (tenant_id,payment_id,merchant_id) REFERENCES blade_commerce_payment_order (tenant_id,id,merchant_id),
    FOREIGN KEY (tenant_id,hold_entry_id) REFERENCES blade_commerce_asset_entry (tenant_id,id),
    FOREIGN KEY (tenant_id,release_entry_id) REFERENCES blade_commerce_asset_entry (tenant_id,id)
);
CREATE UNIQUE INDEX uq_c_payment_refund_active ON blade_commerce_payment_refund (tenant_id,payment_id) WHERE state <> 'FAILED';
CREATE INDEX ix_c_payment_refund_check ON blade_commerce_payment_refund (next_check_at,id) WHERE state IN ('PENDING','UNKNOWN','RESTORE_PENDING');

CREATE TABLE blade_commerce_payment_discrepancy (
    id bigint PRIMARY KEY CHECK (id > 0),
    merchant_id bigint NOT NULL,
    channel varchar(16) COLLATE "C" NOT NULL,
    payment_id bigint,
    kind varchar(32) COLLATE "C" NOT NULL CHECK (kind IN ('UNMATCHED_PAYMENT','AMOUNT_MISMATCH','DUPLICATE_TRADE','CREDIT_PENDING','REFUND_MISMATCH','REFUND_STALLED')),
    reference varchar(128) COLLATE "C" NOT NULL CHECK (btrim(reference) <> ''),
    state varchar(8) COLLATE "C" NOT NULL DEFAULT 'OPEN' CHECK (state IN ('OPEN','RESOLVED')),
    resolution varchar(500) NOT NULL DEFAULT '',
    tenant_id varchar(12) COLLATE "C" NOT NULL,
    create_time timestamp(3) without time zone NOT NULL,
    update_user bigint NOT NULL DEFAULT 0,
    update_time timestamp(3) without time zone NOT NULL,
    UNIQUE (tenant_id,merchant_id,kind,reference),
    CHECK ((state = 'RESOLVED') = (btrim(resolution) <> '')),
    FOREIGN KEY (tenant_id,merchant_id,channel) REFERENCES blade_commerce_payment_merchant (tenant_id,id,channel),
    FOREIGN KEY (tenant_id,payment_id,merchant_id) REFERENCES blade_commerce_payment_order (tenant_id,id,merchant_id)
);
CREATE INDEX ix_c_payment_discrepancy_list ON blade_commerce_payment_discrepancy (tenant_id,state,update_time DESC,id DESC);
