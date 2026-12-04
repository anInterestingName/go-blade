-- 为支付商户表增加可选覆盖的异步通知地址字段（空字符串表示沿用租户全局回调域名拼接默认地址）
ALTER TABLE blade_commerce_payment_merchant
    ADD COLUMN IF NOT EXISTS notify_url varchar(256) NOT NULL DEFAULT ''
        CONSTRAINT chk_blade_commerce_payment_merchant_notify_url
            CHECK (notify_url = btrim(notify_url) AND (notify_url = '' OR notify_url LIKE 'https://%'));

COMMENT ON COLUMN blade_commerce_payment_merchant.notify_url IS '商户可选覆盖的 HTTPS 支付异步通知地址，空字符串表示使用租户回调域名自动拼接默认地址';
