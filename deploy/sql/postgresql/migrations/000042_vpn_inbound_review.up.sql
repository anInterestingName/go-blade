-- 目录修订号在标签、协议、传输或安全属性变更时更新。默认要求刷新后再核对。
ALTER TABLE blade_vpn_panel
    ADD COLUMN inbound_revision BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN inbound_sales_managed BOOLEAN NOT NULL DEFAULT FALSE;

ALTER TABLE blade_vpn_panel_inbound
    ADD COLUMN reappeared BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN isolated_revision BIGINT NOT NULL DEFAULT 0;

-- 复用租户账户操作表与原有在途互斥。存量管理操作不含核对数据。
ALTER TABLE blade_vpn_account_operation ADD COLUMN inbound_review JSONB;
ALTER TABLE blade_vpn_subscription
    ADD COLUMN inbound_adopted BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN inbound_order_mapping JSONB;

CREATE INDEX idx_vpn_inbound_review_history ON blade_vpn_account_operation (panel_key, id)
    WHERE action = 'inbounds' AND is_deleted = 0;
CREATE INDEX idx_vpn_inbound_review_account ON blade_vpn_account_operation (panel_key, account_id, update_time)
    WHERE action = 'inbounds' AND is_deleted = 0 AND status = 4;
