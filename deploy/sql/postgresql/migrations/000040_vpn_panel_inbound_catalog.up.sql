-- 面板为平台全局配置。目录身份按面板、协议与区分大小写的原始标签永久保留。
ALTER TABLE blade_vpn_panel
    ADD COLUMN inbound_synced_at TIMESTAMP(3) WITHOUT TIME ZONE,
    ADD COLUMN inbound_attempted_at TIMESTAMP(3) WITHOUT TIME ZONE,
    ADD COLUMN inbound_sync_ok BOOLEAN NOT NULL DEFAULT FALSE;

CREATE TABLE blade_vpn_panel_inbound (
    id BIGINT PRIMARY KEY,
    panel_id BIGINT NOT NULL,
    protocol VARCHAR(32) COLLATE "C" NOT NULL,
    tag VARCHAR(255) COLLATE "C" NOT NULL,
    transport VARCHAR(32) NOT NULL,
    security VARCHAR(32) NOT NULL,
    missing BOOLEAN NOT NULL DEFAULT FALSE,
    create_user BIGINT NOT NULL DEFAULT 0,
    create_dept BIGINT NOT NULL DEFAULT 0,
    create_time TIMESTAMP(3) WITHOUT TIME ZONE NOT NULL,
    update_user BIGINT NOT NULL DEFAULT 0,
    update_time TIMESTAMP(3) WITHOUT TIME ZONE NOT NULL,
    status SMALLINT NOT NULL DEFAULT 1,
    is_deleted SMALLINT NOT NULL DEFAULT 0
);

CREATE UNIQUE INDEX uk_vpn_panel_inbound_identity ON blade_vpn_panel_inbound (panel_id, protocol, tag);
