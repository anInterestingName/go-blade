-- NULL 保留既有发布版本和已受理任务的授权语义。
ALTER TABLE blade_vpn_plan_version ADD COLUMN inbound_scope JSONB;
ALTER TABLE blade_vpn_subscription ADD COLUMN inbound_tags JSONB;
