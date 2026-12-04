-- 存量账户写入全部使用 HK。增加持久化目标，保留旧调用及既有幂等键。
ALTER TABLE `blade_vpn_account_operation`
  ADD COLUMN `panel_key` VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'hk' AFTER `account_id`,
  ADD KEY `idx_vpn_operation_panel_active` (`panel_key`, `status`, `is_deleted`);
