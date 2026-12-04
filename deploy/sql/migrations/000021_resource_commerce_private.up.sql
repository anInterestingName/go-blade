-- 附件用途与不可变私有资料版本；既有记录保留general用途，不猜测历史归属。
ALTER TABLE blade_attach
  ADD COLUMN purpose VARCHAR(32) NOT NULL DEFAULT 'general' AFTER storage_fingerprint,
  ADD COLUMN resource_version VARCHAR(64) NOT NULL DEFAULT '' AFTER purpose,
  ADD COLUMN content_sha256 CHAR(64) NOT NULL DEFAULT '' AFTER resource_version,
  ADD KEY ix_attach_purpose (tenant_id,purpose,is_deleted,id),
  ADD CONSTRAINT ck_attach_purpose CHECK (purpose IN ('general','public_cover','commerce_private')),
  ADD CONSTRAINT ck_attach_private_version CHECK (purpose <> 'commerce_private' OR (CHAR_LENGTH(resource_version) > 0 AND CHAR_LENGTH(content_sha256) = 64)),
  CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin,
  ENGINE=InnoDB;
