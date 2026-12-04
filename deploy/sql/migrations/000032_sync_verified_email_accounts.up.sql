-- 只迁移当前仍有效且全站无冲突的已验证邮箱。
-- 未验证、重复或冲突的存量账号由部署人员核验后迁移，保留用户 ID 和权限。
UPDATE blade_user u
JOIN blade_auth_email_binding b ON b.user_id = u.id AND b.tenant_id = u.tenant_id AND b.profile_revision = u.email_revision
LEFT JOIN blade_user other_user ON other_user.id <> u.id AND other_user.is_deleted = 0
  AND (other_user.active_email = LOWER(TRIM(b.email)) OR other_user.active_account = LOWER(TRIM(b.email)))
SET u.account = LOWER(TRIM(b.email)), u.email = LOWER(TRIM(b.email)),
    u.security_revision = u.security_revision + 1, u.update_user = 0, u.update_time = CURRENT_TIMESTAMP
WHERE u.is_deleted = 0 AND other_user.id IS NULL AND TRIM(b.email) <> ''
  AND NOT EXISTS (
      SELECT 1 FROM blade_auth_email_binding candidate
      WHERE candidate.email = b.email AND candidate.tenant_id <> b.tenant_id
  )
  AND (BINARY u.account <> BINARY LOWER(TRIM(b.email)) OR BINARY COALESCE(u.email, '') <> BINARY LOWER(TRIM(b.email)));
-- 操作日志快照使用相同的账号长度，避免长邮箱导致日志落库失败。
ALTER TABLE blade_log_api MODIFY COLUMN account varchar(254) DEFAULT '' COMMENT '操作人登录账号';
ALTER TABLE blade_log_error MODIFY COLUMN account varchar(254) DEFAULT '' COMMENT '当前操作人登录账号';
ALTER TABLE blade_log_usual MODIFY COLUMN account varchar(254) DEFAULT '' COMMENT '操作人登录账号';

