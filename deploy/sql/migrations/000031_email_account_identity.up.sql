-- 每个未删除账号在全站唯一占用其规范化邮箱。上线前人工处理历史重复数据。
ALTER TABLE blade_user
  DROP INDEX uk_user_active_email,
  MODIFY COLUMN account varchar(254) NOT NULL COMMENT '登录账号',
  MODIFY COLUMN active_account varchar(254) GENERATED ALWAYS AS (CASE WHEN is_deleted = 0 THEN LOWER(TRIM(account)) ELSE NULL END) STORED,
  ADD UNIQUE INDEX uk_user_active_email_global (active_email);
