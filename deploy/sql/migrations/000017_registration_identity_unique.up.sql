-- 注册身份唯一性：先检查历史重复数据，禁止自动合并或删除账号。
-- 仅未删除账号占用账号名/非空资料邮箱；已验证登录邮箱继续由 uk_email_binding 约束。
-- MySQL 8 单条 ALTER 原子完成；重复数据会使整条 DDL 失败。
ALTER TABLE blade_user
 MODIFY COLUMN email varchar(254) DEFAULT '',
 ADD COLUMN active_account varchar(45) GENERATED ALWAYS AS (CASE WHEN is_deleted = 0 THEN LOWER(TRIM(account)) ELSE NULL END) STORED,
 ADD COLUMN active_email varchar(254) GENERATED ALWAYS AS (CASE WHEN is_deleted = 0 AND TRIM(email) <> '' THEN LOWER(TRIM(email)) ELSE NULL END) STORED,
 ADD UNIQUE INDEX uk_user_active_account (tenant_id, active_account),
 ADD UNIQUE INDEX uk_user_active_email (tenant_id, active_email);
