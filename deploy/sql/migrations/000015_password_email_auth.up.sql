-- 邮箱联合认证事务；历史资料不自动升级为已验证登录身份。
CREATE TABLE IF NOT EXISTS blade_auth_email_flow (
 `key` varchar(64) PRIMARY KEY, slot varchar(64) NOT NULL,
 tenant_id varchar(12) NOT NULL, user_id bigint NOT NULL, purpose varchar(24) NOT NULL,
 email varchar(254) NOT NULL, revision bigint NOT NULL DEFAULT 0,
 password_digest varchar(64) NOT NULL, challenge varchar(64) NOT NULL DEFAULT '',
 digest varchar(64) NOT NULL, expires_at bigint NOT NULL, attempts int NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX uk_email_flow_slot ON blade_auth_email_flow(slot);
CREATE INDEX idx_email_flow_tenant ON blade_auth_email_flow(tenant_id);
CREATE INDEX idx_email_flow_user ON blade_auth_email_flow(user_id);
CREATE INDEX idx_email_flow_expiry ON blade_auth_email_flow(expires_at);
CREATE TABLE IF NOT EXISTS blade_auth_email_recovery (
 id bigint PRIMARY KEY, tenant_id varchar(12) NOT NULL, user_id bigint NOT NULL,
 actor_id bigint NOT NULL, revision bigint NOT NULL, reference varchar(80) NOT NULL,
 created_at bigint NOT NULL, expires_at bigint NOT NULL
);
CREATE INDEX idx_recovery_user ON blade_auth_email_recovery(tenant_id, user_id);
