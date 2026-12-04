-- 浏览器固定期限会话；旧 Token 和资料不自动升级。
ALTER TABLE blade_user ADD COLUMN security_revision bigint NOT NULL DEFAULT 0;
ALTER TABLE blade_tenant ADD COLUMN security_revision bigint NOT NULL DEFAULT 0;
CREATE TABLE IF NOT EXISTS blade_auth_browser_session (
 id varchar(64) PRIMARY KEY, owner_tenant varchar(12) NOT NULL, user_id bigint NOT NULL,
 family_id varchar(64) NOT NULL, authentication_method varchar(24) NOT NULL,
 authenticated_at bigint NOT NULL, absolute_expires_at bigint NOT NULL,
 last_used_at bigint NOT NULL, remembered boolean NOT NULL,
 policy_version bigint NOT NULL, security_revision bigint NOT NULL, tenant_revision bigint NOT NULL,
 email_revision bigint NOT NULL, password_digest varchar(64) NOT NULL,
 credential_digest varchar(64) NOT NULL, version bigint NOT NULL, revoked_at bigint NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX uk_browser_session_family ON blade_auth_browser_session(family_id);
CREATE INDEX idx_session_owner ON blade_auth_browser_session(owner_tenant, user_id);
CREATE INDEX idx_session_expiry ON blade_auth_browser_session(absolute_expires_at);
CREATE TABLE IF NOT EXISTS blade_auth_session_consumed (
 session_id varchar(64) NOT NULL, digest varchar(64) NOT NULL, expires_at bigint NOT NULL,
 PRIMARY KEY(session_id, digest)
);
CREATE INDEX idx_consumed_expiry ON blade_auth_session_consumed(expires_at);
