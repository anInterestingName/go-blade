-- 000032: 浏览器会话凭据轮换 30 秒单次宽限窗口字段（prev_credential_digest、grace_until）
-- 严守 AGENTS.md §3.5.5：0 外键、0 业务 CHECK、0 触发器、0 生成列，文本字段沿用 000001 blade_ci_ai 排序规则。

ALTER TABLE blade_auth_browser_session
    ADD COLUMN IF NOT EXISTS prev_credential_digest varchar(64) COLLATE blade_ci_ai NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS grace_until bigint NOT NULL DEFAULT 0;
