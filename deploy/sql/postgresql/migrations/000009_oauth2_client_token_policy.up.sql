ALTER TABLE blade_auth_client
    ADD COLUMN token_policy JSONB NOT NULL DEFAULT '{}'::jsonb,
    ADD CONSTRAINT ck_auth_client_token_policy_object CHECK (jsonb_typeof(token_policy) = 'object');

COMMENT ON COLUMN blade_auth_client.token_policy IS '已与 Hydra 同步的令牌策略。空对象沿用现有授权和有效期。';
