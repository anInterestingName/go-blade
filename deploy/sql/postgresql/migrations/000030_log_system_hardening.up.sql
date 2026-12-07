-- 000030: 全链路日志系统留存清理与租户分页查询所需的增量索引
-- 严守 AGENTS.md §3.5.5：仅使用 CREATE INDEX IF NOT EXISTS 增补索引，0 外键、0 业务 CHECK、0 触发器、0 生成列，不触碰 blade_commerce_* 表。

CREATE INDEX IF NOT EXISTS idx_log_usual_create_time_id
    ON blade_log_usual (create_time, id);

CREATE INDEX IF NOT EXISTS idx_log_api_tenant_id_desc
    ON blade_log_api (tenant_id, id DESC);

CREATE INDEX IF NOT EXISTS idx_log_error_tenant_id_desc
    ON blade_log_error (tenant_id, id DESC);

CREATE INDEX IF NOT EXISTS idx_log_usual_tenant_time_id_desc
    ON blade_log_usual (tenant_id, create_time DESC, id DESC);
