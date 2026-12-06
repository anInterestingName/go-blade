-- 000025: 后台定时留存清理与发件箱巡检所需的复合/部分索引
-- 严守 AGENTS.md §3.5.5：仅增补查询/清理索引，不新增外键、CHECK、触发器或生成列，不触碰 blade_commerce_* 表。

CREATE INDEX IF NOT EXISTS idx_outbox_sent_updated
    ON blade_mq_outbox (updated_at, id)
    WHERE status = 1;

CREATE INDEX IF NOT EXISTS idx_log_api_created_id
    ON blade_log_api (created_at, id);

CREATE INDEX IF NOT EXISTS idx_log_error_created_id
    ON blade_log_error (created_at, id);

CREATE INDEX IF NOT EXISTS idx_mail_delivery_log_created_id
    ON blade_mail_delivery_log (create_time, id);
