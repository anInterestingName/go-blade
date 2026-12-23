-- 回滚 000046：删除通知摘要聚合桶索引与表。
DROP INDEX IF EXISTS ix_notif_digest_due;
DROP INDEX IF EXISTS uq_notif_digest_collecting;
DROP TABLE IF EXISTS blade_notif_digest_bucket;
