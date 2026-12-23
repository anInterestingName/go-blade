-- 回滚 000044：删除全渠道投递审计表、多渠道模板表、事件幂等记录表及收件箱/偏好扩展列。
DROP INDEX IF EXISTS ix_notif_delivery_cleanup;
DROP INDEX IF EXISTS ix_notif_delivery_list;
DROP TABLE IF EXISTS blade_notif_delivery;

DROP INDEX IF EXISTS uq_notif_template_key;
DROP TABLE IF EXISTS blade_notif_template;

DROP INDEX IF EXISTS ix_notif_event_list;
DROP INDEX IF EXISTS uq_notif_event_idempotency;
DROP TABLE IF EXISTS blade_notif_event_record;

ALTER TABLE blade_desk_notification_preference
    DROP COLUMN IF EXISTS email_digest_mode;

ALTER TABLE blade_desk_inbox
    DROP COLUMN IF EXISTS metadata_json,
    DROP COLUMN IF EXISTS group_key,
    DROP COLUMN IF EXISTS priority,
    DROP COLUMN IF EXISTS event_code;
