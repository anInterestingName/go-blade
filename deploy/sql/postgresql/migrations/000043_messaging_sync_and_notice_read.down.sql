-- 回滚 000043：恢复公告 create_time 精度，删除公告读扩散已读明细表、用户通知水位线表与收件箱增量游标。
ALTER TABLE blade_notice
    ALTER COLUMN create_time TYPE timestamp(0) without time zone;

DROP INDEX IF EXISTS ix_notice_read_notice;
DROP INDEX IF EXISTS uq_notice_read_tenant_user_notice;
DROP TABLE IF EXISTS blade_notice_read;

DROP INDEX IF EXISTS uq_notif_user_state_tenant_user;
DROP TABLE IF EXISTS blade_notif_user_state;

DROP INDEX IF EXISTS ix_desk_inbox_sync;
ALTER TABLE blade_desk_inbox
    DROP COLUMN IF EXISTS sync_seq;

DROP SEQUENCE IF EXISTS blade_desk_inbox_sync_seq;
