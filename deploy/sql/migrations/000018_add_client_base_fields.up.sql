-- 客户端目录补齐创建/更新元数据，保留原 state/revision/租约及删除状态机。
-- 历史来源不可还原：人员/部门使用0，时间保留NULL；新写入由应用填充。
-- MySQL 8 单条 ALTER 原子添加本表全部字段；不修改已有迁移文件。
ALTER TABLE blade_auth_client
 ADD COLUMN create_user bigint NOT NULL DEFAULT 0,
 ADD COLUMN create_dept bigint NOT NULL DEFAULT 0,
 ADD COLUMN create_time datetime(3) NULL DEFAULT NULL,
 ADD COLUMN update_user bigint NOT NULL DEFAULT 0,
 ADD COLUMN update_time datetime(3) NULL DEFAULT NULL;
