-- 报表目录补齐创建/更新元数据，保留原 state/revision/租约及远端删除状态机。
-- 历史来源不可还原：人员/部门使用0，时间保留NULL；新写入由应用填充。
-- 独立版本记录本表升级结果，MySQL 8 单条 ALTER 原子添加全部字段。
ALTER TABLE blade_report
 ADD COLUMN create_user bigint NOT NULL DEFAULT 0,
 ADD COLUMN create_dept bigint NOT NULL DEFAULT 0,
 ADD COLUMN create_time datetime(3) NULL DEFAULT NULL,
 ADD COLUMN update_user bigint NOT NULL DEFAULT 0,
 ADD COLUMN update_time datetime(3) NULL DEFAULT NULL;
