-- 复用 blade_param 承载运行时受管配置：增加并发版本号、规范化受管键生成列及租户内有效记录唯一索引，并建立受管配置变更审计表。
-- 升级前请先执行 deploy/sql/precheck/000035_managed_param_precheck.sql 核对并处置保留前缀 `settings.` 的存量冲突或异常行。
ALTER TABLE `blade_param`
  ADD COLUMN `lock_version` bigint NOT NULL DEFAULT 0 COMMENT '受管配置乐观并发版本号' AFTER `remark`,
  ADD COLUMN `managed_key` varchar(100) COLLATE utf8mb4_bin GENERATED ALWAYS AS (CASE WHEN `is_deleted` = 0 AND LOWER(TRIM(REPLACE(REPLACE(REPLACE(`param_key`, '\t', ' '), '\r', ' '), '\n', ' '))) LIKE 'settings.%' THEN LOWER(TRIM(REPLACE(REPLACE(REPLACE(`param_key`, '\t', ' '), '\r', ' '), '\n', ' '))) ELSE NULL END) STORED COMMENT '规范化后的有效受管配置键' AFTER `lock_version`,
  ADD UNIQUE INDEX `uk_param_tenant_managed_key` (`tenant_id`, `managed_key`);

CREATE TABLE IF NOT EXISTS `blade_setting_audit` (
  `id` bigint NOT NULL COMMENT '审计雪花主键 ID',
  `setting_key` varchar(100) NOT NULL COMMENT '业务配置键',
  `storage_key` varchar(100) NOT NULL COMMENT '底层存储保留键名',
  `param_id` bigint NOT NULL DEFAULT 0 COMMENT '关联 blade_param 主键 ID',
  `before_source` varchar(16) NOT NULL COMMENT '变更前来源 (default/explicit)',
  `before_value` varchar(500) NOT NULL DEFAULT '' COMMENT '变更前生效值',
  `after_source` varchar(16) NOT NULL COMMENT '变更后来源 (explicit)',
  `after_value` varchar(500) NOT NULL DEFAULT '' COMMENT '变更后生效值',
  `before_version` bigint NOT NULL DEFAULT 0 COMMENT '变更前版本号',
  `after_version` bigint NOT NULL COMMENT '变更后版本号',
  `operator_user_id` bigint NOT NULL DEFAULT 0 COMMENT '操作者用户 ID',
  `operator_dept_id` bigint NOT NULL DEFAULT 0 COMMENT '操作者部门 ID',
  `operator_account` varchar(254) NOT NULL DEFAULT '' COMMENT '操作者账号',
  `trace_id` varchar(64) NOT NULL DEFAULT '' COMMENT '链路追踪标识',
  `tenant_id` varchar(12) NOT NULL DEFAULT '000000' COMMENT '所属租户编号',
  `create_time` datetime(3) NOT NULL COMMENT '变更提交时间',
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_setting_audit_tenant_key_ver` (`tenant_id`, `setting_key`, `after_version`),
  KEY `idx_setting_audit_tenant_time` (`tenant_id`, `create_time`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='运行时受管配置变更审计表';
