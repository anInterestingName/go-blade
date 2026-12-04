-- =============================================================================
-- go-blade 生产级数据库 Schema 初始化脚本 (MySQL 8.0+)
-- 字符集：utf8mb4，排序规则：utf8mb4_general_ci
-- =============================================================================

CREATE DATABASE IF NOT EXISTS blade DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci;
USE blade;

SET NAMES utf8mb4;
SET FOREIGN_KEY_CHECKS = 0;

-- -----------------------------------------------------------------------------
-- 1. 租户表 (blade_tenant)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `blade_tenant` (
  `id` bigint NOT NULL COMMENT '雪花主键 ID',
  `tenant_id` varchar(12) NOT NULL COMMENT '租户编号 (如 000000)',
  `tenant_name` varchar(50) NOT NULL COMMENT '租户名称',
  `linkman` varchar(20) DEFAULT '' COMMENT '联系人',
  `contact_number` varchar(20) DEFAULT '' COMMENT '联系电话',
  `address` varchar(255) DEFAULT '' COMMENT '联系地址',
  `create_user` bigint DEFAULT 0 COMMENT '创建人 ID',
  `create_dept` bigint DEFAULT 0 COMMENT '创建部门 ID',
  `create_time` datetime DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  `update_user` bigint DEFAULT 0 COMMENT '修改人 ID',
  `update_time` datetime DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '修改时间',
  `status` smallint DEFAULT 1 COMMENT '状态 (1:正常, 2:冻结)',
  `is_deleted` smallint DEFAULT 0 COMMENT '是否已删除 (0:正常, 1:已删除)',
  `security_revision` bigint NOT NULL DEFAULT 0,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_tenant_id` (`tenant_id`),
  KEY `idx_tenant_is_deleted` (`is_deleted`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='系统租户表';

-- -----------------------------------------------------------------------------
-- 2. 用户表 (blade_user)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `blade_user` (
  `id` bigint NOT NULL COMMENT '雪花主键 ID',
  `tenant_id` varchar(12) NOT NULL DEFAULT '000000' COMMENT '所属租户编号',
  `account` varchar(254) NOT NULL COMMENT '登录账号',
  `password` varchar(100) NOT NULL COMMENT '加密密码 (bcrypt)',
  `name` varchar(20) NOT NULL COMMENT '用户姓名/昵称',
  `real_name` varchar(20) DEFAULT '' COMMENT '真实姓名',
  `avatar` varchar(500) DEFAULT '' COMMENT '用户头像 URL',
  `email` varchar(254) DEFAULT '' COMMENT '电子邮箱',
  `email_revision` bigint NOT NULL DEFAULT 0,
  `security_revision` bigint NOT NULL DEFAULT 0,
  `phone` varchar(45) DEFAULT '' COMMENT '联系手机号',
  `dept_id` bigint DEFAULT 0 COMMENT '所属部门主键 ID',
  `post_id` varchar(255) DEFAULT '' COMMENT '所属岗位主键列表 (多个以逗号分隔)',
  `role_id` varchar(255) DEFAULT '' COMMENT '所属角色主键列表 (多个以逗号分隔)',
  `create_user` bigint DEFAULT 0 COMMENT '创建人 ID',
  `create_dept` bigint DEFAULT 0 COMMENT '创建部门 ID',
  `create_time` datetime DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  `update_user` bigint DEFAULT 0 COMMENT '修改人 ID',
  `update_time` datetime DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '修改时间',
  `status` smallint DEFAULT 1 COMMENT '账号状态 (1:正常, 2:冻结)',
  `is_deleted` smallint DEFAULT 0 COMMENT '是否已删除 (0:正常, 1:已删除)',
  PRIMARY KEY (`id`),
  `active_account` varchar(254) GENERATED ALWAYS AS (CASE WHEN is_deleted = 0 THEN LOWER(TRIM(account)) ELSE NULL END) STORED,
  `active_email` varchar(254) GENERATED ALWAYS AS (CASE WHEN is_deleted = 0 AND TRIM(email) <> '' THEN LOWER(TRIM(email)) ELSE NULL END) STORED,
  UNIQUE KEY `uk_user_active_account` (`tenant_id`, `active_account`),
  UNIQUE KEY `uk_user_active_email_global` (`active_email`),
  KEY `idx_user_tenant_account` (`tenant_id`, `account`),
  KEY `idx_user_dept_id` (`dept_id`),
  KEY `idx_user_is_deleted` (`is_deleted`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='系统用户表';

-- -----------------------------------------------------------------------------
-- 3. 部门表 (blade_dept)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `blade_dept` (
  `id` bigint NOT NULL COMMENT '雪花主键 ID',
  `tenant_id` varchar(12) NOT NULL DEFAULT '000000' COMMENT '所属租户编号',
  `parent_id` bigint DEFAULT 0 COMMENT '父级部门主键 ID (顶级为 0)',
  `dept_name` varchar(45) NOT NULL COMMENT '部门简称',
  `full_name` varchar(45) DEFAULT '' COMMENT '部门全称',
  `sort` int DEFAULT 0 COMMENT '排序权重',
  `remark` varchar(255) DEFAULT '' COMMENT '备注',
  `create_user` bigint DEFAULT 0 COMMENT '创建人 ID',
  `create_dept` bigint DEFAULT 0 COMMENT '创建部门 ID',
  `create_time` datetime DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  `update_user` bigint DEFAULT 0 COMMENT '修改人 ID',
  `update_time` datetime DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '修改时间',
  `status` smallint DEFAULT 1 COMMENT '状态 (1:正常, 2:停用)',
  `is_deleted` smallint DEFAULT 0 COMMENT '是否已删除 (0:正常, 1:已删除)',
  PRIMARY KEY (`id`),
  KEY `idx_dept_tenant_parent` (`tenant_id`, `parent_id`),
  KEY `idx_dept_is_deleted` (`is_deleted`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='系统部门表';

-- -----------------------------------------------------------------------------
-- 4. 角色表 (blade_role)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `blade_role` (
  `id` bigint NOT NULL COMMENT '雪花主键 ID',
  `tenant_id` varchar(12) NOT NULL DEFAULT '000000' COMMENT '所属租户编号',
  `parent_id` bigint DEFAULT 0 COMMENT '父级角色主键 ID (顶级为 0)',
  `role_name` varchar(50) NOT NULL COMMENT '角色名称',
  `role_alias` varchar(50) NOT NULL COMMENT '角色别名 (如 administrator, user)',
  `data_scope_type` int DEFAULT 1 COMMENT '数据权限类型 (1:全部数据, 2:自定义部门, 3:本级部门, 4:本级及子部门, 5:仅本人数据)',
  `data_scope_dept_ids` varchar(1000) DEFAULT '' COMMENT '自定义数据权限部门主键列表 (多个以逗号分隔，当 data_scope_type=2 时生效)',
  `sort` int DEFAULT 0 COMMENT '排序权重',
  `create_user` bigint DEFAULT 0 COMMENT '创建人 ID',
  `create_dept` bigint DEFAULT 0 COMMENT '创建部门 ID',
  `create_time` datetime DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  `update_user` bigint DEFAULT 0 COMMENT '修改人 ID',
  `update_time` datetime DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '修改时间',
  `status` smallint DEFAULT 1 COMMENT '状态 (1:正常, 2:停用)',
  `is_deleted` smallint DEFAULT 0 COMMENT '是否已删除 (0:正常, 1:已删除)',
  PRIMARY KEY (`id`),
  KEY `idx_role_tenant_alias` (`tenant_id`, `role_alias`),
  KEY `idx_role_is_deleted` (`is_deleted`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='系统角色表';

-- -----------------------------------------------------------------------------
-- 5. 菜单与按钮权限表 (blade_menu)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `blade_menu` (
  `id` bigint NOT NULL COMMENT '雪花主键 ID',
  `parent_id` bigint DEFAULT 0 COMMENT '父级菜单主键 ID (顶级为 0)',
  `code` varchar(255) NOT NULL COMMENT '菜单/按钮编码',
  `name` varchar(50) NOT NULL COMMENT '菜单/按钮名称',
  `alias` varchar(255) DEFAULT '' COMMENT '菜单别名',
  `path` varchar(255) DEFAULT '' COMMENT '前端路由路径',
  `component` varchar(255) DEFAULT '' COMMENT '前端组件路径',
  `icon` varchar(50) DEFAULT '' COMMENT '菜单图标',
  `sort` int DEFAULT 0 COMMENT '排序权重',
  `category` smallint DEFAULT 1 COMMENT '菜单类别 (1:菜单路由, 2:按钮权限)',
  `action` varchar(50) DEFAULT '' COMMENT '按钮权限操作标识 (如 system:user:add)',
  `create_user` bigint DEFAULT 0 COMMENT '创建人 ID',
  `create_dept` bigint DEFAULT 0 COMMENT '创建部门 ID',
  `create_time` datetime DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  `update_user` bigint DEFAULT 0 COMMENT '修改人 ID',
  `update_time` datetime DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '修改时间',
  `status` smallint DEFAULT 1 COMMENT '状态 (1:正常, 2:停用)',
  `is_deleted` smallint DEFAULT 0 COMMENT '是否已删除 (0:正常, 1:已删除)',
  PRIMARY KEY (`id`),
  KEY `idx_menu_parent_id` (`parent_id`),
  KEY `idx_menu_code` (`code`),
  KEY `idx_menu_is_deleted` (`is_deleted`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='系统菜单与权限按钮表';

-- -----------------------------------------------------------------------------
-- 6. 角色菜单关联表 (blade_role_menu)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `blade_role_menu` (
  `id` bigint NOT NULL COMMENT '雪花主键 ID',
  `role_id` bigint NOT NULL COMMENT '角色主键 ID',
  `menu_id` bigint NOT NULL COMMENT '菜单或按钮主键 ID',
  PRIMARY KEY (`id`),
  KEY `idx_role_menu_role_id` (`role_id`),
  KEY `idx_role_menu_menu_id` (`menu_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='角色与菜单权限关联表';

-- -----------------------------------------------------------------------------
-- 7. 系统字典表 (blade_dict)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `blade_dict` (
  `id` bigint NOT NULL COMMENT '雪花主键 ID',
  `parent_id` bigint DEFAULT 0 COMMENT '父级字典主键 ID (顶级分类为 0)',
  `code` varchar(255) NOT NULL COMMENT '字典编码',
  `dict_key` varchar(255) DEFAULT '' COMMENT '字典键值 (顶级分类一般为 -1)',
  `dict_value` varchar(255) NOT NULL COMMENT '字典名称/显示值',
  `sort` int DEFAULT 0 COMMENT '排序权重',
  `remark` varchar(255) DEFAULT '' COMMENT '字典备注',
  `create_user` bigint DEFAULT 0 COMMENT '创建人 ID',
  `create_dept` bigint DEFAULT 0 COMMENT '创建部门 ID',
  `create_time` datetime DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  `update_user` bigint DEFAULT 0 COMMENT '修改人 ID',
  `update_time` datetime DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '修改时间',
  `status` smallint DEFAULT 1 COMMENT '状态 (1:正常, 2:停用)',
  `is_deleted` smallint DEFAULT 0 COMMENT '是否已删除 (0:正常, 1:已删除)',
  PRIMARY KEY (`id`),
  KEY `idx_dict_parent_id` (`parent_id`),
  KEY `idx_dict_code` (`code`),
  KEY `idx_dict_is_deleted` (`is_deleted`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='系统数据字典表';

-- -----------------------------------------------------------------------------
-- 8. 通知公告表 (blade_notice)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `blade_notice` (
  `id` bigint NOT NULL COMMENT '雪花主键 ID',
  `tenant_id` varchar(12) NOT NULL DEFAULT '000000' COMMENT '所属租户编号',
  `title` varchar(255) NOT NULL COMMENT '公告标题',
  `category` int DEFAULT 1 COMMENT '公告分类 (1:发布通知, 2:批转通知, 3:系统维护)',
  `release_time` varchar(64) DEFAULT '' COMMENT '发布时间',
  `content` text COMMENT '公告正文内容',
  `create_user` bigint DEFAULT 0 COMMENT '创建人 ID',
  `create_dept` bigint DEFAULT 0 COMMENT '创建部门 ID',
  `create_time` datetime DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  `update_user` bigint DEFAULT 0 COMMENT '修改人 ID',
  `update_time` datetime DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '修改时间',
  `status` smallint DEFAULT 1 COMMENT '业务状态 (1:正常, 2:停用)',
  `is_deleted` smallint DEFAULT 0 COMMENT '是否已删除 (0:正常, 1:已删除)',
  PRIMARY KEY (`id`),
  KEY `idx_notice_tenant_category` (`tenant_id`, `category`),
  KEY `idx_notice_create_dept` (`create_dept`),
  KEY `idx_notice_is_deleted` (`is_deleted`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='协同工作台通知公告表';

-- -----------------------------------------------------------------------------
-- 9. API 操作审计日志表 (blade_log_api)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `blade_log_api` (
  `id` bigint NOT NULL COMMENT '审计日志雪花主键 ID',
  `tenant_id` varchar(12) NOT NULL DEFAULT '000000' COMMENT '租户编号',
  `service_name` varchar(64) NOT NULL DEFAULT '' COMMENT '产生审计日志的服务名称',
  `user_id` bigint DEFAULT 0 COMMENT '操作用户主键 ID',
  `account` varchar(254) DEFAULT '' COMMENT '操作人登录账号',
  `method` varchar(16) NOT NULL DEFAULT '' COMMENT 'HTTP 请求方法 (POST/PUT/DELETE/PATCH)',
  `path` varchar(255) NOT NULL DEFAULT '' COMMENT 'HTTP 请求路径',
  `query_params` varchar(1024) DEFAULT '' COMMENT 'URL 查询参数字符串',
  `request_body` text COMMENT '敏感字段掩码脱敏后的请求体摘要',
  `status_code` int DEFAULT 200 COMMENT 'HTTP 响应状态码',
  `duration_ms` bigint DEFAULT 0 COMMENT '请求处理耗时 (毫秒)',
  `client_ip` varchar(64) DEFAULT '' COMMENT '客户端真实 IP 地址',
  `trace_id` varchar(64) DEFAULT '' COMMENT '分布式链路追踪 TraceID',
  `created_at` datetime DEFAULT CURRENT_TIMESTAMP COMMENT '审计记录生成时间',
  PRIMARY KEY (`id`),
  KEY `idx_log_api_tenant_created` (`tenant_id`, `created_at`),
  KEY `idx_log_api_user_id` (`user_id`),
  KEY `idx_log_api_trace_id` (`trace_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='API 操作审计日志表';

-- -----------------------------------------------------------------------------
-- 10. 分布式消息队列本地事务发件箱表 (blade_mq_outbox)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `blade_mq_outbox` (
  `id` bigint NOT NULL COMMENT '发件箱记录唯一雪花主键 ID',
  `tenant_id` varchar(12) NOT NULL DEFAULT '000000' COMMENT '所属租户编号',
  `topic` varchar(128) NOT NULL COMMENT '目标消息主题名称',
  `message_key` varchar(128) DEFAULT '' COMMENT '消息路由/分区键',
  `payload` text COMMENT '消息载荷 JSON 文本',
  `headers` text COMMENT '跨进程透传消息头 JSON 文本 (含 traceparent 与 tenant_id)',
  `trace_id` varchar(64) DEFAULT '' COMMENT '分布式链路追踪 TraceID',
  `status` smallint DEFAULT 0 COMMENT '投递状态 (0:待投递, 1:已投递, 2:投递失败)',
  `retry_count` int DEFAULT 0 COMMENT '已重试次数',
  `max_retries` int DEFAULT 5 COMMENT '最大允许重试次数',
  `next_retry_at` datetime DEFAULT CURRENT_TIMESTAMP COMMENT '下次重试或延迟到期投递时间',
  `error_msg` varchar(512) DEFAULT '' COMMENT '最后一次投递失败原因',
  `created_at` datetime DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  `updated_at` datetime DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
  PRIMARY KEY (`id`),
  KEY `idx_outbox_status_next` (`status`, `next_retry_at`),
  KEY `idx_outbox_tenant_status` (`tenant_id`, `status`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='分布式消息队列本地事务发件箱表';

-- -----------------------------------------------------------------------------
-- 11. 系统动态参数表 (blade_param)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `blade_param` (
  `id` bigint NOT NULL COMMENT '参数雪花主键 ID',
  `tenant_id` varchar(12) NOT NULL DEFAULT '000000' COMMENT '所属租户编号',
  `param_name` varchar(100) NOT NULL COMMENT '参数名称',
  `param_key` varchar(100) NOT NULL COMMENT '参数键名 (如 account.initPassword)',
  `param_value` varchar(500) NOT NULL DEFAULT '' COMMENT '参数键值',
  `remark` varchar(255) DEFAULT '' COMMENT '参数备注',
  `lock_version` bigint NOT NULL DEFAULT 0 COMMENT '受管配置乐观并发版本号',
  `managed_key` varchar(100) COLLATE utf8mb4_bin GENERATED ALWAYS AS (CASE WHEN `is_deleted` = 0 AND LOWER(TRIM(REPLACE(REPLACE(REPLACE(`param_key`, '\t', ' '), '\r', ' '), '\n', ' '))) LIKE 'settings.%' THEN LOWER(TRIM(REPLACE(REPLACE(REPLACE(`param_key`, '\t', ' '), '\r', ' '), '\n', ' '))) ELSE NULL END) STORED COMMENT '规范化后的有效受管配置键',
  `create_user` bigint DEFAULT 0 COMMENT '创建人 ID',
  `create_dept` bigint DEFAULT 0 COMMENT '创建部门 ID',
  `create_time` datetime DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  `update_user` bigint DEFAULT 0 COMMENT '修改人 ID',
  `update_time` datetime DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '修改时间',
  `status` smallint DEFAULT 1 COMMENT '状态 (1:正常, 2:停用)',
  `is_deleted` smallint DEFAULT 0 COMMENT '是否已删除 (0:正常, 1:已删除)',
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_param_tenant_managed_key` (`tenant_id`, `managed_key`),
  KEY `idx_param_tenant_key` (`tenant_id`, `param_key`),
  KEY `idx_param_is_deleted` (`is_deleted`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='系统动态参数表';

-- -----------------------------------------------------------------------------
-- 11.1 运行时受管配置变更审计表 (blade_setting_audit)
-- -----------------------------------------------------------------------------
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

-- -----------------------------------------------------------------------------
-- 12. 系统全局异常日志表 (blade_log_error)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `blade_log_error` (
  `id` bigint NOT NULL COMMENT '异常日志雪花主键 ID',
  `tenant_id` varchar(12) NOT NULL DEFAULT '000000' COMMENT '租户编号',
  `service_name` varchar(64) NOT NULL DEFAULT '' COMMENT '产生异常的服务名称',
  `user_id` bigint DEFAULT 0 COMMENT '当前操作用户主键 ID',
  `account` varchar(254) DEFAULT '' COMMENT '当前操作人登录账号',
  `method` varchar(16) NOT NULL DEFAULT '' COMMENT 'HTTP 请求方法',
  `path` varchar(255) NOT NULL DEFAULT '' COMMENT 'HTTP 请求路径',
  `query_params` varchar(1024) DEFAULT '' COMMENT 'URL 查询参数字符串',
  `request_body` text COMMENT '敏感字段掩码脱敏后的请求体摘要',
  `status_code` int DEFAULT 500 COMMENT 'HTTP 或业务错误状态码',
  `error_type` varchar(64) DEFAULT '' COMMENT '异常分类 (panic / grpc_Internal / internal_error / http_5xx)',
  `error_msg` text COMMENT '原始内部异常描述摘要',
  `stack_trace` text COMMENT '异常调用堆栈快照',
  `client_ip` varchar(64) DEFAULT '' COMMENT '客户端真实 IP 地址',
  `trace_id` varchar(64) DEFAULT '' COMMENT '分布式链路追踪 TraceID',
  `created_at` datetime DEFAULT CURRENT_TIMESTAMP COMMENT '异常发生时间',
  PRIMARY KEY (`id`),
  KEY `idx_log_error_tenant_created` (`tenant_id`, `created_at`),
  KEY `idx_log_error_trace_id` (`trace_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='系统全局异常日志表';

-- -----------------------------------------------------------------------------
-- 13. 附件元数据表 (blade_attach)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `blade_attach` (
  `id` bigint NOT NULL COMMENT '附件雪花主键 ID',
  `tenant_id` varchar(12) NOT NULL DEFAULT '000000' COMMENT '所属租户编号',
  `link` varchar(500) NOT NULL DEFAULT '' COMMENT '完整可访问链接 URL',
  `domain` varchar(255) NOT NULL DEFAULT '' COMMENT '存储服务域名或端点',
  `name` varchar(255) NOT NULL DEFAULT '' COMMENT '存储后的多租户隔离对象 Key',
  `original_name` varchar(255) NOT NULL DEFAULT '' COMMENT '客户端上传时的原始文件名',
  `extension` varchar(32) NOT NULL DEFAULT '' COMMENT '文件扩展名 (不含点号)',
  `attach_size` bigint DEFAULT 0 COMMENT '文件字节大小',
  `content_type` varchar(128) DEFAULT '' COMMENT '文件 MIME Content-Type',
  `create_user` bigint DEFAULT 0 COMMENT '创建人/上传人 ID',
  `create_dept` bigint DEFAULT 0 COMMENT '创建部门 ID',
  `create_time` datetime DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  `update_user` bigint DEFAULT 0 COMMENT '修改人 ID',
  `update_time` datetime DEFAULT CURRENT_TIMESTAMP COMMENT '修改时间',
  `status` smallint DEFAULT 1 COMMENT '状态 (1:正常, 2:停用)',
  `is_deleted` smallint DEFAULT 0 COMMENT '是否已删除 (0:正常, 1:已删除)',
  `storage_config_id` bigint NOT NULL DEFAULT 0,
  `storage_fingerprint` varchar(64) NOT NULL DEFAULT '',
  `purpose` varchar(32) NOT NULL DEFAULT 'general',
  `resource_version` varchar(64) NOT NULL DEFAULT '',
  `content_sha256` char(64) NOT NULL DEFAULT '',
  PRIMARY KEY (`id`),
  KEY `idx_attach_tenant_name` (`tenant_id`, `original_name`),
  KEY `idx_attach_is_deleted` (`is_deleted`),
  KEY `idx_attach_storage_config` (`tenant_id`,`storage_config_id`,`is_deleted`),
  KEY `ix_attach_purpose` (`tenant_id`,`purpose`,`is_deleted`,`id`),
  CONSTRAINT `ck_attach_purpose` CHECK (purpose IN ('general','public_cover','commerce_private')),
  CONSTRAINT `ck_attach_private_version` CHECK (purpose <> 'commerce_private' OR (CHAR_LENGTH(resource_version) > 0 AND CHAR_LENGTH(content_sha256) = 64))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='系统附件元数据表';

-- -----------------------------------------------------------------------------
-- 14. 多租户对象存储配置表 (blade_oss)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `blade_oss` (
  `id` bigint NOT NULL COMMENT 'OSS 配置雪花主键 ID',
  `tenant_id` varchar(12) NOT NULL DEFAULT '000000' COMMENT '所属租户编号',
  `category` varchar(32) NOT NULL DEFAULT 'local' COMMENT '存储驱动类型 (minio / s3 / local / memory)',
  `oss_code` varchar(64) NOT NULL DEFAULT '' COMMENT '资源配置编码',
  `endpoint` varchar(255) NOT NULL DEFAULT '' COMMENT '对象存储访问端点',
  `access_key` varchar(255) NOT NULL DEFAULT '' COMMENT '访问密钥 ID (AccessKey)',
  `secret_key` varchar(500) NOT NULL DEFAULT '' COMMENT '秘密访问密钥 (SecretKey, AES-256-GCM 透明加密存储)',
  `bucket_name` varchar(128) NOT NULL DEFAULT 'blade' COMMENT '存储桶名称 (BucketName)',
  `region` varchar(64) NOT NULL DEFAULT 'us-east-1' COMMENT '存储区域 (Region)',
  `base_dir` varchar(255) DEFAULT '' COMMENT '本地存储根目录 (category=local 时生效)',
  `remark` varchar(255) DEFAULT '' COMMENT '备注说明',
  `create_user` bigint DEFAULT 0 COMMENT '创建人 ID',
  `create_dept` bigint DEFAULT 0 COMMENT '创建部门 ID',
  `create_time` datetime DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  `update_user` bigint DEFAULT 0 COMMENT '修改人 ID',
  `update_time` datetime DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '修改时间',
  `status` smallint DEFAULT 1 COMMENT '状态 (1:待启用, 2:启用中)',
  `is_deleted` smallint DEFAULT 0 COMMENT '是否已删除 (0:正常, 1:已删除)',
  PRIMARY KEY (`id`),
  KEY `idx_oss_tenant_code` (`tenant_id`, `oss_code`),
  KEY `idx_oss_is_deleted` (`is_deleted`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='多租户对象存储配置表';

-- -----------------------------------------------------------------------------
-- 15. 系统岗位表 (blade_post)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `blade_post` (
  `id` bigint NOT NULL COMMENT '岗位雪花主键 ID',
  `tenant_id` varchar(12) NOT NULL DEFAULT '000000' COMMENT '所属租户编号',
  `category` int DEFAULT 1 COMMENT '岗位类型 (1:高层, 2:中层, 3:基层, 4:其他)',
  `post_code` varchar(64) NOT NULL COMMENT '岗位编码 (如 CEO, CTO, DEV)',
  `post_name` varchar(64) NOT NULL COMMENT '岗位名称',
  `sort` int DEFAULT 0 COMMENT '岗位排序',
  `remark` varchar(255) DEFAULT '' COMMENT '岗位描述备注',
  `create_user` bigint DEFAULT 0 COMMENT '创建人 ID',
  `create_dept` bigint DEFAULT 0 COMMENT '创建部门 ID',
  `create_time` datetime DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  `update_user` bigint DEFAULT 0 COMMENT '修改人 ID',
  `update_time` datetime DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '修改时间',
  `status` smallint DEFAULT 1 COMMENT '状态 (1:正常, 2:停用)',
  `is_deleted` smallint DEFAULT 0 COMMENT '是否已删除 (0:正常, 1:已删除)',
  PRIMARY KEY (`id`),
  KEY `idx_post_tenant_code` (`tenant_id`, `post_code`),
  KEY `idx_post_is_deleted` (`is_deleted`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='系统岗位表';

-- -----------------------------------------------------------------------------
-- 16. 国家/省/市/区县多级行政区划表 (blade_region，全局字典表)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `blade_region` (
  `code` varchar(12) NOT NULL COMMENT '区划编码 (主键，如 00, 110000, 310000)',
  `parent_code` varchar(12) NOT NULL DEFAULT '00' COMMENT '父级区划编码',
  `ancestors` varchar(255) DEFAULT '' COMMENT '祖先区划路径 (逗号分隔)',
  `name` varchar(64) NOT NULL COMMENT '区划名称',
  `province_code` varchar(12) DEFAULT '' COMMENT '省级区划编码',
  `province_name` varchar(64) DEFAULT '' COMMENT '省级名称',
  `city_code` varchar(12) DEFAULT '' COMMENT '市级区划编码',
  `city_name` varchar(64) DEFAULT '' COMMENT '市级名称',
  `district_code` varchar(12) DEFAULT '' COMMENT '区县级编码',
  `district_name` varchar(64) DEFAULT '' COMMENT '区县级名称',
  `region_level` int DEFAULT 1 COMMENT '行政区划级别 (0:国家, 1:省/直辖市, 2:地级市, 3:区县, 4:乡镇/街道)',
  `sort` int DEFAULT 0 COMMENT '排序号',
  `remark` varchar(255) DEFAULT '' COMMENT '备注',
  `is_deleted` smallint DEFAULT 0 COMMENT '是否已删除 (0:正常, 1:已删除)',
  PRIMARY KEY (`code`),
  KEY `idx_region_parent` (`parent_code`),
  KEY `idx_region_is_deleted` (`is_deleted`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='国家省市区多级行政区划表';

-- -----------------------------------------------------------------------------
-- 17. 通用业务与前端运行日志表 (blade_log_usual)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `blade_log_usual` (
  `id` bigint NOT NULL COMMENT '通用日志雪花主键 ID',
  `tenant_id` varchar(12) NOT NULL DEFAULT '000000' COMMENT '租户编号',
  `service_id` varchar(64) NOT NULL DEFAULT '' COMMENT '服务标识 (如 saber-web / service-system)',
  `server_host` varchar(128) DEFAULT '' COMMENT '服务主机名或前端 Origin',
  `server_ip` varchar(64) DEFAULT '' COMMENT '服务 IP 或上报客户端 IP',
  `env` varchar(32) DEFAULT '' COMMENT '软件环境 (dev / prod)',
  `log_level` varchar(32) DEFAULT 'INFO' COMMENT '日志级别 (INFO / WARN / ERROR)',
  `log_id` varchar(128) DEFAULT '' COMMENT '日志分类或 TraceID',
  `log_data` text COMMENT '日志摘要或时间描述',
  `method` varchar(16) DEFAULT '' COMMENT '请求方法',
  `request_uri` varchar(500) DEFAULT '' COMMENT '请求 URI 或前端页面地址',
  `user_agent` varchar(500) DEFAULT '' COMMENT '客户端 User-Agent',
  `params` text COMMENT '脱敏后的请求数据或错误堆栈详情',
  `create_user` bigint DEFAULT 0 COMMENT '创建人/上报用户 ID',
  `account` varchar(254) DEFAULT '' COMMENT '操作人登录账号',
  `create_time` datetime DEFAULT CURRENT_TIMESTAMP COMMENT '日志创建时间',
  PRIMARY KEY (`id`),
  KEY `idx_log_usual_tenant_time` (`tenant_id`, `create_time`),
  KEY `idx_log_usual_service` (`service_id`),
  KEY `idx_log_usual_level` (`log_level`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='通用业务与前端运行日志表';

-- -----------------------------------------------------------------------------
-- 18. 顶部导航菜单分组表 (blade_top_menu)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `blade_top_menu` (
  `id` bigint NOT NULL COMMENT '顶部菜单雪花主键 ID',
  `tenant_id` varchar(12) NOT NULL DEFAULT '000000' COMMENT '所属租户编号',
  `code` varchar(100) NOT NULL COMMENT '顶部菜单分组编码',
  `name` varchar(100) NOT NULL COMMENT '顶部菜单分组名称',
  `source` varchar(100) DEFAULT '' COMMENT '顶部菜单图标',
  `path` varchar(255) DEFAULT '' COMMENT '顶部菜单默认路由路径',
  `sort` int DEFAULT 1 COMMENT '排序权重',
  `create_user` bigint DEFAULT 0 COMMENT '创建人 ID',
  `create_dept` bigint DEFAULT 0 COMMENT '创建部门 ID',
  `create_time` datetime DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  `update_user` bigint DEFAULT 0 COMMENT '修改人 ID',
  `update_time` datetime DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '修改时间',
  `status` smallint DEFAULT 1 COMMENT '状态 (1:正常, 2:停用)',
  `is_deleted` smallint DEFAULT 0 COMMENT '是否已删除 (0:正常, 1:已删除)',
  PRIMARY KEY (`id`),
  KEY `idx_top_menu_tenant_code` (`tenant_id`, `code`),
  KEY `idx_top_menu_is_deleted` (`is_deleted`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='顶部导航菜单分组表';

-- -----------------------------------------------------------------------------
-- 19. 顶部菜单分组与菜单关联表 (blade_top_menu_setting)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `blade_top_menu_setting` (
  `id` bigint NOT NULL COMMENT '关联雪花主键 ID',
  `tenant_id` varchar(12) NOT NULL DEFAULT '000000' COMMENT '所属租户编号',
  `top_menu_id` bigint NOT NULL COMMENT '顶部菜单分组主键 ID',
  `menu_id` bigint NOT NULL COMMENT '关联菜单主键 ID',
  PRIMARY KEY (`id`),
  KEY `idx_top_menu_setting_top_id` (`tenant_id`, `top_menu_id`),
  KEY `idx_top_menu_setting_menu_id` (`menu_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='顶部菜单分组与菜单关联表';

-- -----------------------------------------------------------------------------
-- 20. 标签分类表 (blade_tag_category)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `blade_tag_category` (
  `id` bigint NOT NULL COMMENT '标签分类雪花主键 ID',
  `tenant_id` varchar(12) NOT NULL DEFAULT '000000' COMMENT '所属租户编号',
  `category_code` varchar(64) NOT NULL COMMENT '分类稳定编码 (小写 snake_case，逻辑删除后不复用)',
  `category_name` varchar(100) NOT NULL COMMENT '分类名称',
  `selection_mode` smallint NOT NULL DEFAULT 1 COMMENT '选择模式 (1:单选, 2:多选)',
  `max_select_count` int NOT NULL DEFAULT 1 COMMENT '最大可选数量 (单选固定1，多选1~100)',
  `sort` int NOT NULL DEFAULT 0 COMMENT '排序号',
  `remark` varchar(500) DEFAULT '' COMMENT '分类说明',
  `lock_version` bigint NOT NULL DEFAULT 0 COMMENT '乐观并发控制版本号',
  `create_user` bigint DEFAULT 0 COMMENT '创建人 ID',
  `create_dept` bigint DEFAULT 0 COMMENT '创建部门 ID',
  `create_time` datetime DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  `update_user` bigint DEFAULT 0 COMMENT '修改人 ID',
  `update_time` datetime DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '修改时间',
  `status` smallint NOT NULL DEFAULT 1 COMMENT '状态 (0:停用, 1:启用)',
  `is_deleted` smallint NOT NULL DEFAULT 0 COMMENT '是否已删除 (0:正常, 1:已删除)',
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_blade_tag_category_tenant_code` (`tenant_id`, `category_code`),
  KEY `idx_blade_tag_category_list` (`tenant_id`, `is_deleted`, `sort`, `create_time`, `id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='标签分类表';

-- -----------------------------------------------------------------------------
-- 21. 层级标签表 (blade_tag)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `blade_tag` (
  `id` bigint NOT NULL COMMENT '标签雪花主键 ID',
  `tenant_id` varchar(12) NOT NULL DEFAULT '000000' COMMENT '所属租户编号',
  `category_id` bigint NOT NULL COMMENT '所属分类主键 ID',
  `parent_id` bigint NOT NULL DEFAULT 0 COMMENT '父标签主键 ID (顶级为 0)',
  `ancestors` varchar(512) NOT NULL DEFAULT '0' COMMENT '祖先标签 ID 路径 (逗号分隔)',
  `depth` smallint NOT NULL DEFAULT 1 COMMENT '层级深度 (1~8)',
  `tag_code` varchar(64) NOT NULL COMMENT '标签稳定编码 (同租户同分类内唯一，逻辑删除后不复用)',
  `tag_name` varchar(100) NOT NULL COMMENT '标签名称',
  `sort` int NOT NULL DEFAULT 0 COMMENT '排序号',
  `remark` varchar(500) DEFAULT '' COMMENT '标签说明',
  `lock_version` bigint NOT NULL DEFAULT 0 COMMENT '乐观并发控制版本号',
  `create_user` bigint DEFAULT 0 COMMENT '创建人 ID',
  `create_dept` bigint DEFAULT 0 COMMENT '创建部门 ID',
  `create_time` datetime DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  `update_user` bigint DEFAULT 0 COMMENT '修改人 ID',
  `update_time` datetime DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '修改时间',
  `status` smallint NOT NULL DEFAULT 1 COMMENT '状态 (0:停用, 1:启用)',
  `is_deleted` smallint NOT NULL DEFAULT 0 COMMENT '是否已删除 (0:正常, 1:已删除)',
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_blade_tag_tenant_category_code` (`tenant_id`, `category_id`, `tag_code`),
  KEY `idx_blade_tag_tree` (`tenant_id`, `category_id`, `is_deleted`, `sort`, `create_time`, `id`),
  KEY `idx_blade_tag_parent` (`tenant_id`, `category_id`, `parent_id`, `is_deleted`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='层级标签表';

-- -----------------------------------------------------------------------------
-- 22. AI 提示词草稿主表 (blade_ai_prompt)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `blade_ai_prompt` (
  `id` bigint NOT NULL COMMENT '提示词雪花主键 ID',
  `tenant_id` varchar(12) NOT NULL DEFAULT '000000' COMMENT '所属租户编号',
  `prompt_code` varchar(64) NOT NULL COMMENT '提示词稳定编码 (租户内唯一，逻辑删除后不复用)',
  `prompt_name` varchar(100) NOT NULL COMMENT '提示词名称',
  `prompt_type` varchar(32) NOT NULL DEFAULT 'GENERAL' COMMENT '提示词业务类型 (GENERAL / SYSTEM / TEXT / IMAGE)',
  `publish_mode` smallint NOT NULL DEFAULT 1 COMMENT '发布方式 (1:普通发布, 2:自动发布)',
  `fixed_instruction` text COMMENT '当前草稿固定指令',
  `user_template` text COMMENT '当前草稿用户输入模板',
  `variable_schema` text NOT NULL COMMENT '当前草稿有序变量定义 JSON 数组',
  `draft_revision` bigint NOT NULL DEFAULT 1 COMMENT '当前草稿修订号',
  `draft_dirty` smallint NOT NULL DEFAULT 1 COMMENT '是否存在待发布草稿 (0:否, 1:是)',
  `current_version_id` bigint DEFAULT NULL COMMENT '当前生效发布版本主键 ID',
  `current_version_no` int NOT NULL DEFAULT 0 COMMENT '当前生效发布版本号',
  `lock_version` bigint NOT NULL DEFAULT 0 COMMENT '乐观并发控制版本号',
  `create_user` bigint NOT NULL DEFAULT 0 COMMENT '创建人/数据所有者 ID',
  `create_dept` bigint DEFAULT 0 COMMENT '创建部门 ID',
  `create_time` datetime DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  `update_user` bigint DEFAULT 0 COMMENT '修改人 ID',
  `update_time` datetime DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '修改时间',
  `status` smallint NOT NULL DEFAULT 0 COMMENT '状态 (0:草稿, 1:已发布, 2:已停用)',
  `is_deleted` smallint NOT NULL DEFAULT 0 COMMENT '是否已删除 (0:正常, 1:已删除)',
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_blade_ai_prompt_tenant_code` (`tenant_id`, `prompt_code`),
  KEY `idx_blade_ai_prompt_tenant_creator` (`tenant_id`, `create_user`, `is_deleted`, `update_time`),
  KEY `idx_blade_ai_prompt_tenant_type` (`tenant_id`, `prompt_type`, `is_deleted`, `update_time`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='AI 提示词草稿主表';

-- -----------------------------------------------------------------------------
-- 23. AI 提示词不可变发布版本表 (blade_ai_prompt_version)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `blade_ai_prompt_version` (
  `id` bigint NOT NULL COMMENT '提示词版本雪花主键 ID',
  `tenant_id` varchar(12) NOT NULL DEFAULT '000000' COMMENT '所属租户编号',
  `prompt_id` bigint NOT NULL COMMENT '所属提示词主键 ID',
  `version_no` int NOT NULL COMMENT '递增版本号 (V1, V2...)',
  `prompt_code` varchar(64) NOT NULL COMMENT '稳定编码快照',
  `prompt_name` varchar(100) NOT NULL COMMENT '名称快照',
  `prompt_type` varchar(32) NOT NULL DEFAULT 'GENERAL' COMMENT '类型快照',
  `fixed_instruction` text COMMENT '固定指令快照',
  `user_template` text COMMENT '用户模板快照',
  `variable_schema` text NOT NULL COMMENT '有序变量定义快照 JSON 数组',
  `source_type` int NOT NULL DEFAULT 1 COMMENT '版本来源 (1:手工发布, 2:回滚发布, 3:自动发布)',
  `source_version_id` bigint DEFAULT NULL COMMENT '回滚来源历史版本 ID',
  `source_draft_revision` bigint DEFAULT NULL COMMENT '发布来源草稿修订号',
  `content_hash` varchar(64) NOT NULL COMMENT '版本内容 SHA-256 摘要',
  `change_note` varchar(500) NOT NULL DEFAULT '' COMMENT '变更或回滚说明',
  `publish_user` bigint NOT NULL DEFAULT 0 COMMENT '发布人 ID',
  `publish_time` datetime DEFAULT CURRENT_TIMESTAMP COMMENT '发布时间',
  `create_user` bigint DEFAULT 0 COMMENT '创建人 ID',
  `create_dept` bigint DEFAULT 0 COMMENT '创建部门 ID',
  `create_time` datetime DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  `update_user` bigint DEFAULT 0 COMMENT '修改人 ID',
  `update_time` datetime DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '修改时间',
  `status` smallint NOT NULL DEFAULT 1 COMMENT '状态 (1:有效)',
  `is_deleted` smallint NOT NULL DEFAULT 0 COMMENT '是否已删除 (0:正常, 1:已删除)',
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_blade_ai_prompt_version_no` (`tenant_id`, `prompt_id`, `version_no`),
  KEY `idx_blade_ai_prompt_version_time` (`tenant_id`, `prompt_id`, `publish_time`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='AI 提示词不可变发布版本表';

-- -----------------------------------------------------------------------------
-- 24. 协议客户端业务目录：state 负责生命周期，不额外引入 status/is_deleted
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `blade_auth_client` (
  `id` bigint NOT NULL COMMENT '雪花主键 ID',
  `client_id` varchar(100) NOT NULL COMMENT '全局唯一协议客户端标识',
  `metadata` text NOT NULL COMMENT '不含凭据的协议元数据',
  `revision` bigint NOT NULL DEFAULT 0 COMMENT '业务并发修订号',
  `state` varchar(20) NOT NULL COMMENT '可恢复的协议操作状态',
  `operation_key` varchar(80) NOT NULL DEFAULT '' COMMENT '最近操作幂等键',
  `operation_action` varchar(20) NOT NULL DEFAULT '' COMMENT '最近操作类型',
  `lease_until` bigint NOT NULL DEFAULT 0 COMMENT '排他操作租约到期秒数',
  `tenant_id` varchar(12) NOT NULL COMMENT '所属租户编号',
  `create_user` bigint NOT NULL DEFAULT 0 COMMENT '创建人 ID，0表示历史未知或系统主体',
  `create_dept` bigint NOT NULL DEFAULT 0 COMMENT '创建部门 ID，0表示历史未知或无部门',
  `create_time` datetime(3) NULL DEFAULT NULL COMMENT '创建时间，历史未知时为空',
  `update_user` bigint NOT NULL DEFAULT 0 COMMENT '最近修改人 ID，0表示历史未知或系统主体',
  `update_time` datetime(3) NULL DEFAULT NULL COMMENT '最近修改时间，历史未知时为空',
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_auth_client_id` (`client_id`),
  KEY `idx_auth_client_tenant` (`tenant_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='协议客户端业务目录';

-- -----------------------------------------------------------------------------
-- 25. 报表业务目录：保留远端同步与可重试删除状态机
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `blade_report` (
  `id` bigint NOT NULL COMMENT '雪花主键 ID',
  `creation_key` varchar(80) NOT NULL COMMENT '创建幂等键',
  `name` varchar(100) NOT NULL COMMENT '报表名称',
  `content` text COMMENT '已确认的模板内容',
  `revision` bigint NOT NULL DEFAULT 0 COMMENT '业务并发修订号',
  `state` varchar(24) NOT NULL COMMENT '可恢复的同步或删除状态',
  `operation_key` varchar(80) NOT NULL DEFAULT '' COMMENT '最近操作幂等键',
  `operation_owner` bigint NOT NULL COMMENT '未完成保存的原操作者 ID',
  `pending_name` varchar(100) NOT NULL DEFAULT '' COMMENT '待确认名称',
  `pending_content` text COMMENT '待确认模板内容',
  `lease_until` bigint NOT NULL DEFAULT 0 COMMENT '排他操作租约到期秒数',
  `tenant_id` varchar(12) NOT NULL COMMENT '所属租户编号',
  `create_user` bigint NOT NULL DEFAULT 0 COMMENT '创建人 ID，0表示历史未知或系统主体',
  `create_dept` bigint NOT NULL DEFAULT 0 COMMENT '创建部门 ID，0表示历史未知或无部门',
  `create_time` datetime(3) NULL DEFAULT NULL COMMENT '创建时间，历史未知时为空',
  `update_user` bigint NOT NULL DEFAULT 0 COMMENT '最近修改人 ID，0表示历史未知或系统主体',
  `update_time` datetime(3) NULL DEFAULT NULL COMMENT '最近修改时间，历史未知时为空',
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_report_create` (`tenant_id`, `creation_key`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='报表业务目录';

SET FOREIGN_KEY_CHECKS = 1;

-- Commerce: MySQL >= 8.0.16, utf8mb4_bin, UTC DATETIME(3)
CREATE TABLE `blade_commerce_category` (
  `id` BIGINT NOT NULL,
  `parent_id` BIGINT NULL DEFAULT NULL,
  `name` VARCHAR(100) NOT NULL,
  `sort` INT NOT NULL DEFAULT 0,
  `lock_version` BIGINT NOT NULL DEFAULT 1,
  `tenant_id` VARCHAR(12) NOT NULL,
  `create_user` BIGINT NOT NULL DEFAULT 0,
  `create_dept` BIGINT NOT NULL DEFAULT 0,
  `create_time` DATETIME(3) NOT NULL,
  `update_user` BIGINT NOT NULL DEFAULT 0,
  `update_time` DATETIME(3) NOT NULL,
  `status` SMALLINT NOT NULL DEFAULT 1,
  `is_deleted` SMALLINT NOT NULL DEFAULT 0,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_c_category_tenant_id` (`tenant_id`,`id`),
  KEY `ix_c_category_tree` (`tenant_id`,`is_deleted`,`status`,`parent_id`,`sort`,`id`),
  CONSTRAINT `ck_c_category_1` CHECK (lock_version >= 1),
  CONSTRAINT `ck_c_category_2` CHECK (status IN (1,2)),
  CONSTRAINT `ck_c_category_3` CHECK (is_deleted IN (0,1)),
  CONSTRAINT `ck_c_category_4` CHECK (id > 0),
  CONSTRAINT `ck_c_category_5` CHECK (CHAR_LENGTH(tenant_id) BETWEEN 1 AND 12),
  CONSTRAINT `fk_c_category_1` FOREIGN KEY (`tenant_id`,`parent_id`) REFERENCES `blade_commerce_category` (`tenant_id`,`id`) ON DELETE RESTRICT ON UPDATE RESTRICT
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='类目树';

CREATE TABLE `blade_commerce_product` (
  `id` BIGINT NOT NULL,
  `category_id` BIGINT NOT NULL,
  `code` VARCHAR(64) NOT NULL,
  `name` VARCHAR(200) NOT NULL,
  `delivery_type` VARCHAR(8) NOT NULL,
  `description` TEXT NOT NULL,
  `cover_attach_id` BIGINT NULL DEFAULT NULL,
  `sort` INT NOT NULL DEFAULT 0,
  `lock_version` BIGINT NOT NULL DEFAULT 1,
  `tenant_id` VARCHAR(12) NOT NULL,
  `create_user` BIGINT NOT NULL DEFAULT 0,
  `create_dept` BIGINT NOT NULL DEFAULT 0,
  `create_time` DATETIME(3) NOT NULL,
  `update_user` BIGINT NOT NULL DEFAULT 0,
  `update_time` DATETIME(3) NOT NULL,
  `status` SMALLINT NOT NULL DEFAULT 1,
  `is_deleted` SMALLINT NOT NULL DEFAULT 0,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_c_product_tenant_id` (`tenant_id`,`id`),
  UNIQUE KEY `uq_c_product_code` (`tenant_id`,`code`),
  KEY `ix_c_product_shop` (`tenant_id`,`is_deleted`,`status`,`category_id`,`sort`,`id`),
  CONSTRAINT `ck_c_product_1` CHECK (delivery_type IN ('CARD','FILE','SERVICE')),
  CONSTRAINT `ck_c_product_2` CHECK (lock_version >= 1),
  CONSTRAINT `ck_c_product_3` CHECK (status IN (1,2,3)),
  CONSTRAINT `ck_c_product_4` CHECK (is_deleted IN (0,1)),
  CONSTRAINT `ck_c_product_5` CHECK (id > 0),
  CONSTRAINT `ck_c_product_6` CHECK (CHAR_LENGTH(tenant_id) BETWEEN 1 AND 12),
  CONSTRAINT `fk_c_product_1` FOREIGN KEY (`tenant_id`,`category_id`) REFERENCES `blade_commerce_category` (`tenant_id`,`id`) ON DELETE RESTRICT ON UPDATE RESTRICT
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='商品';

CREATE TABLE `blade_commerce_sku` (
  `id` BIGINT NOT NULL,
  `product_id` BIGINT NOT NULL,
  `code` VARCHAR(64) NOT NULL,
  `name` VARCHAR(200) NOT NULL,
  `points_price` BIGINT NOT NULL,
  `sale_revision` BIGINT NOT NULL DEFAULT 1,
  `lock_version` BIGINT NOT NULL DEFAULT 1,
  `sort` INT NOT NULL DEFAULT 0,
  `tenant_id` VARCHAR(12) NOT NULL,
  `create_user` BIGINT NOT NULL DEFAULT 0,
  `create_dept` BIGINT NOT NULL DEFAULT 0,
  `create_time` DATETIME(3) NOT NULL,
  `update_user` BIGINT NOT NULL DEFAULT 0,
  `update_time` DATETIME(3) NOT NULL,
  `status` SMALLINT NOT NULL DEFAULT 1,
  `is_deleted` SMALLINT NOT NULL DEFAULT 0,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_c_sku_tenant_id` (`tenant_id`,`id`),
  UNIQUE KEY `uq_c_sku_code` (`tenant_id`,`code`),
  KEY `ix_c_sku_product` (`tenant_id`,`product_id`,`is_deleted`,`status`,`sort`,`id`),
  CONSTRAINT `ck_c_sku_1` CHECK (points_price > 0),
  CONSTRAINT `ck_c_sku_2` CHECK (sale_revision >= 1),
  CONSTRAINT `ck_c_sku_3` CHECK (lock_version >= 1),
  CONSTRAINT `ck_c_sku_4` CHECK (status IN (1,2)),
  CONSTRAINT `ck_c_sku_5` CHECK (is_deleted IN (0,1)),
  CONSTRAINT `ck_c_sku_6` CHECK (id > 0),
  CONSTRAINT `ck_c_sku_7` CHECK (CHAR_LENGTH(tenant_id) BETWEEN 1 AND 12),
  CONSTRAINT `fk_c_sku_1` FOREIGN KEY (`tenant_id`,`product_id`) REFERENCES `blade_commerce_product` (`tenant_id`,`id`) ON DELETE RESTRICT ON UPDATE RESTRICT
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='商品规格';

CREATE TABLE `blade_commerce_product_asset` (
  `id` BIGINT NOT NULL,
  `sku_id` BIGINT NOT NULL,
  `version` BIGINT NOT NULL,
  `attach_id` BIGINT NOT NULL,
  `resource_version` VARCHAR(64) NOT NULL,
  `display_name` VARCHAR(200) NOT NULL,
  `content_sha256` CHAR(64) NOT NULL,
  `tenant_id` VARCHAR(12) NOT NULL,
  `create_user` BIGINT NOT NULL DEFAULT 0,
  `create_dept` BIGINT NOT NULL DEFAULT 0,
  `create_time` DATETIME(3) NOT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_c_product_asset_tenant_id` (`tenant_id`,`id`),
  UNIQUE KEY `uq_c_product_asset_version` (`tenant_id`,`sku_id`,`version`),
  CONSTRAINT `ck_c_product_asset_1` CHECK (version >= 1),
  CONSTRAINT `ck_c_product_asset_2` CHECK (id > 0),
  CONSTRAINT `ck_c_product_asset_3` CHECK (CHAR_LENGTH(tenant_id) BETWEEN 1 AND 12),
  CONSTRAINT `fk_c_product_asset_1` FOREIGN KEY (`tenant_id`,`sku_id`) REFERENCES `blade_commerce_sku` (`tenant_id`,`id`) ON DELETE RESTRICT ON UPDATE RESTRICT
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='不可变资料绑定版本';

CREATE TABLE `blade_commerce_card_batch` (
  `id` BIGINT NOT NULL,
  `sku_id` BIGINT NOT NULL,
  `request_id` VARCHAR(64) NOT NULL,
  `source_name` VARCHAR(100) NOT NULL,
  `content_digest` CHAR(64) NOT NULL,
  `card_count` INT NOT NULL,
  `tenant_id` VARCHAR(12) NOT NULL,
  `create_user` BIGINT NOT NULL DEFAULT 0,
  `create_dept` BIGINT NOT NULL DEFAULT 0,
  `create_time` DATETIME(3) NOT NULL,
  `update_user` BIGINT NOT NULL DEFAULT 0,
  `update_time` DATETIME(3) NOT NULL,
  `status` SMALLINT NOT NULL DEFAULT 1,
  `is_deleted` SMALLINT NOT NULL DEFAULT 0,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_c_card_batch_tenant_id` (`tenant_id`,`id`),
  KEY `ix_c_card_batch_sku` (`tenant_id`,`sku_id`,`create_time`,`id`),
  CONSTRAINT `ck_c_card_batch_1` CHECK (card_count BETWEEN 1 AND 5000),
  CONSTRAINT `ck_c_card_batch_2` CHECK (status = 1),
  CONSTRAINT `ck_c_card_batch_3` CHECK (is_deleted IN (0,1)),
  CONSTRAINT `ck_c_card_batch_4` CHECK (id > 0),
  CONSTRAINT `ck_c_card_batch_5` CHECK (CHAR_LENGTH(tenant_id) BETWEEN 1 AND 12),
  CONSTRAINT `fk_c_card_batch_1` FOREIGN KEY (`tenant_id`,`sku_id`) REFERENCES `blade_commerce_sku` (`tenant_id`,`id`) ON DELETE RESTRICT ON UPDATE RESTRICT
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='卡密导入批次';

CREATE TABLE `blade_commerce_asset_account` (
  `id` BIGINT NOT NULL,
  `owner_id` BIGINT NOT NULL,
  `owner_dept_id` BIGINT NOT NULL DEFAULT 0,
  `asset_type` VARCHAR(16) NOT NULL,
  `available` BIGINT NOT NULL DEFAULT 0,
  `lock_version` BIGINT NOT NULL DEFAULT 0,
  `state_revision` BIGINT NOT NULL DEFAULT 1,
  `tenant_id` VARCHAR(12) NOT NULL,
  `create_user` BIGINT NOT NULL DEFAULT 0,
  `create_dept` BIGINT NOT NULL DEFAULT 0,
  `create_time` DATETIME(3) NOT NULL,
  `update_user` BIGINT NOT NULL DEFAULT 0,
  `update_time` DATETIME(3) NOT NULL,
  `status` SMALLINT NOT NULL DEFAULT 1,
  `is_deleted` SMALLINT NOT NULL DEFAULT 0,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_c_asset_account_tenant_id` (`tenant_id`,`id`),
  UNIQUE KEY `uq_c_asset_account_owner` (`tenant_id`,`owner_id`,`asset_type`),
  KEY `ix_c_asset_account_scope` (`tenant_id`,`is_deleted`,`status`,`owner_dept_id`,`owner_id`),
  CONSTRAINT `ck_c_asset_account_1` CHECK (asset_type = 'POINTS'),
  CONSTRAINT `ck_c_asset_account_2` CHECK (available >= 0),
  CONSTRAINT `ck_c_asset_account_3` CHECK (lock_version >= 0),
  CONSTRAINT `ck_c_asset_account_4` CHECK (state_revision >= 1),
  CONSTRAINT `ck_c_asset_account_5` CHECK (is_deleted = 0),
  CONSTRAINT `ck_c_asset_account_6` CHECK (status IN (1,2)),
  CONSTRAINT `ck_c_asset_account_7` CHECK (is_deleted IN (0,1)),
  CONSTRAINT `ck_c_asset_account_8` CHECK (id > 0),
  CONSTRAINT `ck_c_asset_account_9` CHECK (CHAR_LENGTH(tenant_id) BETWEEN 1 AND 12)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='积分账户';

CREATE TABLE `blade_commerce_order` (
  `id` BIGINT NOT NULL,
  `order_no` VARCHAR(32) NOT NULL,
  `buyer_id` BIGINT NOT NULL,
  `buyer_dept_id` BIGINT NOT NULL DEFAULT 0,
  `settlement_method` VARCHAR(16) NOT NULL,
  `unit` VARCHAR(8) NOT NULL,
  `total_points` BIGINT NOT NULL,
  `completed_time` DATETIME(3) NOT NULL,
  `tenant_id` VARCHAR(12) NOT NULL,
  `create_user` BIGINT NOT NULL DEFAULT 0,
  `create_dept` BIGINT NOT NULL DEFAULT 0,
  `create_time` DATETIME(3) NOT NULL,
  `update_user` BIGINT NOT NULL DEFAULT 0,
  `update_time` DATETIME(3) NOT NULL,
  `status` SMALLINT NOT NULL DEFAULT 1,
  `is_deleted` SMALLINT NOT NULL DEFAULT 0,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_c_order_tenant_id` (`tenant_id`,`id`),
  UNIQUE KEY `uq_c_order_no` (`order_no`),
  KEY `ix_c_order_buyer` (`tenant_id`,`buyer_id`,`completed_time`,`id`),
  KEY `ix_c_order_admin` (`tenant_id`,`buyer_dept_id`,`completed_time`,`id`),
  CONSTRAINT `ck_c_order_1` CHECK (settlement_method = 'POINTS'),
  CONSTRAINT `ck_c_order_2` CHECK (unit = 'POINT'),
  CONSTRAINT `ck_c_order_3` CHECK (total_points > 0),
  CONSTRAINT `ck_c_order_4` CHECK (is_deleted = 0),
  CONSTRAINT `ck_c_order_5` CHECK (status = 1),
  CONSTRAINT `ck_c_order_6` CHECK (is_deleted IN (0,1)),
  CONSTRAINT `ck_c_order_7` CHECK (id > 0),
  CONSTRAINT `ck_c_order_8` CHECK (CHAR_LENGTH(tenant_id) BETWEEN 1 AND 12)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='已完成兑换订单';

CREATE TABLE `blade_commerce_order_item` (
  `id` BIGINT NOT NULL,
  `order_id` BIGINT NOT NULL,
  `product_id` BIGINT NOT NULL,
  `sku_id` BIGINT NOT NULL,
  `product_name` VARCHAR(200) NOT NULL,
  `sku_name` VARCHAR(200) NOT NULL,
  `sku_code` VARCHAR(64) NOT NULL,
  `sale_revision` BIGINT NOT NULL,
  `delivery_type` VARCHAR(8) NOT NULL,
  `points_price` BIGINT NOT NULL,
  `quantity` INT NOT NULL,
  `total_points` BIGINT NOT NULL,
  `product_asset_id` BIGINT NULL DEFAULT NULL,
  `asset_display_name` VARCHAR(200) NULL DEFAULT NULL,
  `tenant_id` VARCHAR(12) NOT NULL,
  `create_user` BIGINT NOT NULL DEFAULT 0,
  `create_dept` BIGINT NOT NULL DEFAULT 0,
  `create_time` DATETIME(3) NOT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_c_order_item_tenant_id` (`tenant_id`,`id`),
  UNIQUE KEY `uq_c_order_item_order` (`tenant_id`,`order_id`),
  CONSTRAINT `ck_c_order_item_1` CHECK (delivery_type IN ('CARD','FILE','SERVICE')),
  CONSTRAINT `ck_c_order_item_2` CHECK (sale_revision >= 1),
  CONSTRAINT `ck_c_order_item_3` CHECK (points_price > 0),
  CONSTRAINT `ck_c_order_item_4` CHECK (total_points > 0),
  CONSTRAINT `ck_c_order_item_5` CHECK (quantity BETWEEN 1 AND 100),
  CONSTRAINT `ck_c_order_item_6` CHECK ((delivery_type IN ('CARD','SERVICE') AND product_asset_id IS NULL AND asset_display_name IS NULL) OR (delivery_type = 'FILE' AND quantity = 1 AND product_asset_id IS NOT NULL AND asset_display_name IS NOT NULL)),
  CONSTRAINT `ck_c_order_item_7` CHECK (id > 0),
  CONSTRAINT `ck_c_order_item_8` CHECK (CHAR_LENGTH(tenant_id) BETWEEN 1 AND 12),
  CONSTRAINT `fk_c_order_item_1` FOREIGN KEY (`tenant_id`,`order_id`) REFERENCES `blade_commerce_order` (`tenant_id`,`id`) ON DELETE RESTRICT ON UPDATE RESTRICT,
  CONSTRAINT `fk_c_order_item_2` FOREIGN KEY (`tenant_id`,`product_id`) REFERENCES `blade_commerce_product` (`tenant_id`,`id`) ON DELETE RESTRICT ON UPDATE RESTRICT,
  CONSTRAINT `fk_c_order_item_3` FOREIGN KEY (`tenant_id`,`sku_id`) REFERENCES `blade_commerce_sku` (`tenant_id`,`id`) ON DELETE RESTRICT ON UPDATE RESTRICT,
  CONSTRAINT `fk_c_order_item_4` FOREIGN KEY (`tenant_id`,`product_asset_id`) REFERENCES `blade_commerce_product_asset` (`tenant_id`,`id`) ON DELETE RESTRICT ON UPDATE RESTRICT
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='不可变成交快照';

CREATE TABLE `blade_commerce_card` (
  `id` BIGINT NOT NULL,
  `sku_id` BIGINT NOT NULL,
  `batch_id` BIGINT NOT NULL,
  `ciphertext` VARBINARY(1024) NOT NULL,
  `key_version` VARCHAR(32) NOT NULL,
  `content_hash` CHAR(64) NOT NULL,
  `order_item_id` BIGINT NULL DEFAULT NULL,
  `sold_time` DATETIME(3) NULL DEFAULT NULL,
  `tenant_id` VARCHAR(12) NOT NULL,
  `create_user` BIGINT NOT NULL DEFAULT 0,
  `create_dept` BIGINT NOT NULL DEFAULT 0,
  `create_time` DATETIME(3) NOT NULL,
  `update_user` BIGINT NOT NULL DEFAULT 0,
  `update_time` DATETIME(3) NOT NULL,
  `status` SMALLINT NOT NULL DEFAULT 1,
  `is_deleted` SMALLINT NOT NULL DEFAULT 0,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_c_card_tenant_id` (`tenant_id`,`id`),
  UNIQUE KEY `uq_c_card_hash` (`tenant_id`,`sku_id`,`content_hash`),
  KEY `ix_c_card_available` (`tenant_id`,`sku_id`,`is_deleted`,`status`,`id`),
  KEY `ix_c_card_batch` (`tenant_id`,`batch_id`,`id`),
  CONSTRAINT `ck_c_card_1` CHECK ((status = 2 AND order_item_id IS NOT NULL AND sold_time IS NOT NULL) OR (status IN (1,3) AND order_item_id IS NULL AND sold_time IS NULL)),
  CONSTRAINT `ck_c_card_2` CHECK (is_deleted = 0),
  CONSTRAINT `ck_c_card_3` CHECK (status IN (1,2,3)),
  CONSTRAINT `ck_c_card_4` CHECK (is_deleted IN (0,1)),
  CONSTRAINT `ck_c_card_5` CHECK (id > 0),
  CONSTRAINT `ck_c_card_6` CHECK (CHAR_LENGTH(tenant_id) BETWEEN 1 AND 12),
  CONSTRAINT `fk_c_card_1` FOREIGN KEY (`tenant_id`,`sku_id`) REFERENCES `blade_commerce_sku` (`tenant_id`,`id`) ON DELETE RESTRICT ON UPDATE RESTRICT,
  CONSTRAINT `fk_c_card_2` FOREIGN KEY (`tenant_id`,`batch_id`) REFERENCES `blade_commerce_card_batch` (`tenant_id`,`id`) ON DELETE RESTRICT ON UPDATE RESTRICT,
  CONSTRAINT `fk_c_card_3` FOREIGN KEY (`tenant_id`,`order_item_id`) REFERENCES `blade_commerce_order_item` (`tenant_id`,`id`) ON DELETE RESTRICT ON UPDATE RESTRICT
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='加密卡密库存';

CREATE TABLE `blade_commerce_asset_entry` (
  `id` BIGINT NOT NULL,
  `account_id` BIGINT NOT NULL,
  `account_revision` BIGINT NOT NULL,
  `delta` BIGINT NOT NULL,
  `before_value` BIGINT NOT NULL,
  `after_value` BIGINT NOT NULL,
  `source_type` VARCHAR(16) NOT NULL,
  `source_id` BIGINT NOT NULL,
  `reason` VARCHAR(500) NOT NULL,
  `reversal_of_id` BIGINT NULL DEFAULT NULL,
  `tenant_id` VARCHAR(12) NOT NULL,
  `create_user` BIGINT NOT NULL DEFAULT 0,
  `create_dept` BIGINT NOT NULL DEFAULT 0,
  `create_time` DATETIME(3) NOT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_c_asset_entry_tenant_id` (`tenant_id`,`id`),
  UNIQUE KEY `uq_c_asset_entry_revision` (`tenant_id`,`account_id`,`account_revision`),
  UNIQUE KEY `uq_c_asset_entry_source` (`tenant_id`,`account_id`,`source_type`,`source_id`),
  UNIQUE KEY `uq_c_asset_entry_reversal` (`tenant_id`,`reversal_of_id`),
  CONSTRAINT `ck_c_asset_entry_1` CHECK (account_revision >= 1),
  CONSTRAINT `ck_c_asset_entry_2` CHECK (delta <> 0),
  CONSTRAINT `ck_c_asset_entry_3` CHECK (before_value >= 0),
  CONSTRAINT `ck_c_asset_entry_4` CHECK (after_value >= 0),
  CONSTRAINT `ck_c_asset_entry_5` CHECK (source_type IN ('MANUAL','REVERSAL','REDEMPTION')),
  CONSTRAINT `ck_c_asset_entry_6` CHECK ((source_type = 'REVERSAL' AND reversal_of_id IS NOT NULL) OR (source_type <> 'REVERSAL' AND reversal_of_id IS NULL)),
  CONSTRAINT `ck_c_asset_entry_7` CHECK (id > 0),
  CONSTRAINT `ck_c_asset_entry_8` CHECK (CHAR_LENGTH(tenant_id) BETWEEN 1 AND 12),
  CONSTRAINT `fk_c_asset_entry_1` FOREIGN KEY (`tenant_id`,`account_id`) REFERENCES `blade_commerce_asset_account` (`tenant_id`,`id`) ON DELETE RESTRICT ON UPDATE RESTRICT,
  CONSTRAINT `fk_c_asset_entry_2` FOREIGN KEY (`tenant_id`,`reversal_of_id`) REFERENCES `blade_commerce_asset_entry` (`tenant_id`,`id`) ON DELETE RESTRICT ON UPDATE RESTRICT
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='不可变资产账本';

CREATE TABLE `blade_commerce_settlement` (
  `id` BIGINT NOT NULL,
  `order_id` BIGINT NOT NULL,
  `method` VARCHAR(16) NOT NULL,
  `unit` VARCHAR(8) NOT NULL,
  `amount` BIGINT NOT NULL,
  `asset_entry_id` BIGINT NOT NULL,
  `tenant_id` VARCHAR(12) NOT NULL,
  `create_user` BIGINT NOT NULL DEFAULT 0,
  `create_dept` BIGINT NOT NULL DEFAULT 0,
  `create_time` DATETIME(3) NOT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_c_settlement_tenant_id` (`tenant_id`,`id`),
  UNIQUE KEY `uq_c_settlement_order` (`tenant_id`,`order_id`),
  UNIQUE KEY `uq_c_settlement_entry` (`tenant_id`,`asset_entry_id`),
  CONSTRAINT `ck_c_settlement_1` CHECK (method = 'POINTS'),
  CONSTRAINT `ck_c_settlement_2` CHECK (unit = 'POINT'),
  CONSTRAINT `ck_c_settlement_3` CHECK (amount > 0),
  CONSTRAINT `ck_c_settlement_4` CHECK (id > 0),
  CONSTRAINT `ck_c_settlement_5` CHECK (CHAR_LENGTH(tenant_id) BETWEEN 1 AND 12),
  CONSTRAINT `fk_c_settlement_1` FOREIGN KEY (`tenant_id`,`order_id`) REFERENCES `blade_commerce_order` (`tenant_id`,`id`) ON DELETE RESTRICT ON UPDATE RESTRICT,
  CONSTRAINT `fk_c_settlement_2` FOREIGN KEY (`tenant_id`,`asset_entry_id`) REFERENCES `blade_commerce_asset_entry` (`tenant_id`,`id`) ON DELETE RESTRICT ON UPDATE RESTRICT
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='不可变结算事实';

CREATE TABLE `blade_commerce_entitlement` (
  `id` BIGINT NOT NULL,
  `buyer_id` BIGINT NOT NULL,
  `buyer_dept_id` BIGINT NOT NULL DEFAULT 0,
  `order_item_id` BIGINT NOT NULL,
  `product_asset_id` BIGINT NOT NULL,
  `tenant_id` VARCHAR(12) NOT NULL,
  `create_user` BIGINT NOT NULL DEFAULT 0,
  `create_dept` BIGINT NOT NULL DEFAULT 0,
  `create_time` DATETIME(3) NOT NULL,
  `update_user` BIGINT NOT NULL DEFAULT 0,
  `update_time` DATETIME(3) NOT NULL,
  `status` SMALLINT NOT NULL DEFAULT 1,
  `is_deleted` SMALLINT NOT NULL DEFAULT 0,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_c_entitlement_tenant_id` (`tenant_id`,`id`),
  UNIQUE KEY `uq_c_entitlement_item` (`tenant_id`,`order_item_id`),
  KEY `ix_c_entitlement_buyer` (`tenant_id`,`buyer_id`,`status`,`id`),
  CONSTRAINT `ck_c_entitlement_1` CHECK (is_deleted = 0),
  CONSTRAINT `ck_c_entitlement_2` CHECK (status = 1),
  CONSTRAINT `ck_c_entitlement_3` CHECK (is_deleted IN (0,1)),
  CONSTRAINT `ck_c_entitlement_4` CHECK (id > 0),
  CONSTRAINT `ck_c_entitlement_5` CHECK (CHAR_LENGTH(tenant_id) BETWEEN 1 AND 12),
  CONSTRAINT `fk_c_entitlement_1` FOREIGN KEY (`tenant_id`,`order_item_id`) REFERENCES `blade_commerce_order_item` (`tenant_id`,`id`) ON DELETE RESTRICT ON UPDATE RESTRICT,
  CONSTRAINT `fk_c_entitlement_2` FOREIGN KEY (`tenant_id`,`product_asset_id`) REFERENCES `blade_commerce_product_asset` (`tenant_id`,`id`) ON DELETE RESTRICT ON UPDATE RESTRICT
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='成交资料权益';

CREATE TABLE `blade_commerce_delivery` (
  `id` BIGINT NOT NULL,
  `order_item_id` BIGINT NOT NULL,
  `unit_no` INT NOT NULL,
  `delivery_type` VARCHAR(8) NOT NULL,
  `card_id` BIGINT NULL DEFAULT NULL,
  `entitlement_id` BIGINT NULL DEFAULT NULL,
  `tenant_id` VARCHAR(12) NOT NULL,
  `create_user` BIGINT NOT NULL DEFAULT 0,
  `create_dept` BIGINT NOT NULL DEFAULT 0,
  `create_time` DATETIME(3) NOT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_c_delivery_tenant_id` (`tenant_id`,`id`),
  UNIQUE KEY `uq_c_delivery_unit` (`tenant_id`,`order_item_id`,`unit_no`),
  UNIQUE KEY `uq_c_delivery_card` (`tenant_id`,`card_id`),
  UNIQUE KEY `uq_c_delivery_entitlement` (`tenant_id`,`entitlement_id`),
  CONSTRAINT `ck_c_delivery_1` CHECK (unit_no BETWEEN 1 AND 100),
  CONSTRAINT `ck_c_delivery_2` CHECK ((delivery_type = 'CARD' AND card_id IS NOT NULL AND entitlement_id IS NULL) OR (delivery_type = 'FILE' AND unit_no = 1 AND card_id IS NULL AND entitlement_id IS NOT NULL)),
  CONSTRAINT `ck_c_delivery_3` CHECK (id > 0),
  CONSTRAINT `ck_c_delivery_4` CHECK (CHAR_LENGTH(tenant_id) BETWEEN 1 AND 12),
  CONSTRAINT `fk_c_delivery_1` FOREIGN KEY (`tenant_id`,`order_item_id`) REFERENCES `blade_commerce_order_item` (`tenant_id`,`id`) ON DELETE RESTRICT ON UPDATE RESTRICT,
  CONSTRAINT `fk_c_delivery_2` FOREIGN KEY (`tenant_id`,`card_id`) REFERENCES `blade_commerce_card` (`tenant_id`,`id`) ON DELETE RESTRICT ON UPDATE RESTRICT,
  CONSTRAINT `fk_c_delivery_3` FOREIGN KEY (`tenant_id`,`entitlement_id`) REFERENCES `blade_commerce_entitlement` (`tenant_id`,`id`) ON DELETE RESTRICT ON UPDATE RESTRICT
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='不可变逐份交付事实';

CREATE TABLE `blade_commerce_service_binding` (
  `sku_id` bigint NOT NULL,
  `provider_code` varchar(32) COLLATE utf8mb4_bin NOT NULL,
  `version_id` varchar(128) COLLATE utf8mb4_bin NOT NULL,
  `display_json` json NOT NULL,
  `tenant_id` varchar(12) NOT NULL,
  `create_user` bigint NOT NULL,
  `create_time` datetime(3) NOT NULL,
  `update_user` bigint NOT NULL,
  `update_time` datetime(3) NOT NULL,
  PRIMARY KEY (`tenant_id`,`sku_id`),
  CONSTRAINT `fk_c_service_binding_1` FOREIGN KEY (`tenant_id`,`sku_id`) REFERENCES `blade_commerce_sku` (`tenant_id`,`id`) ON DELETE RESTRICT ON UPDATE RESTRICT
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `blade_commerce_fulfillment_task` (
  `id` bigint NOT NULL,
  `order_id` bigint NOT NULL,
  `buyer_id` bigint NOT NULL,
  `provider_code` varchar(32) COLLATE utf8mb4_bin NOT NULL,
  `version_id` varchar(128) COLLATE utf8mb4_bin NOT NULL,
  `quantity` int NOT NULL,
  `display_json` json NOT NULL,
  `state` smallint NOT NULL DEFAULT 0,
  `resource_id` varchar(128) COLLATE utf8mb4_bin NOT NULL DEFAULT '',
  `failure_code` varchar(64) COLLATE utf8mb4_bin NOT NULL DEFAULT '',
  `next_attempt` datetime(3) NULL,
  `lease_token` bigint NOT NULL DEFAULT 0,
  `tenant_id` varchar(12) NOT NULL,
  `create_time` datetime(3) NOT NULL,
  `update_time` datetime(3) NOT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_c_fulfillment_order` (`tenant_id`,`order_id`),
  KEY `idx_c_fulfillment_due` (`tenant_id`,`next_attempt`,`id`),
  CONSTRAINT `ck_c_fulfillment_state` CHECK (state BETWEEN 0 AND 4),
  CONSTRAINT `ck_c_fulfillment_quantity` CHECK (quantity BETWEEN 1 AND 100),
  CONSTRAINT `fk_c_fulfillment_order` FOREIGN KEY (`tenant_id`,`order_id`) REFERENCES `blade_commerce_order` (`tenant_id`,`id`) ON DELETE RESTRICT ON UPDATE RESTRICT
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `blade_commerce_request` (
  `id` BIGINT NOT NULL,
  `actor_id` BIGINT NOT NULL,
  `operation` VARCHAR(32) NOT NULL,
  `request_id` VARCHAR(64) NOT NULL,
  `params_digest` CHAR(64) NOT NULL,
  `result_type` VARCHAR(16) NOT NULL,
  `result_id` BIGINT NOT NULL,
  `tenant_id` VARCHAR(12) NOT NULL,
  `create_user` BIGINT NOT NULL DEFAULT 0,
  `create_dept` BIGINT NOT NULL DEFAULT 0,
  `create_time` DATETIME(3) NOT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_c_request_tenant_id` (`tenant_id`,`id`),
  UNIQUE KEY `uq_c_request_key` (`tenant_id`,`actor_id`,`operation`,`request_id`),
  CONSTRAINT `ck_c_request_1` CHECK (operation IN ('REDEEM','ADJUST','REVERSE','IMPORT_CARDS')),
  CONSTRAINT `ck_c_request_2` CHECK (result_type IN ('ORDER','ENTRY','BATCH')),
  CONSTRAINT `ck_c_request_3` CHECK (actor_id > 0),
  CONSTRAINT `ck_c_request_4` CHECK (result_id > 0),
  CONSTRAINT `ck_c_request_5` CHECK (id > 0),
  CONSTRAINT `ck_c_request_6` CHECK (CHAR_LENGTH(tenant_id) BETWEEN 1 AND 12)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='成功业务幂等凭据';

-- VPN 存量账户绑定。面板用户名在首期 HK 资源池中永久保留。
CREATE TABLE IF NOT EXISTS `blade_vpn_account` (
  `id` BIGINT NOT NULL,
  `panel_key` VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `username` VARCHAR(32) CHARACTER SET ascii COLLATE ascii_general_ci NOT NULL,
  `remote_created_at` VARCHAR(35) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `owner_user_id` BIGINT NOT NULL,
  `owner_dept_id` BIGINT NOT NULL DEFAULT 0,
  `tenant_id` VARCHAR(12) NOT NULL,
  `create_user` BIGINT NOT NULL DEFAULT 0,
  `create_dept` BIGINT NOT NULL DEFAULT 0,
  `create_time` DATETIME(3) NOT NULL,
  `update_user` BIGINT NOT NULL DEFAULT 0,
  `update_time` DATETIME(3) NOT NULL,
  `status` SMALLINT NOT NULL DEFAULT 1 COMMENT '1-有效',
  `is_deleted` SMALLINT NOT NULL DEFAULT 0,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_vpn_account_remote` (`panel_key`, `username`),
  KEY `idx_vpn_account_page` (`tenant_id`, `panel_key`, `is_deleted`, `status`, `id`),
  KEY `idx_vpn_account_user` (`tenant_id`, `owner_user_id`, `is_deleted`),
  KEY `idx_vpn_account_dept` (`tenant_id`, `owner_dept_id`, `is_deleted`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

-- VPN 账户写入操作及跨副本去重。一次只接受一个未完成的账户动作。
CREATE TABLE IF NOT EXISTS `blade_vpn_account_operation` (
  `id` BIGINT NOT NULL,
  `request_id` VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `action` VARCHAR(12) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `account_id` BIGINT NOT NULL,
  `panel_key` VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'hk',
  `username` VARCHAR(32) CHARACTER SET ascii COLLATE ascii_general_ci NOT NULL,
  `remote_created_at` VARCHAR(35) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '',
  `creation_marker` VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '',
  `protocol` VARCHAR(12) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '',
  `owner_user_id` BIGINT NOT NULL,
  `owner_dept_id` BIGINT NOT NULL DEFAULT 0,
  `desired_enabled` TINYINT(1) NULL,
  `quota_bytes` BIGINT NULL,
  `expires_at` BIGINT NULL,
  `reason` VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '',
  `active_account_id` BIGINT GENERATED ALWAYS AS (CASE WHEN `status` IN (1,2,3) AND `is_deleted` = 0 THEN `account_id` ELSE NULL END) STORED,
  `tenant_id` VARCHAR(12) NOT NULL,
  `create_user` BIGINT NOT NULL DEFAULT 0,
  `create_dept` BIGINT NOT NULL DEFAULT 0,
  `create_time` DATETIME(3) NOT NULL,
  `update_user` BIGINT NOT NULL DEFAULT 0,
  `update_time` DATETIME(3) NOT NULL,
  `status` SMALLINT NOT NULL DEFAULT 1 COMMENT '1-待处理 2-已领取 3-待核实 4-已配置 5-已拒绝',
  `is_deleted` SMALLINT NOT NULL DEFAULT 0,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_vpn_operation_request` (`tenant_id`, `create_user`, `request_id`),
  UNIQUE KEY `uk_vpn_operation_active` (`active_account_id`),
  KEY `idx_vpn_operation_recent` (`tenant_id`, `create_user`, `is_deleted`, `id`),
  KEY `idx_vpn_operation_panel_active` (`panel_key`, `status`, `is_deleted`),
  CONSTRAINT `chk_vpn_operation_status` CHECK (`status` IN (1,2,3,4,5)),
  CONSTRAINT `chk_vpn_operation_action` CHECK (`action` IN (_ascii'create',_ascii'state',_ascii'quota',_ascii'expiry')),
  CONSTRAINT `chk_vpn_operation_values` CHECK ((`quota_bytes` IS NULL OR `quota_bytes` >= 0) AND (`expires_at` IS NULL OR `expires_at` >= 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

-- VPN 套餐目录和发布快照。编码在租户内永久占用。
CREATE TABLE IF NOT EXISTS `blade_vpn_plan` (
  `id` BIGINT NOT NULL,
  `code` VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `published_version_id` BIGINT DEFAULT NULL,
  `draft_version_id` BIGINT DEFAULT NULL,
  `default_panel_id` bigint NULL,
  `revision` BIGINT NOT NULL DEFAULT 1,
  `tenant_id` VARCHAR(12) NOT NULL,
  `create_user` BIGINT NOT NULL DEFAULT 0,
  `create_dept` BIGINT NOT NULL DEFAULT 0,
  `create_time` DATETIME(3) NOT NULL,
  `update_user` BIGINT NOT NULL DEFAULT 0,
  `update_time` DATETIME(3) NOT NULL,
  `status` SMALLINT NOT NULL DEFAULT 1,
  `is_deleted` SMALLINT NOT NULL DEFAULT 0,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_vpn_plan_code` (`tenant_id`, `code`),
  UNIQUE KEY `uk_vpn_plan_tenant_id` (`tenant_id`, `id`),
  KEY `idx_vpn_plan_list` (`tenant_id`, `is_deleted`, `id`),
  CONSTRAINT `chk_vpn_plan_status` CHECK (`status` IN (1,2,3)),
  CONSTRAINT `chk_vpn_plan_revision` CHECK (`revision` > 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE IF NOT EXISTS `blade_vpn_plan_version` (
  `id` BIGINT NOT NULL,
  `plan_id` BIGINT NOT NULL,
  `version_no` INT NOT NULL,
  `name` VARCHAR(80) NOT NULL,
  `duration_days` INT NOT NULL,
  `quota_bytes` BIGINT NOT NULL,
  `pool_key` VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `published_at` DATETIME(3) DEFAULT NULL,
  `tenant_id` VARCHAR(12) NOT NULL,
  `create_user` BIGINT NOT NULL DEFAULT 0,
  `create_dept` BIGINT NOT NULL DEFAULT 0,
  `create_time` DATETIME(3) NOT NULL,
  `update_user` BIGINT NOT NULL DEFAULT 0,
  `update_time` DATETIME(3) NOT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_vpn_plan_version_no` (`tenant_id`, `plan_id`, `version_no`),
  CONSTRAINT `fk_vpn_plan_version` FOREIGN KEY (`tenant_id`, `plan_id`) REFERENCES `blade_vpn_plan` (`tenant_id`, `id`) ON DELETE RESTRICT ON UPDATE RESTRICT,
  CONSTRAINT `chk_vpn_plan_version_terms` CHECK (`version_no` > 0 AND `duration_days` BETWEEN 1 AND 3650 AND `quota_bytes` > 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

-- VPN 平台全局面板。面板标识永久保留，探测数据独立于配置修订。
CREATE TABLE IF NOT EXISTS `blade_vpn_panel` (
  `id` BIGINT NOT NULL,
  `panel_key` VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `name` VARCHAR(80) NOT NULL,
  `origin` VARCHAR(255) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `admin_username` VARBINARY(192) NOT NULL,
  `admin_password` VARBINARY(576) NOT NULL,
  `create_protocol` VARCHAR(12) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '',
  `revision` BIGINT NOT NULL,
  `probe_status` SMALLINT NOT NULL DEFAULT 0,
  `probe_version` VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '',
  `sampled_at` DATETIME(3) NULL,
  `create_user` BIGINT NOT NULL DEFAULT 0,
  `create_dept` BIGINT NOT NULL DEFAULT 0,
  `create_time` DATETIME(3) NOT NULL,
  `update_user` BIGINT NOT NULL DEFAULT 0,
  `update_time` DATETIME(3) NOT NULL,
  `status` SMALLINT NOT NULL COMMENT '1-启用 2-停用',
  `is_deleted` SMALLINT NOT NULL DEFAULT 0,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_vpn_panel_key` (`panel_key`),
  KEY `idx_vpn_panel_page` (`is_deleted`,`id`),
  CONSTRAINT `chk_vpn_panel_status` CHECK (`status` IN (1,2)),
  CONSTRAINT `chk_vpn_panel_probe` CHECK (`probe_status` BETWEEN 0 AND 4),
  CONSTRAINT `chk_vpn_panel_protocol` CHECK (`create_protocol` IN ('','vless','vmess','trojan'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

-- VPN 面板与租户套餐关系，按套餐 ID 保留跨版本绑定。
CREATE TABLE IF NOT EXISTS `blade_vpn_panel_plan` (
  `panel_id` BIGINT NOT NULL,
  `plan_id` BIGINT NOT NULL,
  `tenant_id` VARCHAR(12) NOT NULL,
  `create_user` BIGINT NOT NULL DEFAULT 0,
  `create_dept` BIGINT NOT NULL DEFAULT 0,
  `create_time` DATETIME(3) NOT NULL,
  `update_user` BIGINT NOT NULL DEFAULT 0,
  `update_time` DATETIME(3) NOT NULL,
  `status` SMALLINT NOT NULL COMMENT '1-启用 2-停用',
  PRIMARY KEY (`panel_id`, `tenant_id`, `plan_id`),
  KEY `idx_vpn_panel_plan_candidates` (`tenant_id`, `plan_id`, `status`, `panel_id`),
  CONSTRAINT `fk_vpn_panel_plan_panel` FOREIGN KEY (`panel_id`) REFERENCES `blade_vpn_panel` (`id`) ON DELETE RESTRICT ON UPDATE RESTRICT,
  CONSTRAINT `fk_vpn_panel_plan_plan` FOREIGN KEY (`tenant_id`, `plan_id`) REFERENCES `blade_vpn_plan` (`tenant_id`, `id`) ON DELETE RESTRICT ON UPDATE RESTRICT,
  CONSTRAINT `chk_vpn_panel_plan_status` CHECK (`status` IN (1,2))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

-- 邮箱验证码与持久浏览器会话
CREATE TABLE IF NOT EXISTS blade_auth_email_binding (
 id bigint PRIMARY KEY, tenant_id varchar(12) NOT NULL, email varchar(254) NOT NULL,
 user_id bigint NOT NULL, profile_revision bigint NOT NULL DEFAULT 0
);

CREATE UNIQUE INDEX uk_email_binding ON blade_auth_email_binding(tenant_id,email);

CREATE UNIQUE INDEX uk_email_user ON blade_auth_email_binding(tenant_id,user_id);

CREATE TABLE IF NOT EXISTS blade_auth_email_code (
 `key` varchar(64) PRIMARY KEY, tenant_id varchar(12) NOT NULL, user_id bigint NOT NULL,
 profile_revision bigint NOT NULL DEFAULT 0, digest varchar(64) NOT NULL, nonce varchar(64) NOT NULL,
 expires_at bigint NOT NULL, attempts int NOT NULL DEFAULT 0
);

CREATE INDEX idx_email_code_user ON blade_auth_email_code(tenant_id,user_id);

CREATE TABLE IF NOT EXISTS blade_auth_email_rate (
 `key` varchar(64) PRIMARY KEY, tenant_id varchar(12) NOT NULL, count bigint NOT NULL, expires_at bigint NOT NULL
);

CREATE TABLE IF NOT EXISTS blade_auth_email_flow (
 `key` varchar(64) PRIMARY KEY, slot varchar(64) NOT NULL,
 tenant_id varchar(12) NOT NULL, user_id bigint NOT NULL, purpose varchar(24) NOT NULL,
 email varchar(254) NOT NULL, revision bigint NOT NULL DEFAULT 0,
 password_digest varchar(64) NOT NULL, challenge varchar(64) NOT NULL DEFAULT '',
 digest varchar(64) NOT NULL, expires_at bigint NOT NULL, attempts int NOT NULL DEFAULT 0
);

CREATE UNIQUE INDEX uk_email_flow_slot ON blade_auth_email_flow(slot);

CREATE INDEX idx_email_flow_tenant ON blade_auth_email_flow(tenant_id);

CREATE INDEX idx_email_flow_user ON blade_auth_email_flow(user_id);

CREATE INDEX idx_email_flow_expiry ON blade_auth_email_flow(expires_at);

CREATE TABLE IF NOT EXISTS blade_auth_email_recovery (
 id bigint PRIMARY KEY, tenant_id varchar(12) NOT NULL, user_id bigint NOT NULL,
 actor_id bigint NOT NULL, revision bigint NOT NULL, reference varchar(80) NOT NULL,
 created_at bigint NOT NULL, expires_at bigint NOT NULL
);

CREATE INDEX idx_recovery_user ON blade_auth_email_recovery(tenant_id, user_id);

CREATE TABLE IF NOT EXISTS blade_auth_browser_session (
 id varchar(64) PRIMARY KEY, owner_tenant varchar(12) NOT NULL, user_id bigint NOT NULL,
 family_id varchar(64) NOT NULL, authentication_method varchar(24) NOT NULL,
 authenticated_at bigint NOT NULL, absolute_expires_at bigint NOT NULL,
 last_used_at bigint NOT NULL, remembered boolean NOT NULL,
 policy_version bigint NOT NULL, security_revision bigint NOT NULL, tenant_revision bigint NOT NULL,
 email_revision bigint NOT NULL, password_digest varchar(64) NOT NULL,
 credential_digest varchar(64) NOT NULL, version bigint NOT NULL, revoked_at bigint NOT NULL DEFAULT 0
);

CREATE UNIQUE INDEX uk_browser_session_family ON blade_auth_browser_session(family_id);

CREATE INDEX idx_session_owner ON blade_auth_browser_session(owner_tenant, user_id);

CREATE INDEX idx_session_expiry ON blade_auth_browser_session(absolute_expires_at);

CREATE TABLE IF NOT EXISTS blade_auth_session_consumed (
 session_id varchar(64) NOT NULL, digest varchar(64) NOT NULL, expires_at bigint NOT NULL,
 PRIMARY KEY(session_id, digest)
);

CREATE INDEX idx_consumed_expiry ON blade_auth_session_consumed(expires_at);

-- 租户订阅与持久开通任务共用一条记录。匿名系统执行使用主体 0。
CREATE TABLE IF NOT EXISTS `blade_vpn_subscription` (
  `id` bigint NOT NULL,
  `source` varchar(8) COLLATE utf8mb4_bin NOT NULL,
  `request_id` varchar(64) COLLATE utf8mb4_bin NOT NULL,
  `order_id` bigint NOT NULL DEFAULT 0,
  `owner_user_id` bigint NOT NULL,
  `owner_dept_id` bigint NOT NULL DEFAULT 0,
  `version_id` bigint NOT NULL,
  `plan_id` bigint NOT NULL DEFAULT 0,
  `version_no` int NOT NULL DEFAULT 0,
  `plan_name` varchar(120) NOT NULL DEFAULT '',
  `duration_days` int NOT NULL DEFAULT 0,
  `quota_bytes` bigint NOT NULL DEFAULT 0,
  `panel_id` bigint NOT NULL DEFAULT 0,
  `panel_key` varchar(32) COLLATE utf8mb4_bin NOT NULL DEFAULT '',
  `protocol` varchar(12) COLLATE utf8mb4_bin NOT NULL DEFAULT '',
  `creation_marker` varchar(80) COLLATE utf8mb4_bin NOT NULL DEFAULT '',
  `remote_created_at` varchar(40) COLLATE utf8mb4_bin NOT NULL DEFAULT '',
  `provisional_expiry` bigint NOT NULL DEFAULT 0,
  `starts_at` bigint NOT NULL DEFAULT 0,
  `expires_at` bigint NOT NULL DEFAULT 0,
  `failure_code` varchar(40) COLLATE utf8mb4_bin NOT NULL DEFAULT '',
  `holds_slot` tinyint NOT NULL DEFAULT 0,
  `active_owner` bigint GENERATED ALWAYS AS (CASE WHEN holds_slot = 1 AND is_deleted = 0 THEN owner_user_id ELSE NULL END) STORED,
  `next_attempt` datetime(3) NULL,
  `lease_token` bigint NOT NULL DEFAULT 0,
  `tenant_id` varchar(12) COLLATE utf8mb4_bin NOT NULL,
  `create_user` bigint NOT NULL DEFAULT 0,
  `create_dept` bigint NOT NULL DEFAULT 0,
  `create_time` datetime(3) NOT NULL,
  `update_user` bigint NOT NULL DEFAULT 0,
  `update_time` datetime(3) NOT NULL,
  `status` smallint NOT NULL DEFAULT 1,
  `is_deleted` smallint NOT NULL DEFAULT 0,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_vpn_sub_request` (`tenant_id`,`source`,`create_user`,`request_id`),
  UNIQUE KEY `uk_vpn_sub_active_owner` (`tenant_id`,`active_owner`),
  KEY `idx_vpn_sub_owner` (`tenant_id`,`owner_user_id`,`id`),
  KEY `idx_vpn_sub_due` (`next_attempt`,`id`),
  KEY `idx_vpn_sub_panel` (`panel_key`,`status`),
  CONSTRAINT `ck_vpn_sub_status` CHECK (status BETWEEN 1 AND 6),
  CONSTRAINT `ck_vpn_sub_source` CHECK ((source = 'operator' AND order_id = 0 AND create_user > 0) OR (source = 'commerce' AND order_id > 0 AND create_user = 0))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci;
