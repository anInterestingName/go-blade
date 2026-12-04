-- 000003_add_resource_tables.up.sql
-- 新增资源与附件管理微服务表 (blade_attach, blade_oss)

CREATE TABLE IF NOT EXISTS blade_attach (
  id bigint NOT NULL,
  tenant_id varchar(12) NOT NULL DEFAULT '000000',
  link varchar(500) NOT NULL DEFAULT '',
  domain varchar(255) NOT NULL DEFAULT '',
  name varchar(255) NOT NULL DEFAULT '',
  original_name varchar(255) NOT NULL DEFAULT '',
  extension varchar(32) NOT NULL DEFAULT '',
  attach_size bigint DEFAULT 0,
  content_type varchar(128) DEFAULT '',
  create_user bigint DEFAULT 0,
  create_dept bigint DEFAULT 0,
  create_time datetime DEFAULT CURRENT_TIMESTAMP,
  update_user bigint DEFAULT 0,
  update_time datetime DEFAULT CURRENT_TIMESTAMP,
  status smallint DEFAULT 1,
  is_deleted smallint DEFAULT 0,
  PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS blade_oss (
  id bigint NOT NULL,
  tenant_id varchar(12) NOT NULL DEFAULT '000000',
  category varchar(32) NOT NULL DEFAULT 'local',
  oss_code varchar(64) NOT NULL DEFAULT '',
  endpoint varchar(255) NOT NULL DEFAULT '',
  access_key varchar(255) NOT NULL DEFAULT '',
  secret_key varchar(500) NOT NULL DEFAULT '',
  bucket_name varchar(128) NOT NULL DEFAULT 'blade',
  region varchar(64) NOT NULL DEFAULT 'us-east-1',
  base_dir varchar(255) DEFAULT '',
  remark varchar(255) DEFAULT '',
  create_user bigint DEFAULT 0,
  create_dept bigint DEFAULT 0,
  create_time datetime DEFAULT CURRENT_TIMESTAMP,
  update_user bigint DEFAULT 0,
  update_time datetime DEFAULT CURRENT_TIMESTAMP,
  status smallint DEFAULT 1,
  is_deleted smallint DEFAULT 0,
  PRIMARY KEY (id)
);
