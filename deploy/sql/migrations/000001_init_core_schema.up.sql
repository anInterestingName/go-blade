-- 000001_init_core_schema.up.sql
-- go-blade 核心基础表增量迁移基线 (11 张基础核心表)

CREATE TABLE IF NOT EXISTS blade_tenant (
  id bigint NOT NULL,
  tenant_id varchar(12) NOT NULL,
  tenant_name varchar(50) NOT NULL,
  linkman varchar(20) DEFAULT '',
  contact_number varchar(20) DEFAULT '',
  address varchar(255) DEFAULT '',
  create_user bigint DEFAULT 0,
  create_dept bigint DEFAULT 0,
  create_time datetime DEFAULT CURRENT_TIMESTAMP,
  update_user bigint DEFAULT 0,
  update_time datetime DEFAULT CURRENT_TIMESTAMP,
  status smallint DEFAULT 1,
  is_deleted smallint DEFAULT 0,
  PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS blade_user (
  id bigint NOT NULL,
  tenant_id varchar(12) NOT NULL DEFAULT '000000',
  account varchar(45) NOT NULL,
  password varchar(100) NOT NULL,
  name varchar(20) NOT NULL,
  real_name varchar(20) DEFAULT '',
  avatar varchar(500) DEFAULT '',
  email varchar(45) DEFAULT '',
  phone varchar(45) DEFAULT '',
  dept_id bigint DEFAULT 0,
  role_id varchar(255) DEFAULT '',
  create_user bigint DEFAULT 0,
  create_dept bigint DEFAULT 0,
  create_time datetime DEFAULT CURRENT_TIMESTAMP,
  update_user bigint DEFAULT 0,
  update_time datetime DEFAULT CURRENT_TIMESTAMP,
  status smallint DEFAULT 1,
  is_deleted smallint DEFAULT 0,
  PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS blade_dept (
  id bigint NOT NULL,
  tenant_id varchar(12) NOT NULL DEFAULT '000000',
  parent_id bigint DEFAULT 0,
  dept_name varchar(45) NOT NULL,
  full_name varchar(45) DEFAULT '',
  sort int DEFAULT 0,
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

CREATE TABLE IF NOT EXISTS blade_role (
  id bigint NOT NULL,
  tenant_id varchar(12) NOT NULL DEFAULT '000000',
  parent_id bigint DEFAULT 0,
  role_name varchar(50) NOT NULL,
  role_alias varchar(50) NOT NULL,
  data_scope_type int DEFAULT 1,
  data_scope_dept_ids varchar(1000) DEFAULT '',
  sort int DEFAULT 0,
  create_user bigint DEFAULT 0,
  create_dept bigint DEFAULT 0,
  create_time datetime DEFAULT CURRENT_TIMESTAMP,
  update_user bigint DEFAULT 0,
  update_time datetime DEFAULT CURRENT_TIMESTAMP,
  status smallint DEFAULT 1,
  is_deleted smallint DEFAULT 0,
  PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS blade_menu (
  id bigint NOT NULL,
  parent_id bigint DEFAULT 0,
  code varchar(255) NOT NULL,
  name varchar(50) NOT NULL,
  alias varchar(255) DEFAULT '',
  path varchar(255) DEFAULT '',
  component varchar(255) DEFAULT '',
  icon varchar(50) DEFAULT '',
  sort int DEFAULT 0,
  category smallint DEFAULT 1,
  action varchar(50) DEFAULT '',
  create_user bigint DEFAULT 0,
  create_dept bigint DEFAULT 0,
  create_time datetime DEFAULT CURRENT_TIMESTAMP,
  update_user bigint DEFAULT 0,
  update_time datetime DEFAULT CURRENT_TIMESTAMP,
  status smallint DEFAULT 1,
  is_deleted smallint DEFAULT 0,
  PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS blade_role_menu (
  id bigint NOT NULL,
  role_id bigint NOT NULL,
  menu_id bigint NOT NULL,
  PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS blade_dict (
  id bigint NOT NULL,
  parent_id bigint DEFAULT 0,
  code varchar(255) NOT NULL,
  dict_key varchar(255) DEFAULT '',
  dict_value varchar(255) NOT NULL,
  sort int DEFAULT 0,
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

CREATE TABLE IF NOT EXISTS blade_notice (
  id bigint NOT NULL,
  tenant_id varchar(12) NOT NULL DEFAULT '000000',
  title varchar(255) NOT NULL,
  category int DEFAULT 1,
  release_time varchar(64) DEFAULT '',
  content text,
  create_user bigint DEFAULT 0,
  create_dept bigint DEFAULT 0,
  create_time datetime DEFAULT CURRENT_TIMESTAMP,
  update_user bigint DEFAULT 0,
  update_time datetime DEFAULT CURRENT_TIMESTAMP,
  status smallint DEFAULT 1,
  is_deleted smallint DEFAULT 0,
  PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS blade_log_api (
  id bigint NOT NULL,
  tenant_id varchar(12) NOT NULL DEFAULT '000000',
  service_name varchar(64) NOT NULL DEFAULT '',
  user_id bigint DEFAULT 0,
  account varchar(45) DEFAULT '',
  method varchar(16) NOT NULL DEFAULT '',
  path varchar(255) NOT NULL DEFAULT '',
  query_params varchar(1024) DEFAULT '',
  request_body text,
  status_code int DEFAULT 200,
  duration_ms bigint DEFAULT 0,
  client_ip varchar(64) DEFAULT '',
  trace_id varchar(64) DEFAULT '',
  created_at datetime DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS blade_mq_outbox (
  id bigint NOT NULL,
  tenant_id varchar(12) NOT NULL DEFAULT '000000',
  topic varchar(128) NOT NULL,
  message_key varchar(128) DEFAULT '',
  payload text,
  headers text,
  trace_id varchar(64) DEFAULT '',
  status smallint DEFAULT 0,
  retry_count int DEFAULT 0,
  max_retries int DEFAULT 5,
  next_retry_at datetime DEFAULT CURRENT_TIMESTAMP,
  error_msg varchar(512) DEFAULT '',
  created_at datetime DEFAULT CURRENT_TIMESTAMP,
  updated_at datetime DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS blade_param (
  id bigint NOT NULL,
  tenant_id varchar(12) NOT NULL DEFAULT '000000',
  param_name varchar(100) NOT NULL,
  param_key varchar(100) NOT NULL,
  param_value varchar(500) NOT NULL DEFAULT '',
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
