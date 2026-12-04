-- 000002_add_blade_log_error.up.sql
-- 新增系统全局异常日志表 (blade_log_error)

CREATE TABLE IF NOT EXISTS blade_log_error (
  id bigint NOT NULL,
  tenant_id varchar(12) NOT NULL DEFAULT '000000',
  service_name varchar(64) NOT NULL DEFAULT '',
  user_id bigint DEFAULT 0,
  account varchar(45) DEFAULT '',
  method varchar(16) NOT NULL DEFAULT '',
  path varchar(255) NOT NULL DEFAULT '',
  query_params varchar(1024) DEFAULT '',
  request_body text,
  status_code int DEFAULT 500,
  error_type varchar(64) DEFAULT '',
  error_msg text,
  stack_trace text,
  client_ip varchar(64) DEFAULT '',
  trace_id varchar(64) DEFAULT '',
  created_at datetime DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id)
);
