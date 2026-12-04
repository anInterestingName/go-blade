-- 000004_add_post_and_region_tables.up.sql
-- 新增系统岗位表 (blade_post) 与多级行政区划表 (blade_region)

CREATE TABLE IF NOT EXISTS blade_post (
  id bigint NOT NULL,
  tenant_id varchar(12) NOT NULL DEFAULT '000000',
  category int DEFAULT 1,
  post_code varchar(64) NOT NULL,
  post_name varchar(64) NOT NULL,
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

CREATE TABLE IF NOT EXISTS blade_region (
  code varchar(12) NOT NULL,
  parent_code varchar(12) NOT NULL DEFAULT '00',
  ancestors varchar(255) DEFAULT '',
  name varchar(64) NOT NULL,
  province_code varchar(12) DEFAULT '',
  province_name varchar(64) DEFAULT '',
  city_code varchar(12) DEFAULT '',
  city_name varchar(64) DEFAULT '',
  district_code varchar(12) DEFAULT '',
  district_name varchar(64) DEFAULT '',
  region_level int DEFAULT 1,
  sort int DEFAULT 0,
  remark varchar(255) DEFAULT '',
  is_deleted smallint DEFAULT 0,
  PRIMARY KEY (code)
);
