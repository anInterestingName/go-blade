#!/bin/sh
set -eu

# 幂等初始化生产 PostgreSQL 3 个逻辑库（blade / hydra / blade_nacos）与 4 个 River 独立 Schema。
# 首期采用单用户单密码模式（由 PGUSER/PGPASSWORD 统一认证），仅通过逻辑分库隔离各组件表结构，
# 严禁在脚本中硬编码凭据，也不导入任何开发种子数据。

psql -X -d postgres -v ON_ERROR_STOP=1 <<'SQL'
SELECT 'CREATE DATABASE blade ENCODING ''UTF8'''
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'blade')
\gexec

SELECT 'CREATE DATABASE hydra ENCODING ''UTF8'''
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'hydra')
\gexec

SELECT 'CREATE DATABASE blade_nacos ENCODING ''UTF8'''
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'blade_nacos')
\gexec
SQL

psql -X -d blade -v ON_ERROR_STOP=1 <<'SQL'
CREATE SCHEMA IF NOT EXISTS river_system;
CREATE SCHEMA IF NOT EXISTS river_auth;
CREATE SCHEMA IF NOT EXISTS river_desk;
CREATE SCHEMA IF NOT EXISTS river_commerce;
SQL

echo "PostgreSQL blade/hydra/blade_nacos databases and River schemas initialized."
