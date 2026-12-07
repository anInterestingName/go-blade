#!/bin/sh
set -eu

# 幂等初始化生产 PostgreSQL 业务库（blade）、River 独立 Schema 及 Ory Hydra 库（hydra）。
# 所有口令通过环境变量注入，严禁在脚本中硬编码凭据，也不导入任何开发种子数据。

psql -X -d postgres -v ON_ERROR_STOP=1 <<'SQL'
\getenv migration_pass BLADE_MIGRATION_DB_PASSWORD
\getenv runtime_pass BLADE_RUNTIME_DB_PASSWORD
\getenv hydra_pass BLADE_HYDRA_DB_PASSWORD

SELECT format('CREATE ROLE blade_migration LOGIN PASSWORD %L', :'migration_pass')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'blade_migration')
\gexec

SELECT format('CREATE ROLE blade_runtime LOGIN PASSWORD %L', :'runtime_pass')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'blade_runtime')
\gexec

SELECT format('CREATE ROLE hydra LOGIN PASSWORD %L', :'hydra_pass')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'hydra')
\gexec

SELECT 'CREATE DATABASE blade OWNER blade_migration ENCODING ''UTF8'''
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'blade')
\gexec

SELECT 'CREATE DATABASE hydra OWNER hydra ENCODING ''UTF8'''
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'hydra')
\gexec
SQL

psql -X -d blade -v ON_ERROR_STOP=1 <<'SQL'
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
GRANT CREATE ON DATABASE blade TO blade_migration;
GRANT CREATE, USAGE ON SCHEMA public TO blade_migration;
GRANT USAGE ON SCHEMA public TO blade_runtime;

ALTER DEFAULT PRIVILEGES FOR ROLE blade_migration IN SCHEMA public
  GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO blade_runtime;
ALTER DEFAULT PRIVILEGES FOR ROLE blade_migration IN SCHEMA public
  GRANT USAGE, SELECT ON SEQUENCES TO blade_runtime;

CREATE SCHEMA IF NOT EXISTS river_system AUTHORIZATION blade_migration;
CREATE SCHEMA IF NOT EXISTS river_auth AUTHORIZATION blade_migration;
CREATE SCHEMA IF NOT EXISTS river_desk AUTHORIZATION blade_migration;
CREATE SCHEMA IF NOT EXISTS river_commerce AUTHORIZATION blade_migration;

GRANT USAGE ON SCHEMA river_system, river_auth, river_desk, river_commerce TO blade_runtime;

ALTER DEFAULT PRIVILEGES FOR ROLE blade_migration IN SCHEMA river_system
  GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO blade_runtime;
ALTER DEFAULT PRIVILEGES FOR ROLE blade_migration IN SCHEMA river_system
  GRANT USAGE, SELECT ON SEQUENCES TO blade_runtime;

ALTER DEFAULT PRIVILEGES FOR ROLE blade_migration IN SCHEMA river_auth
  GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO blade_runtime;
ALTER DEFAULT PRIVILEGES FOR ROLE blade_migration IN SCHEMA river_auth
  GRANT USAGE, SELECT ON SEQUENCES TO blade_runtime;

ALTER DEFAULT PRIVILEGES FOR ROLE blade_migration IN SCHEMA river_desk
  GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO blade_runtime;
ALTER DEFAULT PRIVILEGES FOR ROLE blade_migration IN SCHEMA river_desk
  GRANT USAGE, SELECT ON SEQUENCES TO blade_runtime;

ALTER DEFAULT PRIVILEGES FOR ROLE blade_migration IN SCHEMA river_commerce
  GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO blade_runtime;
ALTER DEFAULT PRIVILEGES FOR ROLE blade_migration IN SCHEMA river_commerce
  GRANT USAGE, SELECT ON SEQUENCES TO blade_runtime;
SQL

echo "PostgreSQL blade/hydra databases, roles and River schemas initialized."
