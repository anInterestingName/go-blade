#!/bin/sh
set -eu

psql -X -d postgres -v ON_ERROR_STOP=1 <<'SQL'
\getenv nacos_password BLADE_NACOS_PG_PASSWORD
SELECT format('CREATE ROLE blade_nacos LOGIN PASSWORD %L', :'nacos_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'blade_nacos')
\gexec
SELECT 'CREATE DATABASE blade_nacos'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'blade_nacos')
\gexec
SQL

# Nacos 镜像的初始化脚本包含 DROP TABLE，只能对空 Schema 执行。
empty=$(psql -XAt -d blade_nacos -v ON_ERROR_STOP=1 -c "
    SELECT count(*) = 0 FROM pg_tables WHERE schemaname = 'public'")
if [ "$empty" = t ]; then
    psql -X -d blade_nacos -v ON_ERROR_STOP=1 -1 -f /schema/pg-schema.sql
else
    complete=$(psql -XAt -d blade_nacos -v ON_ERROR_STOP=1 -c "
        SELECT count(*) = 10 FROM pg_tables WHERE schemaname = 'public'
        AND tablename IN ('config_info', 'config_info_gray', 'config_tags_relation',
           'group_capacity', 'his_config_info', 'permissions', 'roles',
           'tenant_capacity', 'tenant_info', 'users')")
    if [ "$complete" != t ]; then
        echo "Nacos PostgreSQL schema requires review before startup" >&2
        exit 1
    fi
fi

psql -X -d blade_nacos -v ON_ERROR_STOP=1 <<'SQL'
GRANT CONNECT ON DATABASE blade_nacos TO blade_nacos;
GRANT USAGE ON SCHEMA public TO blade_nacos;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO blade_nacos;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO blade_nacos;
ALTER DEFAULT PRIVILEGES IN SCHEMA public
  GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO blade_nacos;
ALTER DEFAULT PRIVILEGES IN SCHEMA public
  GRANT USAGE, SELECT ON SEQUENCES TO blade_nacos;
SQL

PGPASSWORD="$BLADE_NACOS_PG_PASSWORD" psql -X -U blade_nacos -d blade_nacos \
    -v ON_ERROR_STOP=1 -c "SELECT 1 FROM public.config_info LIMIT 0" >/dev/null
