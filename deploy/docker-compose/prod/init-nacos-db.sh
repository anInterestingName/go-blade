#!/bin/sh
set -eu

# 幂等初始化生产 Nacos PostgreSQL 配置库（不改动本地开发共用的 deploy/nacos/init-postgresql.sh）。
# 使用统一的 PGHOST / PGPORT / PGUSER / PGPASSWORD 连接目标库。

NACOS_DB_NAME="${BLADE_NACOS_DB_NAME:-blade_nacos}"

psql -X -d postgres -v ON_ERROR_STOP=1 -v nacos_db="$NACOS_DB_NAME" <<'SQL'
SELECT format('CREATE DATABASE %I ENCODING ''UTF8''', :'nacos_db')
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = :'nacos_db')
\gexec
SQL

# Nacos 镜像自带的 pg-schema.sql 包含 DROP TABLE，仅对空 Schema 执行。
empty=$(psql -XAt -d "$NACOS_DB_NAME" -v ON_ERROR_STOP=1 -c "
    SELECT count(*) = 0 FROM pg_tables WHERE schemaname = 'public'")
if [ "$empty" = t ]; then
    psql -X -d "$NACOS_DB_NAME" -v ON_ERROR_STOP=1 -1 -f /schema/pg-schema.sql
else
    complete=$(psql -XAt -d "$NACOS_DB_NAME" -v ON_ERROR_STOP=1 -c "
        SELECT count(*) = 10 FROM pg_tables WHERE schemaname = 'public'
        AND tablename IN ('config_info', 'config_info_gray', 'config_tags_relation',
           'group_capacity', 'his_config_info', 'permissions', 'roles',
           'tenant_capacity', 'tenant_info', 'users')")
    if [ "$complete" != t ]; then
        echo "Nacos PostgreSQL schema requires review before startup" >&2
        exit 1
    fi
fi

psql -X -d "$NACOS_DB_NAME" -v ON_ERROR_STOP=1 -c "SELECT 1 FROM public.config_info LIMIT 0" >/dev/null
echo "Nacos PostgreSQL schema initialized in database ${NACOS_DB_NAME}."
