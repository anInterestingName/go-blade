#!/bin/sh
set -eu

# 幂等收敛运行账号 blade_runtime 的最小权限（DML + 序列，禁止访问迁移历史表）。
# 每次执行 blade-migrate 后可运行本脚本确保新增业务表与 River 队列权限完整。

psql -X -v ON_ERROR_STOP=1 <<'SQL'
GRANT USAGE ON SCHEMA public TO blade_runtime;

DO $$
DECLARE
    target record;
BEGIN
    FOR target IN
        SELECT table_schema, table_name
        FROM information_schema.tables
        WHERE table_schema = 'public'
          AND table_name LIKE 'blade\_%' ESCAPE '\'
          AND table_name <> 'blade_postgresql_schema_migrations'
          AND table_type = 'BASE TABLE'
    LOOP
        EXECUTE format(
            'GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE %I.%I TO blade_runtime',
            target.table_schema,
            target.table_name
        );
    END LOOP;

    IF to_regclass('public.blade_postgresql_schema_migrations') IS NOT NULL THEN
        EXECUTE 'REVOKE ALL ON TABLE public.blade_postgresql_schema_migrations FROM blade_runtime';
    END IF;
END;
$$;

GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO blade_runtime;

DO $$
DECLARE
    river_schema text;
BEGIN
    FOREACH river_schema IN ARRAY ARRAY['river_system', 'river_auth', 'river_desk', 'river_commerce']
    LOOP
        IF EXISTS (SELECT 1 FROM information_schema.schemata WHERE schema_name = river_schema) THEN
            EXECUTE format('GRANT USAGE ON SCHEMA %I TO blade_runtime', river_schema);
            EXECUTE format('GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA %I TO blade_runtime', river_schema);
            EXECUTE format('GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA %I TO blade_runtime', river_schema);
        END IF;
    END LOOP;
END;
$$;
SQL

echo "Runtime database grants reconciled for blade_runtime."
