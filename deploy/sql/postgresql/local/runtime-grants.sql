-- 在隔离库用对象所有者执行。迁移历史只供迁移账号读取和修改。
DO $$
DECLARE
    target record;
BEGIN
    FOR target IN
        SELECT table_schema, table_name FROM information_schema.tables
        WHERE table_schema = current_schema()
          AND table_name LIKE 'blade\_%' ESCAPE '\'
          AND table_name <> 'blade_postgresql_schema_migrations'
          AND table_type = 'BASE TABLE'
    LOOP
        EXECUTE format('GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE %I.%I TO blade_runtime',
                       target.table_schema, target.table_name);
    END LOOP;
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
