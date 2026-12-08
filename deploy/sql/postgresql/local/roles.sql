-- 仅供隔离 Compose 环境。生产按服务职责与选定 Schema 单独配置权限。
CREATE ROLE blade_migration LOGIN PASSWORD 'blade-local-migration';
CREATE ROLE blade_runtime LOGIN PASSWORD 'blade-local-runtime';
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
GRANT CREATE, USAGE ON SCHEMA public TO blade_migration;
GRANT USAGE ON SCHEMA public TO blade_runtime;

DO $$
BEGIN
    EXECUTE format('GRANT CREATE ON DATABASE %I TO blade_migration', current_database());
END;
$$;
