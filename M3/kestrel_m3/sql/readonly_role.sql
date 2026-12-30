-- The read-only role used by the dashboard and the MCP server. The database itself refuses its
-- writes: SELECT-only grants, and every transaction it opens is read-only by default.
-- Idempotent: run by dashboard_prep on every DAG run ({ro_user} / {ro_password} filled in by Python).
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '{ro_user}') THEN
        CREATE ROLE {ro_user} LOGIN PASSWORD '{ro_password}';
    END IF;
    EXECUTE format('GRANT CONNECT ON DATABASE %I TO {ro_user}', current_database());
END $$;

-- every run: the password follows KESTREL_RO_PASSWORD (validated to [A-Za-z0-9_] before it gets here)
ALTER ROLE {ro_user} WITH LOGIN PASSWORD '{ro_password}';
ALTER ROLE {ro_user} SET default_transaction_read_only = on;
ALTER ROLE {ro_user} SET statement_timeout = '15s';

CREATE SCHEMA IF NOT EXISTS kestrel_analytics;
REVOKE ALL ON SCHEMA public FROM {ro_user};
GRANT USAGE ON SCHEMA kestrel_dw, kestrel_analytics, kestrel_mart, kestrel_ops TO {ro_user};
GRANT SELECT ON ALL TABLES IN SCHEMA kestrel_dw, kestrel_analytics, kestrel_mart, kestrel_ops TO {ro_user};
-- Spark replaces kestrel_analytics tables (drop + create): grant on future tables too
ALTER DEFAULT PRIVILEGES IN SCHEMA kestrel_analytics GRANT SELECT ON TABLES TO {ro_user};
ALTER DEFAULT PRIVILEGES IN SCHEMA kestrel_dw GRANT SELECT ON TABLES TO {ro_user};
