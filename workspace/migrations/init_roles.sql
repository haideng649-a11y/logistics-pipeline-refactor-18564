-- PostgreSQL 16 least-privilege role initialization (executed on container bootstrap)
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'pipe_rw') THEN
        CREATE ROLE pipe_rw LOGIN PASSWORD 'synthetic_pipe_rw_pw' NOSUPERUSER NOCREATEDB NOCREATEROLE;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'verifier_ro') THEN
        CREATE ROLE verifier_ro LOGIN PASSWORD 'synthetic_verifier_ro_pw' NOSUPERUSER NOCREATEDB NOCREATEROLE;
    END IF;
END
$$;

GRANT CONNECT ON DATABASE logistics_dispatch TO pipe_rw;
GRANT CONNECT ON DATABASE logistics_dispatch TO verifier_ro;
GRANT USAGE, CREATE ON SCHEMA public TO pipe_rw;
GRANT USAGE ON SCHEMA public TO verifier_ro;

ALTER DEFAULT PRIVILEGES FOR ROLE pipe_rw IN SCHEMA public
    GRANT SELECT ON TABLES TO verifier_ro;
ALTER DEFAULT PRIVILEGES IN SCHEMA public
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO pipe_rw;
ALTER DEFAULT PRIVILEGES IN SCHEMA public
    GRANT SELECT ON TABLES TO verifier_ro;
