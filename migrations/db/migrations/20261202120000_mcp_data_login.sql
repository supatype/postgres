-- migrate:up

-- The login the app MCP's transaction path (the server's data pool) connects as.
--
-- The path runs project code inside one transaction after `SET LOCAL ROLE authenticated`, so a
-- statement gets the rights of a REST request. Whatever the login can become, that code can
-- become too: `SET ROLE` and `set_config('role', ...)` are open to it. `authenticator` is a member
-- of anon, authenticated and service_role, so a transaction that logged in as it could switch to
-- service_role, which bypasses row security. PostgREST never lets a caller choose, but this path
-- runs SQL a project wrote.
--
-- So this login is a member of `authenticated` and of nothing else: NOINHERIT (it holds no table
-- rights of its own, so a switch that is missed or undone reads and writes nothing), not a
-- superuser, no BYPASSRLS, and no way to become anon or service_role. pg_guard lists it as a
-- reserved role and a reserved membership (config/pg_guard.conf), so project SQL cannot grant it
-- more roles.
--
-- Its password comes from SUPATYPE_MCP_DATA_PASSWORD in migrate.sh, or from the host (the CLI's
-- generated .env, the Cloud provisioner). Unset, the role has no password and cannot log in. The
-- connection limit is the data pool's size (4); a host with a different pool sets its own.
--
-- `session_preload_libraries` is set here for the same reason it is set on authenticator
-- (20260810150000): a per-role value replaces the server's, and pg_guard must load for every session
-- this login opens. `supatype_mask` lives in shared_preload_libraries and needs no entry. The
-- role is NOT in supatype_mask.exempt_roles, so a masked column stays masked after SET ROLE
-- authenticated, as it does for PostgREST.
--
-- Idempotent: a database that has the role keeps its password and gets the same attributes.
DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'supatype_mcp_data') THEN
    CREATE ROLE supatype_mcp_data LOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE
      NOREPLICATION NOBYPASSRLS CONNECTION LIMIT 4;
  ELSE
    ALTER ROLE supatype_mcp_data LOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE
      NOREPLICATION NOBYPASSRLS;
  END IF;
END $$;

ALTER ROLE supatype_mcp_data SET session_preload_libraries = pg_guard;

-- The one membership. Granting it is what makes SET ROLE authenticated possible.
GRANT authenticated TO supatype_mcp_data;

-- migrate:down
