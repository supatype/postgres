-- migrate:up

-- pg_guard is loaded from shared_preload_libraries (config/postgresql.conf), which every
-- process inherits, including background workers, and which cannot be overridden per role
-- or per database. A per-role session_preload_libraries that still names pg_guard is
-- redundant and replaces the server default, so clear it and let only the shared list
-- decide where pg_guard loads. `authenticator` keeps `safeupdate`; `supatype_mcp_data`
-- needs no per-role list.
ALTER ROLE authenticator SET session_preload_libraries = safeupdate;

DO $$
BEGIN
  IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'supatype_mcp_data') THEN
    ALTER ROLE supatype_mcp_data RESET session_preload_libraries;
  END IF;
END $$;

-- migrate:down
-- Deliberately empty, like every other migration here.
