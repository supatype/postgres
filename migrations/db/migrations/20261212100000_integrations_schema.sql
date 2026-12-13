-- migrate:up

-- The server keeps its integration tables (inbound events, stored connection keys, sync state) in
-- schema integrations. The server creates the tables itself, at start; the image only makes the
-- schema and decides who may reach it, because the server's own login cannot create a schema.
--
-- The schema is owned by supatype_admin and closed to PUBLIC. service_role may use it (USAGE only:
-- the server grants it SELECT on the one table meant to be read, and nothing else). anon and
-- authenticated get nothing, and the schema is not one PostgREST exposes, so none of it is on the
-- REST API.
--
-- The login the server connects as (SQLDSN) needs USAGE and CREATE here. On a self-host stack that is
-- supatype_admin, the schema's owner, so it already has both. On a host where the server connects as
-- a different role (Supatype Cloud: <ref>_role) the host grants it, because the image cannot know the
-- name; Cloud's provisioning does.
--
-- The grant is guarded on service_role existing, so this is safe on a database without it, and
-- everything here is idempotent, so it is safe to run again.
CREATE SCHEMA IF NOT EXISTS integrations AUTHORIZATION supatype_admin;

REVOKE ALL ON SCHEMA integrations FROM PUBLIC;

DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'service_role') THEN
    GRANT USAGE ON SCHEMA integrations TO service_role;
  END IF;
END $$;

-- migrate:down
-- Deliberately empty: migrate.sh applies this file with plain psql -f, so a DROP here would
-- remove the schema and every table the server made in it.
