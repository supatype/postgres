-- migrate:up

-- Studio's SQL editor may schedule jobs with pg_cron.
--
-- The editor logs in as supatype_sql_editor and had no USAGE on schema cron, so
-- `SELECT cron.schedule(...)` failed with `permission denied for schema cron`. On Supatype Cloud
-- the SQL editor is the only way into the database, so a project there could not schedule a job
-- at all.
--
-- USAGE on the schema is all it takes: pg_cron's functions are executable by PUBLIC, and its
-- row level security policies on cron.job and cron.job_run_details key each row to the role that
-- scheduled it. A job runs as that role, so a job the editor schedules has the editor's rights
-- and no more. pg_cron refuses to change or remove a job another role scheduled. The editor has
-- BYPASSRLS (20261015140000_sql_editor_auth_storage_rows.sql), so it can read every job, the
-- admin's included, which is the same reach it has on every other table in the project.
--
-- Two paths, because pg_cron is created after the migrations on a new cluster (migrate.sh) and
-- may be dropped and created again later:
--   * Now, for a database that already has pg_cron.
--   * In extensions.grant_pg_cron_access(), the event trigger function that runs whenever pg_cron
--     is created. Its body is 20231020085357_revoke_writes_on_cron_job_from_postgres.sql's, with
--     the editor's grant added.
-- Idempotent, and a no-op where the editor role does not exist.
DO $$
BEGIN
  IF EXISTS (SELECT FROM pg_extension WHERE extname = 'pg_cron')
     AND EXISTS (SELECT FROM pg_roles WHERE rolname = 'supatype_sql_editor') THEN
    GRANT USAGE ON SCHEMA cron TO supatype_sql_editor;
  END IF;
END $$;

CREATE OR REPLACE FUNCTION extensions.grant_pg_cron_access() RETURNS event_trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  IF EXISTS (
    SELECT
    FROM pg_event_trigger_ddl_commands() AS ev
    JOIN pg_extension AS ext
    ON ev.objid = ext.oid
    WHERE ext.extname = 'pg_cron'
  )
  THEN
    grant usage on schema cron to postgres with grant option;

    alter default privileges in schema cron grant all on tables to postgres with grant option;
    alter default privileges in schema cron grant all on functions to postgres with grant option;
    alter default privileges in schema cron grant all on sequences to postgres with grant option;

    alter default privileges for user supatype_admin in schema cron grant all
        on sequences to postgres with grant option;
    alter default privileges for user supatype_admin in schema cron grant all
        on tables to postgres with grant option;
    alter default privileges for user supatype_admin in schema cron grant all
        on functions to postgres with grant option;

    grant all privileges on all tables in schema cron to postgres with grant option;
    revoke all on table cron.job from postgres;
    grant select on table cron.job to postgres with grant option;

    IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'supatype_sql_editor') THEN
      grant usage on schema cron to supatype_sql_editor;
    END IF;
  END IF;
END;
$$;

-- migrate:down
-- Deliberately empty: migrate.sh applies this file with plain psql -f, so a statement here would
-- immediately undo the grant above. See 20260809214500_supatype_mask.sql.
