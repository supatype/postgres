-- migrate:up

-- Studio's Queues pages can read the queues.
--
-- A push makes schema queues, with queues.config and each queue's table in it, as supatype_admin.
-- Studio reads them through the SQL editor's login, supatype_sql_editor, which had no grant there,
-- so every page failed with `permission denied for schema queues`.
--
-- Schema queues gets what schema topics has (20261224190000_sql_editor_pg_topics.sql): USAGE, and
-- SELECT on its tables. pg_topics' share state, which the pages read beside them, is already
-- SELECT for everyone, row by row, once the editor has USAGE on schema topic. The editor cannot
-- write any of it: a queue changes only through the queues functions.
--
-- The same two functions and event trigger as Topics, so both are granted at the same moments: now,
-- when pg_topics is created, and when either schema is created.
--
-- Idempotent, and a no-op without the editor role or without pg_topics.
CREATE OR REPLACE FUNCTION extensions.grant_topics_to_sql_editor() RETURNS void
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
DECLARE
  sch text;
BEGIN
  IF NOT EXISTS (SELECT FROM pg_extension WHERE extname = 'pg_topics')
     OR NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'supatype_sql_editor') THEN
    RETURN;
  END IF;

  GRANT USAGE ON SCHEMA topic TO supatype_sql_editor;
  GRANT SELECT ON topic.topic_config, topic.topic_band_position, topic.consumer_lag TO supatype_sql_editor;
  GRANT EXECUTE ON FUNCTION topic.health() TO supatype_sql_editor;

  FOR sch IN SELECT nspname FROM pg_namespace WHERE nspname IN ('topics', 'queues') LOOP
    EXECUTE format('GRANT USAGE ON SCHEMA %I TO supatype_sql_editor', sch);
    EXECUTE format('GRANT SELECT ON ALL TABLES IN SCHEMA %I TO supatype_sql_editor', sch);
    EXECUTE format('ALTER DEFAULT PRIVILEGES IN SCHEMA %I GRANT SELECT ON TABLES TO supatype_sql_editor', sch);
  END LOOP;
END;
$$;

CREATE OR REPLACE FUNCTION extensions.grant_pg_topics_access() RETURNS event_trigger
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
BEGIN
  IF EXISTS (
    SELECT
    FROM pg_event_trigger_ddl_commands() AS ev
    LEFT JOIN pg_extension AS ext
    ON ev.classid = 'pg_extension'::regclass AND ev.objid = ext.oid
    LEFT JOIN pg_namespace AS nsp
    ON ev.classid = 'pg_namespace'::regclass AND ev.objid = nsp.oid
    WHERE ext.extname = 'pg_topics' OR nsp.nspname IN ('topics', 'queues')
  )
  THEN
    PERFORM extensions.grant_topics_to_sql_editor();
  END IF;
END;
$$;

SELECT extensions.grant_topics_to_sql_editor();

-- migrate:down
-- Deliberately empty: migrate.sh applies this file with plain psql -f, so a statement here would
-- immediately undo the grant above. See 20260809214500_supatype_mask.sql.
