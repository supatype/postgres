-- migrate:up

-- Studio's Topics pages can read pg_topics.
--
-- Studio reads through the SQL editor's login, supatype_sql_editor. pg_topics keeps its catalog
-- from everyone but its owner and pg_monitor, and a push makes schema topics, with the queue tables
-- in it, as supatype_admin, so the overview failed with `permission denied for view consumer_lag`
-- and the events page with `permission denied for schema topics`.
--
-- The editor gets what those pages read and nothing else: SELECT on three relations of the catalog,
-- EXECUTE on topic.health(), and SELECT on the tables in schema topics. It is not put in pg_monitor,
-- which would show it every other session's statements. It cannot write a queue table: pg_topics
-- numbers and expires those rows itself. topic.retry_errors needs no grant, because it asks for the
-- owner of the synced table, and the editor inherits the project's owner.
--
-- Three moments, because a push makes the extension and the schema long after the migrations, and
-- either may be dropped and made again:
--   * Now, for a database that already has pg_topics.
--   * When the extension is created.
--   * When schema topics is created: its tables come after it, so they are covered by supatype_admin's
--     default privileges there.
--
-- The event trigger's function is SECURITY DEFINER because a push need not be a superuser's: on
-- Supatype Cloud it is <ref>_role, which may not grant for supatype_admin, and an error here would
-- stop its push. Cloud also grants for the tables <ref>_role makes, because the image cannot know
-- that role's name.
--
-- Idempotent, and a no-op without the editor role or without pg_topics.
CREATE OR REPLACE FUNCTION extensions.grant_topics_to_sql_editor() RETURNS void
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_extension WHERE extname = 'pg_topics')
     OR NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'supatype_sql_editor') THEN
    RETURN;
  END IF;

  GRANT USAGE ON SCHEMA topic TO supatype_sql_editor;
  GRANT SELECT ON topic.topic_config, topic.topic_band_position, topic.consumer_lag TO supatype_sql_editor;
  GRANT EXECUTE ON FUNCTION topic.health() TO supatype_sql_editor;

  IF EXISTS (SELECT FROM pg_namespace WHERE nspname = 'topics') THEN
    GRANT USAGE ON SCHEMA topics TO supatype_sql_editor;
    GRANT SELECT ON ALL TABLES IN SCHEMA topics TO supatype_sql_editor;
    ALTER DEFAULT PRIVILEGES IN SCHEMA topics GRANT SELECT ON TABLES TO supatype_sql_editor;
  END IF;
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
    WHERE ext.extname = 'pg_topics' OR nsp.nspname = 'topics'
  )
  THEN
    PERFORM extensions.grant_topics_to_sql_editor();
  END IF;
END;
$$;

COMMENT ON FUNCTION extensions.grant_pg_topics_access() IS 'Grants the SQL editor read access to pg_topics';

DROP EVENT TRIGGER IF EXISTS issue_pg_topics_access;
CREATE EVENT TRIGGER issue_pg_topics_access ON ddl_command_end
  WHEN TAG IN ('CREATE EXTENSION', 'CREATE SCHEMA')
  EXECUTE FUNCTION extensions.grant_pg_topics_access();

SELECT extensions.grant_topics_to_sql_editor();

-- migrate:down
-- Deliberately empty: migrate.sh applies this file with plain psql -f, so a statement here would
-- immediately undo the grant above. See 20260809214500_supatype_mask.sql.
