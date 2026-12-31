-- migrate:up

-- pg_graphql's event trigger function runs with a fixed search_path.
--
-- pg_graphql has no update scripts, so a database created with 1.5.9 keeps that version's SQL, where
-- graphql.increment_schema_version() calls nextval() without its schema. Later versions name it.
-- 20261227230000_function_search_path_temp_last.sql does the same for the image's own functions.
-- Idempotent, and a no-op without pg_graphql.
DO $$
BEGIN
  IF to_regprocedure('graphql.increment_schema_version()') IS NOT NULL THEN
    ALTER FUNCTION graphql.increment_schema_version() SET search_path = pg_catalog, pg_temp;
  END IF;
END $$;

-- migrate:down
-- Deliberately empty: migrate.sh applies this file with plain psql -f, so a statement here would
-- immediately undo the change above. See 20260809214500_supatype_mask.sql.
