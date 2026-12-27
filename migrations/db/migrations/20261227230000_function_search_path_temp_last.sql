-- migrate:up

-- Definer functions, and the functions of event triggers, search temporary objects last.
--
-- PostgreSQL searches the temporary schema first for tables and types, unless the search_path names
-- pg_temp. So a function that runs with more rights than its caller sets a path that ends in it. The
-- functions of event triggers are here because pg_guard makes CREATE EXTENSION run them as a superuser.
--
-- Each of them names the schema of everything it uses outside pg_catalog, so the rest of the path is
-- pg_catalog alone. A function that is not there, such as pgsodium's, is passed over. Idempotent.
--
-- CREATE OR REPLACE FUNCTION drops this setting unless it repeats it. tests/function-search-path fails
-- for a function that has lost it.
DO $$
DECLARE
  fn regprocedure;
BEGIN
  FOR fn IN
    SELECT to_regprocedure(name) FROM unnest(ARRAY[
      'pgbouncer.get_auth(text)',
      'pgsodium.mask_role(regrole, text, text)',
      'extensions.grant_pg_cron_access()',
      'extensions.grant_pg_graphql_access()',
      'extensions.grant_pg_net_access()',
      'extensions.pgrst_ddl_watch()',
      'extensions.pgrst_drop_watch()',
      'extensions.set_graphql_placeholder()'
    ]) AS name
    WHERE to_regprocedure(name) IS NOT NULL
  LOOP
    EXECUTE format('ALTER FUNCTION %s SET search_path = pg_catalog, pg_temp', fn);
  END LOOP;

  -- pg_net before 0.12: extensions.grant_pg_net_access() made these definer functions with the path
  -- `net`. Later versions run as their caller and are left alone.
  FOR fn IN
    SELECT p.oid FROM pg_proc p
    WHERE p.pronamespace = to_regnamespace('net') AND p.prosecdef AND 'search_path=net' = ANY (p.proconfig)
  LOOP
    EXECUTE format('ALTER FUNCTION %s SET search_path = net, pg_temp', fn);
  END LOOP;
END $$;

-- migrate:down
-- Deliberately empty: migrate.sh applies this file with plain psql -f, so a statement here would
-- immediately undo the change above. See 20260809214500_supatype_mask.sql.
