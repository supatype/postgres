-- migrate:up

-- Studio's slow query log queries pg_stat_statements through supatype_sql_editor. That login is
-- not a superuser and is not a member of pg_read_all_stats, so pg_stat_statements replaces the
-- text of statements run by other logins with '<insufficient privilege>'.
--
-- Provide a narrow SECURITY DEFINER reader instead. The dedicated NOLOGIN role
-- supatype_slow_query_reader is a member of pg_read_all_stats and owns the function; only
-- supatype_sql_editor may execute it. The function is read-only, uses a fixed query with safe
-- identifiers and bound parameters, clamps its inputs, finds pg_stat_statements in public or
-- extensions, and returns rows only for the application logins (anon, authenticated,
-- service_role, and project data roles ending in _role or _owner, excluding internal roles).
-- When the extension is absent it returns no rows.
DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'supatype_slow_query_reader') THEN
    CREATE ROLE supatype_slow_query_reader NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE;
  END IF;
END $$;

GRANT pg_read_all_stats TO supatype_slow_query_reader;

-- The extension lives in schema extensions on this image (public on some installs); the reader
-- needs USAGE on that schema to reach the view, and the view itself is readable by PUBLIC.
DO $$
DECLARE
  sch text;
BEGIN
  FOREACH sch IN ARRAY ARRAY['public', 'extensions'] LOOP
    IF EXISTS (SELECT FROM pg_catalog.pg_namespace WHERE nspname = sch) THEN
      EXECUTE pg_catalog.format('GRANT USAGE ON SCHEMA %I TO supatype_slow_query_reader', sch);
    END IF;
  END LOOP;
END $$;

CREATE OR REPLACE FUNCTION public.supatype_slow_query_statements(
  p_min_duration_ms double precision DEFAULT 1000,
  p_limit integer DEFAULT 50
)
RETURNS TABLE (
  query_id text,
  query text,
  calls bigint,
  total_time_ms numeric,
  mean_time_ms numeric,
  max_time_ms numeric,
  rows bigint,
  time_pct numeric
)
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $fn$
DECLARE
  v_schema text;
  v_min double precision;
  v_limit integer;
BEGIN
  v_min := COALESCE(p_min_duration_ms, 0);
  IF v_min <> v_min OR v_min < 0 THEN
    v_min := 0;
  END IF;
  v_limit := LEAST(GREATEST(COALESCE(p_limit, 50), 1), 500);

  SELECT n.nspname
    INTO v_schema
    FROM pg_catalog.pg_extension e
    JOIN pg_catalog.pg_namespace n ON n.oid = e.extnamespace
   WHERE e.extname = 'pg_stat_statements'
     AND n.nspname IN ('public', 'extensions');
  IF v_schema IS NULL THEN
    RETURN;
  END IF;

  RETURN QUERY EXECUTE pg_catalog.format($sql$
    SELECT
      s.queryid::text,
      s.query,
      s.calls,
      round(s.total_exec_time::numeric, 2),
      round(s.mean_exec_time::numeric, 2),
      round(s.max_exec_time::numeric, 2),
      s.rows,
      round((s.total_exec_time / NULLIF(sum(s.total_exec_time) OVER (), 0) * 100)::numeric, 2)
    FROM %I.pg_stat_statements s
    JOIN pg_catalog.pg_roles r ON r.oid = s.userid
    WHERE s.mean_exec_time >= $1
      AND s.query NOT LIKE $3
      AND (
        r.rolname IN ('anon', 'authenticated', 'service_role')
        OR ((r.rolname LIKE '%%\_role' OR r.rolname LIKE '%%\_owner')
            AND r.rolname NOT LIKE 'pg\_%%'
            AND r.rolname <> 'supatype_privileged_role')
      )
    ORDER BY s.total_exec_time DESC
    LIMIT $2
  $sql$, v_schema)
  USING v_min, v_limit, '%pg_stat_statements%';
END;
$fn$;

ALTER FUNCTION public.supatype_slow_query_statements(double precision, integer)
  OWNER TO supatype_slow_query_reader;

-- Default privileges in public grant EXECUTE on new functions to the API roles and postgres;
-- take those back as well so the editor is the only login that can call it.
REVOKE ALL ON FUNCTION public.supatype_slow_query_statements(double precision, integer)
  FROM PUBLIC, anon, authenticated, service_role, postgres;
GRANT EXECUTE ON FUNCTION public.supatype_slow_query_statements(double precision, integer)
  TO supatype_sql_editor;

-- migrate:down
-- Deliberately empty: migrate.sh applies this file with plain `psql -f`, so a DROP here
-- would immediately undo the role and function above. See 20260809214500_supatype_mask.sql.
