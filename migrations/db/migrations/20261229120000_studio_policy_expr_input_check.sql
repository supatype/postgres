-- migrate:up

-- Follow-up to 20261015130000_studio_admin_helpers.sql.
--
-- The Studio policy helper builds a CREATE POLICY statement and splices the caller's USING and
-- WITH CHECK expressions into it as free text (the policy predicate is arbitrary SQL evaluated at
-- query time, so it cannot be identifier- or literal-quoted). A USING or WITH CHECK predicate is a
-- single boolean expression and never needs a statement terminator or a comment, so if the text
-- carries one it is trying to append statements to the generated DDL rather than describe a policy.
-- Those added statements would run as the schema admin role that owns the SECURITY DEFINER wrapper.
--
-- Reject any expression that contains a statement terminator (`;`) or a comment introducer (`--`,
-- `/*`) before it reaches EXECUTE. A legitimate boolean predicate still works unchanged.
--
-- This is shipped as a new migration, not an edit to the original file, because the helpers already
-- exist in every database that ran 20261015130000; CREATE OR REPLACE here updates them in place for
-- existing and fresh installs alike, the same pattern as 20261227230000_function_search_path_temp_last.

-- A boolean-returning guard for a policy predicate.
CREATE OR REPLACE FUNCTION public.supatype_studio_assert_expr(p_expr text)
  RETURNS void
  LANGUAGE plpgsql
  SET search_path = pg_catalog, pg_temp
AS $fn$
BEGIN
  IF p_expr IS NULL THEN
    RETURN;
  END IF;
  IF pg_catalog.strpos(p_expr, ';') > 0
     OR pg_catalog.strpos(p_expr, '--') > 0
     OR pg_catalog.strpos(p_expr, '/*') > 0 THEN
    RAISE EXCEPTION 'supatype: a policy expression may not contain '';'', ''--'' or ''/*'''
      USING ERRCODE = 'invalid_parameter_value';
  END IF;
END;
$fn$;

-- Re-create the body with the expression check in front of each splice. Identical to the original
-- except for the two PERFORM lines; the %I identifier quoting and command whitelist are unchanged.
CREATE OR REPLACE FUNCTION public.supatype_studio_write_policy_body(
  want_schema text, p_op text, p_table text, p_name text,
  p_command text, p_roles text[], p_using text, p_check text)
  RETURNS void
  LANGUAGE plpgsql
  SET search_path = pg_catalog, pg_temp
AS $fn$
DECLARE
  stmt text;
BEGIN
  PERFORM public.supatype_studio_assert_table(want_schema, p_table);
  IF lower(p_op) = 'drop' THEN
    EXECUTE pg_catalog.format('DROP POLICY IF EXISTS %I ON %I.%I', p_name, want_schema, p_table);
    RETURN;
  ELSIF lower(p_op) <> 'create' THEN
    RAISE EXCEPTION 'supatype: % is not create or drop', p_op USING ERRCODE = 'invalid_parameter_value';
  END IF;

  PERFORM public.supatype_studio_assert_command(p_command);
  stmt := pg_catalog.format('CREATE POLICY %I ON %I.%I FOR %s', p_name, want_schema, p_table, upper(p_command));
  IF p_roles IS NOT NULL AND pg_catalog.array_length(p_roles, 1) > 0 THEN
    stmt := stmt || ' TO ' || (SELECT pg_catalog.string_agg(pg_catalog.quote_ident(r), ', ') FROM unnest(p_roles) AS r);
  END IF;
  IF p_using IS NOT NULL AND pg_catalog.btrim(p_using) <> '' THEN
    PERFORM public.supatype_studio_assert_expr(p_using);
    stmt := stmt || pg_catalog.format(' USING (%s)', p_using);
  END IF;
  IF p_check IS NOT NULL AND pg_catalog.btrim(p_check) <> '' THEN
    PERFORM public.supatype_studio_assert_expr(p_check);
    stmt := stmt || pg_catalog.format(' WITH CHECK (%s)', p_check);
  END IF;
  EXECUTE stmt;
END;
$fn$;

-- The body function runs as its caller. Inside the SECURITY DEFINER wrappers that is the schema
-- admin role, so that role needs EXECUTE on the new helper; nobody else may call it.
REVOKE EXECUTE ON FUNCTION public.supatype_studio_assert_expr(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION public.supatype_studio_assert_expr(text) TO supatype_auth_admin;
DO $$
BEGIN
  IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'supatype_storage_admin') THEN
    EXECUTE 'GRANT EXECUTE ON FUNCTION public.supatype_studio_assert_expr(text) TO supatype_storage_admin';
  END IF;
END $$;

-- migrate:down
-- Deliberately empty: migrate.sh applies this file with plain psql -f, so a statement here would
-- immediately undo the change above. See 20260809214500_supatype_mask.sql.
