-- migrate:up

-- A function that its extension keeps from PUBLIC is not granted by default privileges either.
--
-- The initial schema grants EXECUTE on every new function in public (and in the graphql schemas) to
-- the API roles and postgres by name, and in extensions to postgres. An extension that revokes a
-- function from PUBLIC, such as dblink's dblink_connect_u or pg_walinspect's readers, therefore left
-- it open to those roles. This takes back exactly what the default privileges of the function's
-- schema added, and leaves what the extension itself grants.
--
-- Left alone: pg_cron and pg_net, whose grants the image writes on purpose, and postgres's grants on
-- pg_stat_statements, so that it can still reset the statistics.
--
-- The function is in supatype_migrations because the event trigger below calls it with its owner's
-- rights, and that schema belongs to the same role. The schema extensions belongs to postgres.
CREATE OR REPLACE FUNCTION supatype_migrations.revoke_restricted_extension_functions(only_extensions oid[] DEFAULT NULL)
    RETURNS void
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
DECLARE
  granted record;
BEGIN
  FOR granted IN
    SELECT p.oid::regprocedure AS fn, a.grantee::regrole AS grantee
    FROM pg_extension e
    JOIN pg_depend d ON d.refclassid = 'pg_extension'::regclass AND d.refobjid = e.oid AND d.deptype = 'e'
    JOIN pg_proc p ON d.classid = 'pg_proc'::regclass AND p.oid = d.objid
    JOIN pg_default_acl def
      ON def.defaclrole = p.proowner AND def.defaclnamespace = p.pronamespace AND def.defaclobjtype = 'f'
    CROSS JOIN LATERAL aclexplode(def.defaclacl) a
    WHERE (only_extensions IS NULL OR e.oid = ANY (only_extensions))
      AND e.extname NOT IN ('pg_cron', 'pg_net')
      AND NOT (e.extname = 'pg_stat_statements' AND a.grantee IS NOT DISTINCT FROM to_regrole('postgres'))
      AND a.grantee NOT IN (0, p.proowner)
      AND EXISTS (SELECT FROM aclexplode(p.proacl) x WHERE x.grantee = a.grantee)
      AND NOT EXISTS (SELECT FROM aclexplode(p.proacl) x WHERE x.grantee = 0)
  LOOP
    EXECUTE format('REVOKE ALL ON ROUTINE %s FROM %s CASCADE', granted.fn, granted.grantee);
  END LOOP;
END;
$$;

-- For the extensions a command creates or updates, and the ones they require, which CASCADE creates
-- without reporting them. SECURITY DEFINER because any role may create a trusted extension, whose
-- functions it does not own.
CREATE OR REPLACE FUNCTION extensions.close_restricted_extension_functions() RETURNS event_trigger
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pg_temp'
    AS $$
DECLARE
  touched oid[];
BEGIN
  SELECT array_agg(objid) INTO touched
  FROM pg_event_trigger_ddl_commands() WHERE classid = 'pg_extension'::regclass;

  SELECT touched || coalesce(array_agg(refobjid), '{}') INTO touched
  FROM pg_depend
  WHERE classid = 'pg_extension'::regclass AND refclassid = 'pg_extension'::regclass
    AND objid = ANY (touched);

  PERFORM supatype_migrations.revoke_restricted_extension_functions(touched);
END;
$$;

COMMENT ON FUNCTION extensions.close_restricted_extension_functions()
  IS 'Keeps functions that an extension revokes from PUBLIC closed to the default grantees';

DROP EVENT TRIGGER IF EXISTS close_restricted_extension_functions;
CREATE EVENT TRIGGER close_restricted_extension_functions ON ddl_command_end
  WHEN TAG IN ('CREATE EXTENSION', 'ALTER EXTENSION')
  EXECUTE FUNCTION extensions.close_restricted_extension_functions();

SELECT supatype_migrations.revoke_restricted_extension_functions();

-- dblink_connect_u is for a superuser alone, whoever granted it.
DO $$
DECLARE
  granted record;
BEGIN
  FOR granted IN
    SELECT p.oid::regprocedure AS fn, a.grantee
    FROM pg_extension e
    JOIN pg_depend d ON d.refclassid = 'pg_extension'::regclass AND d.refobjid = e.oid AND d.deptype = 'e'
    JOIN pg_proc p ON d.classid = 'pg_proc'::regclass AND p.oid = d.objid
    CROSS JOIN LATERAL aclexplode(p.proacl) a
    WHERE e.extname = 'dblink' AND p.proname = 'dblink_connect_u' AND a.grantee <> p.proowner
  LOOP
    EXECUTE format('REVOKE ALL ON FUNCTION %s FROM %s CASCADE', granted.fn,
      CASE WHEN granted.grantee = 0 THEN 'public' ELSE granted.grantee::regrole::text END);
  END LOOP;
END $$;

-- A wrapper that uses postgres_fdw's handler uses its validator, which keeps password_required for
-- superusers. pg_guard asks this of new wrappers; the loop below brings the existing ones into line.
-- The new validator then has to accept their user mappings: password_required is taken off, and a
-- mapping that still holds an option postgres_fdw does not know is dropped.
DO $$
DECLARE
  wrapper record;
  mapping record;
BEGIN
  FOR wrapper IN
    SELECT w.oid, w.fdwname, v.pronamespace::regnamespace AS validator_schema
    FROM pg_foreign_data_wrapper w
    JOIN pg_proc h ON h.oid = w.fdwhandler AND h.prosrc = 'postgres_fdw_handler'
    JOIN pg_language hl ON hl.oid = h.prolang AND hl.lanname = 'c'
    JOIN pg_proc v ON v.probin = h.probin AND v.prosrc = 'postgres_fdw_validator'
      AND v.pronamespace = h.pronamespace
    WHERE w.fdwvalidator IS DISTINCT FROM v.oid
  LOOP
    EXECUTE format('ALTER FOREIGN DATA WRAPPER %I VALIDATOR %s.postgres_fdw_validator',
      wrapper.fdwname, wrapper.validator_schema);
    FOR mapping IN
      SELECT m.srvname, CASE WHEN m.umuser = 0 THEN 'public' ELSE m.umuser::regrole::text END AS grantee
      FROM pg_user_mappings m
      JOIN pg_foreign_server s ON s.oid = m.srvid AND s.srvfdw = wrapper.oid
      WHERE EXISTS (SELECT FROM unnest(m.umoptions) o WHERE o LIKE 'password_required=%')
    LOOP
      BEGIN
        EXECUTE format('ALTER USER MAPPING FOR %s SERVER %I OPTIONS (DROP password_required)',
          mapping.grantee, mapping.srvname);
        RAISE WARNING 'removed password_required from the user mapping of % on server %',
          mapping.grantee, mapping.srvname;
      EXCEPTION WHEN OTHERS THEN
        EXECUTE format('DROP USER MAPPING FOR %s SERVER %I', mapping.grantee, mapping.srvname);
        RAISE WARNING 'dropped the user mapping of % on server %: %',
          mapping.grantee, mapping.srvname, SQLERRM;
      END;
    END LOOP;
  END LOOP;
END $$;

-- Studio's building blocks in public were revoked from PUBLIC for the admin roles alone, and the
-- same default privileges granted them by name. Their definer wrappers do not need those grants.
DO $$
DECLARE
  helper regprocedure;
BEGIN
  FOR helper IN
    SELECT to_regprocedure(name) FROM unnest(ARRAY[
      'public.supatype_studio_assert_table(text, text)',
      'public.supatype_studio_assert_command(text)',
      'public.supatype_studio_assert_expr(text)',
      'public.supatype_studio_set_rls_body(text, text, boolean)',
      'public.supatype_studio_write_policy_body(text, text, text, text, text, text[], text, text)'
    ]) AS name
    WHERE to_regprocedure(name) IS NOT NULL
  LOOP
    EXECUTE format('REVOKE EXECUTE ON FUNCTION %s FROM postgres, anon, authenticated, service_role', helper);
  END LOOP;
END $$;

-- migrate:down
-- Deliberately empty: migrate.sh applies this file with plain psql -f, so a statement here would
-- immediately undo the change above. See 20260809214500_supatype_mask.sql.
