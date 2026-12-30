-- migrate:up

-- Only their owner adds triggers to the tables that pg_net's and pg_cron's workers write.
--
-- pg_net grants everything on its tables to PUBLIC, and the image grants everything on
-- cron.job_run_details to postgres. Those roles keep the rest: they read, add, change and delete rows.
-- New installs get the same from config/extension-custom-scripts. Idempotent.
DO $$
DECLARE
  trig record;
BEGIN
  IF to_regclass('net.http_request_queue') IS NOT NULL THEN
    REVOKE TRIGGER ON TABLE net.http_request_queue FROM PUBLIC CASCADE;
  END IF;
  IF to_regclass('net._http_response') IS NOT NULL THEN
    REVOKE TRIGGER ON TABLE net._http_response FROM PUBLIC CASCADE;
  END IF;
  IF to_regclass('cron.job_run_details') IS NOT NULL THEN
    REVOKE TRIGGER ON TABLE cron.job_run_details FROM PUBLIC, postgres CASCADE;
  END IF;
  -- Drop triggers left by roles that are not a superuser or the table owner, leaving internal and
  -- extension triggers alone.
  FOR trig IN
    SELECT g.oid, g.tgname, format('%I.%I', n.nspname, c.relname) AS table_name
    FROM pg_catalog.pg_trigger g
    JOIN pg_catalog.pg_class c ON c.oid = g.tgrelid
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    JOIN pg_catalog.pg_proc p ON p.oid = g.tgfoid
    JOIN pg_catalog.pg_roles fn ON fn.oid = p.proowner
    WHERE g.tgrelid IN (to_regclass('net.http_request_queue')::oid,
                        to_regclass('net._http_response')::oid,
                        to_regclass('cron.job_run_details')::oid)
      AND NOT g.tgisinternal
      AND NOT fn.rolsuper
      AND p.proowner <> c.relowner
      AND NOT EXISTS (SELECT FROM pg_catalog.pg_depend d
                      WHERE d.classid = 'pg_catalog.pg_trigger'::regclass
                        AND d.objid = g.oid AND d.deptype = 'e')
  LOOP
    RAISE WARNING 'dropping trigger % on %', trig.tgname, trig.table_name;
    EXECUTE format('DROP TRIGGER IF EXISTS %I ON %s', trig.tgname, trig.table_name);
  END LOOP;
END $$;

-- migrate:down
-- Deliberately empty: migrate.sh applies this file with plain psql -f, so a statement here would
-- immediately undo the change above. See 20260809214500_supatype_mask.sql.
