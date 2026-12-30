-- migrate:up

-- Only their owner adds triggers to the tables that pg_net's and pg_cron's workers write.
--
-- pg_net grants everything on its tables to PUBLIC, and the image grants everything on
-- cron.job_run_details to postgres. Those roles keep the rest: they read, add, change and delete rows.
-- New installs get the same from config/extension-custom-scripts. Idempotent.
DO $$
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
END $$;

-- migrate:down
-- Deliberately empty: migrate.sh applies this file with plain psql -f, so a statement here would
-- immediately undo the change above. See 20260809214500_supatype_mask.sql.
