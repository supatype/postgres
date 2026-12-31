-- migrate:up

-- pg_net's SQL follows the library that the image ships.
--
-- A database keeps the SQL of the pg_net version it was created with. From 0.19 the worker sleeps
-- until net.wake() is called, and only the net.http_get, http_post and http_delete of 0.19 and later
-- call it. So a database created with 0.14.0 queued its requests in net.http_request_queue, and
-- nothing sent them before the next restart.
--
-- Requests that wait in the queue are kept, and sent as they would be after a restart: the next
-- migration wakes the worker. Empty net.http_request_queue first to drop them.
--
-- The update makes net.http_delete again, so its grants are written back. Every other object keeps
-- its own. An update that fails (a view that uses net.http_delete stops it) leaves pg_net as it was
-- and says so, rather than keep the server from starting. Idempotent.
DO $$
DECLARE
  installed text;
  shipped text;
  acl aclitem[];
  deleter regprocedure;
  granted record;
BEGIN
  SELECT e.extversion, a.default_version INTO installed, shipped
  FROM pg_catalog.pg_extension e
  JOIN pg_catalog.pg_available_extensions a ON a.name = e.extname
  JOIN pg_catalog.pg_extension_update_paths('pg_net') u
    ON u.source = e.extversion AND u.target = a.default_version AND u.path IS NOT NULL
  WHERE e.extname = 'pg_net' AND e.extversion <> a.default_version;
  IF NOT FOUND THEN
    RETURN;
  END IF;

  SELECT p.proacl INTO acl FROM pg_catalog.pg_proc p
  WHERE p.pronamespace = pg_catalog.to_regnamespace('net') AND p.proname = 'http_delete';

  ALTER EXTENSION pg_net UPDATE;

  SELECT p.oid INTO deleter FROM pg_catalog.pg_proc p
  WHERE p.pronamespace = pg_catalog.to_regnamespace('net') AND p.proname = 'http_delete'
    AND p.proacl IS DISTINCT FROM acl;
  IF FOUND AND acl IS NOT NULL THEN
    EXECUTE pg_catalog.format('REVOKE ALL ON FUNCTION %s FROM PUBLIC', deleter);
    FOR granted IN
      SELECT CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE a.grantee::pg_catalog.regrole::text END AS grantee,
             CASE WHEN a.is_grantable THEN ' WITH GRANT OPTION' ELSE '' END AS option
      FROM pg_catalog.aclexplode(acl) a
    LOOP
      EXECUTE pg_catalog.format('GRANT EXECUTE ON FUNCTION %s TO %s%s', deleter, granted.grantee, granted.option);
    END LOOP;
  END IF;

  RAISE LOG 'updated pg_net from % to %', installed, shipped;
EXCEPTION WHEN OTHERS THEN
  RAISE WARNING 'could not update pg_net from % to %: %. Requests wait in net.http_request_queue until ALTER EXTENSION pg_net UPDATE succeeds or the server restarts.',
    installed, shipped, SQLERRM;
END $$;

-- migrate:down
-- Deliberately empty: migrate.sh applies this file with plain psql -f, so a statement here would
-- immediately undo the change above. See 20260809214500_supatype_mask.sql.
