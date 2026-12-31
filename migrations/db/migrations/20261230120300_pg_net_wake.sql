-- migrate:up

-- Sends the requests that waited for 20261230120200_pg_net_update.sql.
--
-- A file of its own, because the worker passes over a queue whose extension is being altered: it has
-- to be woken by a transaction that starts after the update has committed. Harmless when nothing
-- waits, and a no-op without pg_net or with a version that has no net.wake(). Idempotent.
DO $$
BEGIN
  IF to_regprocedure('net.wake()') IS NOT NULL THEN
    PERFORM net.wake();
  END IF;
EXCEPTION WHEN OTHERS THEN
  RAISE WARNING 'could not wake pg_net: %', SQLERRM;
END $$;

-- migrate:down
-- Deliberately empty: migrate.sh applies this file with plain psql -f, and there is nothing to undo.
