#!/bin/bash
# A schema change that arrives while a statement is being rewritten.
#
# A change to any table in the database empties every session's cache of masked columns. The
# reader here is held in the middle of its rewrite, having looked up `first` but not yet
# `second`, until a change to a third table commits. It used to go on reading what it had
# looked up for `first` out of the emptied cache, and return the column unmasked.
#
# Expects a running server with the extension installed, as run-tests.sh leaves it.
set -e

DB=mask_concurrent
PSQL="${PG_BIN:-/usr/lib/postgresql/17/bin}/psql -X -q -At -v ON_ERROR_STOP=1 -h ${PGHOST:-localhost} -p ${PGPORT:-5555} -U postgres"
read_out=$(mktemp)
cleanup() {
  $PSQL -d postgres -c "DROP DATABASE IF EXISTS $DB WITH (FORCE)" -c 'DROP ROLE IF EXISTS mask_reader'
  rm "$read_out"
}
trap cleanup EXIT

$PSQL -d postgres -c "CREATE DATABASE $DB" -c 'CREATE ROLE mask_reader'
$PSQL -d "$DB" <<'SQL'
LOAD 'supatype_mask';
CREATE EXTENSION supatype_mask;
CREATE TABLE unrelated (a int);
-- The masked columns are in different places, so an entry overwritten by the other
-- table's names the wrong column.
CREATE TABLE first (secret text);
CREATE TABLE second (id int, secret text);
INSERT INTO first VALUES ('hidden');
INSERT INTO second VALUES (1, 'hidden');
CREATE FUNCTION nobody() RETURNS boolean LANGUAGE sql STABLE AS 'SELECT false';
SECURITY LABEL FOR supatype ON COLUMN first.secret IS 'MASK READ public.nobody';
SECURITY LABEL FOR supatype ON COLUMN second.secret IS 'MASK READ public.nobody';
GRANT SELECT ON first, second TO mask_reader;
CREATE PROCEDURE wait_until(condition text) LANGUAGE plpgsql AS $$
DECLARE met boolean;
BEGIN
  FOR i IN 1..600 LOOP
    EXECUTE 'SELECT EXISTS (SELECT FROM pg_locks WHERE ' || condition || ')' INTO met;
    IF met THEN RETURN; END IF;
    PERFORM pg_sleep(0.05);
  END LOOP;
  RAISE 'gave up waiting until %', condition;
END $$;
SQL

# Labels are read from pg_seclabel, so a lock on it holds the reader at the first table it
# has not looked up yet. The advisory lock says the reader has looked up `first`.
$PSQL -d "$DB" > "$read_out" 2>&1 <<'SQL' &
LOAD 'supatype_mask';
SET ROLE mask_reader;
SELECT coalesce(secret, 'masked') FROM first;
DO 'BEGIN PERFORM pg_advisory_lock(1); END';
CALL wait_until($$relation = 'pg_seclabel'::regclass AND mode = 'AccessExclusiveLock' AND granted$$);
SELECT coalesce(first.secret, second.secret, 'masked') FROM first, second;
SQL
reader=$!

$PSQL -d "$DB" <<'SQL'
CALL wait_until($$locktype = 'advisory' AND granted$$);
BEGIN;
LOCK TABLE pg_seclabel IN ACCESS EXCLUSIVE MODE;
CALL wait_until($$relation = 'pg_seclabel'::regclass AND NOT granted$$);
ALTER TABLE unrelated ADD COLUMN b int;
COMMIT;
SQL
wait "$reader" || true

if [ "$(cat "$read_out")" != $'masked\nmasked' ]; then
  echo "not ok - a schema change during a rewrite unmasked a column. The reader saw:"
  cat "$read_out"
  exit 1
fi
echo "ok - a schema change during a rewrite leaves every column masked"
