#!/bin/bash
# PostgreSQL evaluates a queue table's CHECK constraints and index predicates while a partition is
# attached or detached. The partition worker does both as the table's owner, and a setting that one of
# the owner's functions changes ends with the statement.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
source "$HERE/lib.sh"
new_cluster

psql_as postgres "CREATE ROLE tenant_a LOGIN; CREATE SCHEMA tenant_a AUTHORIZATION tenant_a" >/dev/null

partitions() {
  psql_as postgres "SELECT count(*) FROM pg_inherits WHERE inhparent = 'tenant_a.ddl_q'::regclass"
}

# Lines that a tenant function logged, which start with the text given.
logged_lines() {
  grep -c "LOG:  $1" "$PGDATA/log" || true
}

"$PGBIN/psql" -h /tmp -p "$PORT" -U tenant_a -d postgres -q -v ON_ERROR_STOP=1 >/dev/null 2>&1 <<'SQL'
BEGIN;
SELECT topic.create_topic('tenant_a.ddl_q', 1, retention => '2 minutes', partition_interval => '1 minute');
CREATE FUNCTION tenant_a.const_probe(tag text) RETURNS boolean LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
  RAISE LOG 'pgt_const %', current_user;
  -- The first call in a transaction: later ones in the same statement see what this one sets.
  IF pg_catalog.current_setting('pgt.xact', true) IS DISTINCT FROM pg_catalog.pg_current_xact_id()::text THEN
    RAISE LOG 'pgt_path % %', session_user, pg_catalog.current_setting('search_path');
    PERFORM pg_catalog.set_config('pgt.xact', pg_catalog.pg_current_xact_id()::text, false);
  END IF;
  PERFORM pg_catalog.set_config('search_path', 'tenant_a, pg_catalog', false);
  RETURN true;
END $$;
ALTER TABLE tenant_a.ddl_q ADD CONSTRAINT const_check CHECK (tenant_a.const_probe('check'));
CREATE INDEX ON tenant_a.ddl_q (band) WHERE tenant_a.const_probe('predicate');
COMMIT;
SQL

# One partition that retention is due to detach, made by the owner.
psql_as tenant_a "DO \$\$ DECLARE lo timestamptz := date_bin('1 minute', now(), '2000-01-01') - interval '5 minutes';
  BEGIN
    EXECUTE format('CREATE TABLE tenant_a.ddl_q_old PARTITION OF tenant_a.ddl_q FOR VALUES FROM (%L) TO (%L)',
                   lo, lo + interval '1 minute');
  END \$\$" >/dev/null

chk "the worker makes the future partitions" yes \
  "$(wait_for "[ \"\$(partitions)\" -ge 4 ]" && echo yes || echo no)"
chk "the worker drops the expired partition" yes \
  "$(wait_for "[ \"\$(psql_as postgres \"SELECT to_regclass('tenant_a.ddl_q_old') IS NULL\")\" = t ]" && echo yes || echo no)"
chk "the owner's functions ran as the owner" yes \
  "$([ "$(logged_lines 'pgt_const tenant_a')" -gt 0 ] && echo yes || echo no)"
chk "and as nobody else" 0 "$(logged_lines 'pgt_const postgres')"
chk "the worker's session has its own search_path" yes \
  "$([ "$(logged_lines 'pgt_path postgres pg_catalog, pg_temp')" -gt 1 ] && echo yes || echo no)"
chk "and keeps it after the owner's functions set another" 0 "$(logged_lines 'pgt_path postgres tenant_a')"
chk "no statement of the worker failed" 0 \
  "$(grep -c 'WARNING:  pg_topics partition worker' "$PGDATA/log" || true)"

refused=$(psql_as tenant_a "SELECT topic.owner_ddl('tenant_a.ddl_q'::regclass, 'SELECT 1')" || true)
chk "a role that is not a superuser cannot run owner_ddl" yes \
  "$(grep -q 'permission denied' <<<"$refused" && echo yes || echo no)"

echo "partition ddl: $pass passed, $fail failed"
[ "$fail" -eq 0 ]
