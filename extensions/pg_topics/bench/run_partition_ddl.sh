#!/bin/bash
# The partition worker connects as the bootstrap superuser, and PostgreSQL evaluates a queue table's
# CHECK constraints and index predicates while it attaches or detaches a partition. Those are the
# owner's functions, so they must run as the owner.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
source "$HERE/lib.sh"
new_cluster

psql_as postgres "CREATE ROLE tenant_a LOGIN; CREATE SCHEMA tenant_a AUTHORIZATION tenant_a" >/dev/null

partitions() {
  psql_as postgres "SELECT count(*) FROM pg_inherits WHERE inhparent = 'tenant_a.ddl_q'::regclass"
}

# Lines that a tenant function logged, ending in whether the role it ran as is a superuser.
ran_as() {
  grep -c "pgt_const .* $1\$" "$PGDATA/log" || true
}

"$PGBIN/psql" -h /tmp -p "$PORT" -U tenant_a -d postgres -q -v ON_ERROR_STOP=1 >/dev/null 2>&1 <<'SQL'
BEGIN;
SELECT topic.create_topic('tenant_a.ddl_q', 1, retention => '2 minutes', partition_interval => '1 minute');
CREATE FUNCTION tenant_a.const_probe(tag text) RETURNS boolean LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
  RAISE LOG 'pgt_const % %', current_user, (SELECT usesuper FROM pg_catalog.pg_user WHERE usename = current_user);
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
chk "the tenant functions ran as their owner" yes \
  "$([ "$(ran_as f)" -gt 0 ] && echo yes || echo no)"
chk "no tenant function ran as a superuser" 0 "$(ran_as t)"
chk "no statement of the worker failed" 0 \
  "$(grep -c 'WARNING:  pg_topics partition worker' "$PGDATA/log" || true)"

refused=$(psql_as tenant_a "SELECT topic.owner_ddl('tenant_a.ddl_q'::regclass, 'SELECT 1')" || true)
chk "a role that is not a superuser cannot run owner_ddl" yes \
  "$(grep -q 'permission denied' <<<"$refused" && echo yes || echo no)"

echo "partition ddl: $pass passed, $fail failed"
[ "$fail" -eq 0 ]
