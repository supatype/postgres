#!/usr/bin/env bash
# A read-only probe must not take a transaction id (xid), and so must not make
# its transaction commit WAL-logged.
#
# pgrx's Spi::get_one and Spi::get_one_with_args run through client.update(),
# which calls Spi::mark_mutable(), which calls GetCurrentTransactionId(). Every
# such call assigns an xid, even for a plain SELECT. The row cache invalidation
# worker probes its database on a timer (rcdb_probe_self, slot_wal_status), so
# on a database with no traffic at all it consumed one xid and wrote one empty
# COMMIT record every two seconds, for as long as the cluster ran. That keeps
# the xmin horizon moving, wakes the WAL writer and every standby, and is
# visible on an idle database as a steady rise in xact_commit.
#
# The fix is get_one_ro, built on Spi::connect + client.select, which is the
# read-only path. This asserts both halves of the contract:
#
#   1. on an idle cluster, with the row cache workers running, the next xid
#      does not advance across a window several probe intervals long;
#   2. the SQL-callable status functions that go through table_exists and the
#      other converted reads leave the caller's transaction without an xid.
#
# Self-contained. Override PGBIN, PGDATA, PGKS_PG_PORT, PGKS_RESP_PORT.
set -uo pipefail
SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
EXT_DIR=${PGKS_EXT_DIR:-$SCRIPT_DIR/../extension}
PGBIN=${PGBIN:-/usr/lib/postgresql/17/bin}
PGDATA=${PGDATA:-/tmp/pgks-idlexid}
PORT=${PGKS_PG_PORT:-5477}
RESP=${PGKS_RESP_PORT:-6479}
PROFILE=${PGKS_BUILD_PROFILE:-release}
# Several probe intervals (PROBE_EVERY_US is 2s), so a probe that takes an xid
# shows up as a handful of them rather than one that could be a stray.
WINDOW=${PGKS_IDLE_WINDOW:-16}
pass=0; fail=0
chk() {
  if [ "$2" = "$3" ]; then echo "PASS  $1"; pass=$((pass+1));
  else echo "FAIL  $1"; echo "        expected: [$2]"; echo "        actual:   [$3]"; fail=$((fail+1)); fi
}
Q() { $PGBIN/psql -h /tmp -p $PORT -U postgres -d "${2:-postgres}" -tAc "$1" 2>&1; }
start_pg() { su postgres -c "$PGBIN/pg_ctl -D $PGDATA -l $PGDATA/log -o \"-p $PORT -k /tmp\" -w start" >/dev/null 2>&1; }
stop_pg() {
  su postgres -c "$PGBIN/pg_ctl -D $PGDATA -w -t 120 stop -m fast" >/dev/null 2>&1
  for _ in $(seq 1 120); do
    su postgres -c "$PGBIN/pg_ctl -D $PGDATA status" >/dev/null 2>&1 || return 0
    sleep 1
  done
  su postgres -c "$PGBIN/pg_ctl -D $PGDATA -w -t 60 stop -m immediate" >/dev/null 2>&1
  return 0
}
wait_ready() { for _ in $(seq 1 60); do Q "SELECT 1" | grep -q "^1$" && return 0; sleep 1; done; return 1; }
restart() { stop_pg; sleep 1; start_pg; wait_ready; sleep 2; }
# The next xid to be assigned. pg_current_snapshot() assigns nothing itself.
next_xid() { Q "SELECT pg_snapshot_xmax(pg_current_snapshot())"; }

echo "=== build + install ==="
cd "$EXT_DIR"
REL_FLAG=""; [ "$PROFILE" = "release" ] && REL_FLAG="--release"
cargo pgrx install $REL_FLAG --pg-config $PGBIN/pg_config >/tmp/idlexid_install.log 2>&1 || {
  echo "EXTENSION INSTALL FAILED"; tail -30 /tmp/idlexid_install.log; exit 1; }
make -C "$SCRIPT_DIR/../plugin" PG_CONFIG=$PGBIN/pg_config install >/tmp/idlexid_plugin.log 2>&1 || {
  echo "PLUGIN INSTALL FAILED"; tail -20 /tmp/idlexid_plugin.log; exit 1; }

echo "=== cluster ==="
stop_pg
rm -rf $PGDATA; mkdir -p $PGDATA; chown postgres:postgres $PGDATA
su postgres -c "$PGBIN/initdb -D $PGDATA -U postgres" >/dev/null 2>&1
{
  echo "shared_preload_libraries = 'pg_keyspace'"
  echo "pg_keyspace.port = $RESP"
  echo "pg_keyspace.require_mask = off"
  echo "pg_keyspace.rowcache_decode = on"
  echo "pg_keyspace.rowcache_refill = on"
  echo "pg_keyspace.rowcache_invalidation_workers = 1"
  echo "wal_level = logical"
  echo "max_replication_slots = 8"
  echo "max_wal_senders = 8"
  echo "max_worker_processes = 16"
  # Autovacuum and autoanalyze take xids of their own, which would read as the
  # probe regressing. Nothing here needs them.
  echo "autovacuum = off"
} >> $PGDATA/postgresql.conf
chown -R postgres:postgres $PGDATA
start_pg; wait_ready || { echo "NO START"; exit 1; }
if [ "$(Q "SELECT count(*) FROM pg_settings WHERE name='output_plugin_libraries'")" = "1" ]; then
  echo "output_plugin_libraries = 'supacache_keys'" >> $PGDATA/postgresql.conf
fi
Q "CREATE TABLE public.t(id bigint primary key, v text)" >/dev/null
Q "INSERT INTO public.t VALUES (1,'one')" >/dev/null
restart
Q "CREATE EXTENSION pg_keyspace" >/dev/null
restart
chk "the table registers for the row cache" "t" "$(Q "SELECT supacache.rowcache_register('public.t')")"

echo
echo "########## 1. an idle database consumes no xids ##########"
# Wait for the invalidation worker to be draining its slot, so the probe and the
# per-pass slot_wal_status check are both running, not still starting up.
for _ in $(seq 1 60); do
  [ "$(Q "SELECT count(*) FROM pg_replication_slots WHERE slot_name LIKE 'supacache_rowcache%'")" -ge 1 ] 2>/dev/null && break
  sleep 1
done
chk "the invalidation slot exists, so the worker is draining" "1" \
    "$(Q "SELECT count(*) FROM pg_replication_slots WHERE slot_name LIKE 'supacache_rowcache%'")"
sleep 5
X1=$(next_xid); C1=$(Q "SELECT xact_commit FROM pg_stat_database WHERE datname='postgres'")
sleep "$WINDOW"
X2=$(next_xid); C2=$(Q "SELECT xact_commit FROM pg_stat_database WHERE datname='postgres'")
echo "        next xid: $X1 -> $X2 over ${WINDOW}s   (xact_commit $C1 -> $C2)"
chk "the next xid did not advance across ${WINDOW}s of idle" "$X1" "$X2"

echo
echo "########## 2. the status functions leave the transaction without an xid ##########"
# On stdin, not -c: -c prints only the last statement of a multi-statement string.
OUT=$($PGBIN/psql -h /tmp -p $PORT -U postgres -d postgres -tA 2>&1 <<SQL
BEGIN;
SELECT 'before=' || coalesce(pg_current_xact_id_if_assigned()::text, 'none');
SELECT count(*) FROM supacache.topology_change();
SELECT count(*) FROM supacache.rowcache_registration_status();
SELECT count(*) FROM supacache.replication_status();
SELECT count(*) FROM supacache.rowcache_coherence();
SELECT count(*) FROM supacache.invalidation_stats();
SELECT 'after=' || coalesce(pg_current_xact_id_if_assigned()::text, 'none');
ROLLBACK;
SQL
)
OUT=$(echo "$OUT" | grep -E "^(before|after)=")
chk "no xid before the calls" "before=none" "$(echo "$OUT" | grep '^before=')"
chk "still no xid after topology_change, registration_status, replication_status, coherence, invalidation_stats" \
    "after=none" "$(echo "$OUT" | grep '^after=')"

stop_pg
echo
echo "================================================"
echo "# result: $pass passed, $fail failed"
echo "================================================"
[ "$fail" -eq 0 ]
