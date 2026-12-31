#!/usr/bin/env bash
# The row cache stores only the committed raw row.
#
# A read-through miss must not keep a row the reading session alone can see:
#
#   1. a row read inside a transaction that has an xid (including one that is
#      later rolled back) must not be cached;
#   2. a row read under a transaction-scoped snapshot (REPEATABLE READ or
#      SERIALIZABLE) may already be older than an applied invalidation;
#   3. a row read by a masked role is rewritten by supatype_mask and is not the
#      raw row the cache is meant to hold for every other caller.
#
# The manual rowcache_put surface likewise refuses a masked role.
#
# Self-contained: builds the extension, the output plugin and supatype_mask,
# and creates and destroys its own cluster. Override PGBIN, PGDATA,
# PGKS_PG_PORT, PGKS_RESP_PORT, PGKS_BUILD_PROFILE.
set -uo pipefail
SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
EXT_DIR=${PGKS_EXT_DIR:-$SCRIPT_DIR/../extension}
PGBIN=${PGBIN:-/usr/lib/postgresql/17/bin}
PGDATA=${PGDATA:-/tmp/pgks-storeguard}
PORT=${PGKS_PG_PORT:-5456}
RESP=${PGKS_RESP_PORT:-6436}
PROFILE=${PGKS_BUILD_PROFILE:-release}
pass=0; fail=0
chk() {
  if [ "$2" = "$3" ]; then echo "PASS  $1"; pass=$((pass+1));
  else echo "FAIL  $1"; echo "        expected: [$2]"; echo "        actual:   [$3]"; fail=$((fail+1)); fi
}
Q() { $PGBIN/psql -h /tmp -p $PORT -U postgres -d postgres -tAc "$1" 2>&1; }
asuser() { $PGBIN/psql -h /tmp -p $PORT -U "$1" -d postgres -tAc "$2" 2>&1; }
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
wait_coherent() {
  for _ in $(seq 1 "${1:-30}"); do
    [ "$(Q "SELECT coherent FROM supacache.rowcache_coherence()")" = "t" ] && { echo 1; return; }
    sleep 1
  done
  echo 0
}

echo "=== build + install ==="
cd "$EXT_DIR"
REL_FLAG=""; [ "$PROFILE" = "release" ] && REL_FLAG="--release"
cargo pgrx install $REL_FLAG --pg-config $PGBIN/pg_config >/tmp/storeguard_install.log 2>&1 || {
  echo "EXTENSION INSTALL FAILED"; tail -30 /tmp/storeguard_install.log; exit 1; }
make -C "$SCRIPT_DIR/../plugin" PG_CONFIG=$PGBIN/pg_config install >/tmp/storeguard_plugin.log 2>&1 || {
  echo "PLUGIN INSTALL FAILED"; tail -20 /tmp/storeguard_plugin.log; exit 1; }
make -C "$SCRIPT_DIR/../../supatype_mask" PG_CONFIG=$PGBIN/pg_config install >/tmp/storeguard_mask.log 2>&1 || {
  echo "MASK INSTALL FAILED"; tail -20 /tmp/storeguard_mask.log; exit 1; }

echo "=== cluster ==="
stop_pg
rm -rf $PGDATA; mkdir -p $PGDATA; chown postgres:postgres $PGDATA
su postgres -c "$PGBIN/initdb -D $PGDATA -U postgres" >/dev/null 2>&1
{
  echo "shared_preload_libraries = 'pg_keyspace,supatype_mask'"
  echo "pg_keyspace.port = $RESP"
  echo "pg_keyspace.require_mask = on"
  echo "pg_keyspace.rowcache_decode = on"
  echo "pg_keyspace.rowcache_decode_ms = 200"
  echo "pg_keyspace.rowcache_readthrough = on"
  echo "wal_level = logical"
  echo "max_replication_slots = 8"
  echo "max_wal_senders = 8"
  echo "max_worker_processes = 16"
} >> $PGDATA/postgresql.conf
chown -R postgres:postgres $PGDATA
start_pg; wait_ready || { echo "NO START"; exit 1; }
if [ "$(Q "SELECT count(*) FROM pg_settings WHERE name='output_plugin_libraries'")" = "1" ]; then
  grep -q "^output_plugin_libraries" $PGDATA/postgresql.conf || \
    echo "output_plugin_libraries = 'supacache_keys'" >> $PGDATA/postgresql.conf
  stop_pg; start_pg; wait_ready || { echo "NO START"; exit 1; }
fi
Q "CREATE EXTENSION pg_keyspace" >/dev/null
Q "CREATE EXTENSION supatype_mask" >/dev/null

echo "=== fixtures ==="
Q "CREATE TABLE public.rc_guard(id bigint primary key, note text, secret text)" >/dev/null
Q "INSERT INTO public.rc_guard VALUES (1,'committed','s1'),(2,'before','s2'),(3,'visible','top-secret'),(4,'four','s4')" >/dev/null
Q "DO \$\$ BEGIN
     IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='rc_reader') THEN CREATE ROLE rc_reader LOGIN; END IF;
     IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='service_role') THEN CREATE ROLE service_role LOGIN; END IF;
   END \$\$" >/dev/null
Q "CREATE OR REPLACE FUNCTION public.rc_can_read(r public.rc_guard) RETURNS bool
     LANGUAGE sql STABLE AS \$\$ SELECT current_user = 'service_role' \$\$" >/dev/null
Q "SECURITY LABEL FOR supatype ON COLUMN public.rc_guard.secret
     IS 'MASK READ public.rc_can_read WRITE public.rc_can_read'" >/dev/null
Q "GRANT SELECT ON public.rc_guard TO rc_reader, service_role" >/dev/null
Q "GRANT USAGE ON SCHEMA supacache TO rc_reader, service_role" >/dev/null
chk "the table registers" "t" "$(Q "SELECT supacache.rowcache_register('public.rc_guard')")"
chk "the cache is coherent" "1" "$(wait_coherent 60)"

echo
echo "########## 1. a transaction with an xid does not cache its row ##########"
Q "BEGIN; UPDATE public.rc_guard SET note='never committed' WHERE id=1;
   SELECT note FROM public.rc_guard WHERE id=1; ROLLBACK;" >/dev/null
chk "the rolled-back row was not stored" "" \
    "$(Q "SELECT supacache.rowcache_cached_has_external('public.rc_guard', 1::bigint)")"
chk "the committed value is what readers get" "committed" \
    "$(Q "SELECT note FROM public.rc_guard WHERE id=1")"

echo
echo "########## 2. a transaction-scoped snapshot does not cache its row ##########"
$PGBIN/psql -h /tmp -p $PORT -U postgres -d postgres -tAqc \
  "BEGIN ISOLATION LEVEL REPEATABLE READ;
   SELECT note FROM public.rc_guard WHERE id=2;
   SELECT pg_sleep(4);
   SELECT note FROM public.rc_guard WHERE id=2;
   COMMIT;" >/tmp/storeguard_rr.out 2>&1 &
rr_pid=$!
sleep 2
Q "UPDATE public.rc_guard SET note='after' WHERE id=2" >/dev/null
wait $rr_pid
sleep 1
chk "the old snapshot row was not stored" "" \
    "$(Q "SELECT supacache.rowcache_cached_has_external('public.rc_guard', 2::bigint)")"
chk "the committed update is what readers get" "after" \
    "$(Q "SELECT note FROM public.rc_guard WHERE id=2")"

echo
echo "########## 3. a masked read is not stored for everyone ##########"
chk "a masked role sees the masked value" "MASKED" \
    "$(asuser rc_reader "SELECT coalesce(secret,'MASKED') FROM public.rc_guard WHERE id=3")"
chk "the masked read was not stored" "" \
    "$(Q "SELECT supacache.rowcache_cached_has_external('public.rc_guard', 3::bigint)")"
chk "an exempt role reads the real value" "top-secret" \
    "$(asuser service_role "SELECT secret FROM public.rc_guard WHERE id=3")"

echo
echo "########## 4. a masked role cannot cache a row explicitly ##########"
chk "rowcache_put refuses a masked role" "f" \
    "$(asuser rc_reader "SELECT supacache.rowcache_put('public.rc_guard', 4)")"
chk "and writes no entry" "" \
    "$(Q "SELECT supacache.rowcache_cached_has_external('public.rc_guard', 4::bigint)")"

stop_pg
echo
echo "================================================"
echo "# result: $pass passed, $fail failed"
echo "================================================"
[ "$fail" -eq 0 ]
