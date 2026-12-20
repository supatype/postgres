#!/usr/bin/env bash
# The table-change feed for a database that installs pg_keyspace AFTER the
# server started.
#
# This is the shape of every managed database: the cluster starts with the
# library preloaded, the invalidation worker probes the database, finds no
# extension and marks it idle, and only then does the platform run
# CREATE EXTENSION pg_keyspace. A worker never probes an idle database again,
# and discovery records only databases it has not seen, so before 0.7.1 the
# database stayed idle until the next restart: no slot, no feed, and a REST
# response cache that bypassed itself forever.
#
# Asserted here, with NO restart after the install:
#   (a) the keyspace's own database, idle at start, participates within 15 s
#       of CREATE EXTENSION, gets its slot, and announces a psql UPDATE;
#   (b) the same for a second database created and given the extension later;
#   (c) the install does not touch a database that has no extension.
#
# Self-contained. Override PGBIN, PGDATA, PGKS_PG_PORT, PGKS_RESP_PORT.
set -uo pipefail
SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
EXT_DIR=${PGKS_EXT_DIR:-$SCRIPT_DIR/../extension}
PGBIN=${PGBIN:-/usr/lib/postgresql/17/bin}
PGDATA=${PGDATA:-/tmp/pgks-tclate}
PORT=${PGKS_PG_PORT:-5481}
RESP=${PGKS_RESP_PORT:-6483}
PROFILE=${PGKS_BUILD_PROFILE:-release}
CAP=/tmp/tclate_feed.out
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
tls_flag() {
  if redis-cli -p "$RESP" PING 2>&1 | grep -q 'PONG\|NOAUTH'; then echo ""; else echo "--tls --insecure"; fi
}
# The state the directory reports for <db>, read from a database that has the view.
state_of() { Q "SELECT state FROM supacache.pg_stat_keyspace_rowcache_databases WHERE datname='$1'" "$2"; }
slot_of() { Q "SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'supacache_rowcache_' || (SELECT oid FROM pg_database WHERE datname='$1')"; }
# Waits up to <secs> for <db> to have its slot; prints how many seconds it took, or "never".
wait_slot() {
  local db=$1 secs=$2 i
  for i in $(seq 1 "$secs"); do
    [ "$(slot_of "$db")" = "1" ] && { echo "$i"; return; }
    sleep 1
  done
  echo never
}
# Subscribes for <secs>, runs <sql> in <db> two seconds in, and prints how many
# feed messages for <db> named <table>.
announced() {
  local db=$1 table=$2 sql=$3 secs=${4:-8} tls; tls=$(tls_flag)
  rm -f $CAP
  ( timeout "$secs" stdbuf -oL redis-cli $tls -p "$RESP" SUBSCRIBE supacache:table_changes 2>&1 \
      | grep --line-buffered '^{"v":1' > $CAP ) &
  local sub=$!
  sleep 2
  Q "$sql" "$db" >/dev/null
  wait $sub
  grep "\"db\":\"$db\"" $CAP | grep -c "\"$table\""
}
within() { [ "$1" != "never" ] && [ "$1" -le "$2" ] && echo 1 || echo 0; }

echo "=== build + install ==="
cd "$EXT_DIR"
REL_FLAG=""; [ "$PROFILE" = "release" ] && REL_FLAG="--release"
cargo pgrx install $REL_FLAG --pg-config $PGBIN/pg_config >/tmp/tclate_install.log 2>&1 || {
  echo "EXTENSION INSTALL FAILED"; tail -30 /tmp/tclate_install.log; exit 1; }
make -C "$SCRIPT_DIR/../plugin" PG_CONFIG=$PGBIN/pg_config install >/tmp/tclate_plugin.log 2>&1 || {
  echo "PLUGIN INSTALL FAILED"; tail -20 /tmp/tclate_plugin.log; exit 1; }

echo "=== cluster ==="
stop_pg
rm -rf $PGDATA; mkdir -p $PGDATA; chown postgres:postgres $PGDATA
su postgres -c "$PGBIN/initdb -D $PGDATA -U postgres" >/dev/null 2>&1
{
  echo "shared_preload_libraries = 'pg_keyspace'"
  echo "pg_keyspace.port = $RESP"
  echo "pg_keyspace.require_mask = off"
  echo "pg_keyspace.require_auth = off"
  echo "pg_keyspace.rowcache_decode = on"
  echo "pg_keyspace.rowcache_decode_ms = 200"
  echo "pg_keyspace.rowcache_invalidation_workers = 1"
  # The managed shape: the keyspace's database IS the application database.
  echo "pg_keyspace.database = 'app'"
  echo "wal_level = logical"
  echo "max_replication_slots = 8"
  echo "max_wal_senders = 8"
  echo "max_worker_processes = 16"
  echo "autovacuum = off"
} >> $PGDATA/postgresql.conf
chown -R postgres:postgres $PGDATA
start_pg; wait_ready || { echo "NO START"; exit 1; }
if [ "$(Q "SELECT count(*) FROM pg_settings WHERE name='output_plugin_libraries'")" = "1" ]; then
  echo "output_plugin_libraries = 'supacache_keys'" >> $PGDATA/postgresql.conf
fi
Q "CREATE DATABASE app" >/dev/null
Q "CREATE DATABASE bare" >/dev/null
# A database whose only job is to hold the views, so the directory can be read
# before `app` has the extension. It participates, which is fine: a pool of one
# then cycles, exactly as a deployment with the keyspace's own database does.
Q "CREATE DATABASE observer" >/dev/null
Q "CREATE EXTENSION pg_keyspace" observer >/dev/null
restart
# The worker has started, leased `app`, found no extension and marked it idle.
for _ in $(seq 1 30); do
  [ "$(state_of app observer)" = "idle" ] && break
  sleep 1
done
sleep 5

echo
echo "########## 0. before the install ##########"
chk "app is idle while it has no extension" "idle" "$(state_of app observer)"
chk "app has no slot" "0" "$(slot_of app)"

echo
echo "########## 1. CREATE EXTENSION in the keyspace's database, no restart ##########"
Q "CREATE EXTENSION pg_keyspace" app >/dev/null
Q "CREATE TABLE public.t (id int PRIMARY KEY, v int); INSERT INTO public.t VALUES (1, 1)" app >/dev/null
T=$(wait_slot app 15)
echo "        app slot after: ${T}s"
chk "app gets its slot within 15 s of CREATE EXTENSION" "1" "$(within "$T" 15)"
chk "app participates" "participating" "$(state_of app app)"
chk "a psql UPDATE in app is announced" "1" \
    "$([ "$(announced app public.t "UPDATE public.t SET v = v + 1 WHERE id = 1")" -ge 1 ] && echo 1 || echo 0)"

echo
echo "########## 2. a database created and given the extension later ##########"
Q "CREATE DATABASE later" >/dev/null
Q "CREATE EXTENSION pg_keyspace" later >/dev/null
Q "CREATE TABLE public.u (id int PRIMARY KEY, v int); INSERT INTO public.u VALUES (1, 1)" later >/dev/null
T=$(wait_slot later 15)
echo "        later slot after: ${T}s"
chk "later gets its slot within 15 s of CREATE EXTENSION" "1" "$(within "$T" 15)"
chk "a psql UPDATE in later is announced" "1" \
    "$([ "$(announced later public.u "UPDATE public.u SET v = v + 1 WHERE id = 1")" -ge 1 ] && echo 1 || echo 0)"

echo
echo "########## 3. a database without the extension is left alone ##########"
chk "bare has no slot" "0" "$(slot_of bare)"

stop_pg
echo
echo "================================================"
echo "# result: $pass passed, $fail failed"
echo "================================================"
[ "$fail" -eq 0 ]
