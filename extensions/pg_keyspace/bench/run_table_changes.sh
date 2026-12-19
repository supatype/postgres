#!/usr/bin/env bash
# The row cache invalidation worker announces which tables changed.
#
# Two things are asserted here, and both were missing:
#
#   1. TRUNCATE invalidates. The keys-only decode plugin had no truncate
#      callback, so TRUNCATE on a registered table left every cached row served
#      from the cache after the table was empty.
#
#   2. The table-change feed. After every drain pass the worker publishes one
#      JSON message on `supacache:table_changes` (scoped by pg_keyspace.tenant)
#      naming the distinct tables that had a committed INSERT, UPDATE, DELETE or
#      TRUNCATE in the pass, heartbeats included. The REST response cache in
#      supatype-server keeps a per-table write count from it. It must see writes
#      from psql, from triggers, from functions, and from tables with no primary
#      key, and it must never name a table from another database.
#
# Plus the standing property: with the feed on, an idle cluster still consumes
# no xid (the worker resolves relids with read-only SPI).
#
# Self-contained. Override PGBIN, PGDATA, PGKS_PG_PORT, PGKS_RESP_PORT.
set -uo pipefail
SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
EXT_DIR=${PGKS_EXT_DIR:-$SCRIPT_DIR/../extension}
PGBIN=${PGBIN:-/usr/lib/postgresql/17/bin}
PGDATA=${PGDATA:-/tmp/pgks-tablechanges}
PORT=${PGKS_PG_PORT:-5478}
RESP=${PGKS_RESP_PORT:-6480}
PROFILE=${PGKS_BUILD_PROFILE:-release}
WINDOW=${PGKS_IDLE_WINDOW:-12}
CAP=/tmp/tc_feed.out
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
wait_coherent() { # <db>
  for _ in $(seq 1 60); do
    [ "$(Q "SELECT coherent FROM supacache.rowcache_coherence()" "$1")" = "t" ] && return 0
    sleep 1
  done
  return 1
}
next_xid() { Q "SELECT pg_snapshot_xmax(pg_current_snapshot())"; }
# How many messages for <db> name <table> in the capture.
named() { grep -c "\"db\":\"$1\".*\"tables\":\[[^]]*\"$2\"" $CAP 2>/dev/null || true; }
# Wait until a message for <db> names <table>.
wait_named() { # <db> <table> [timeout_s]
  for _ in $(seq 1 $(( ${3:-10} * 5 ))); do
    [ "$(named "$1" "$2")" -ge 1 ] 2>/dev/null && return 0
    sleep 0.2
  done
  return 1
}
tls_flag() {
  if redis-cli -p "$RESP" PING 2>&1 | grep -q 'PONG\|NOAUTH'; then echo ""; else echo "--tls --insecure"; fi
}

echo "=== build + install ==="
cd "$EXT_DIR"
REL_FLAG=""; [ "$PROFILE" = "release" ] && REL_FLAG="--release"
cargo pgrx install $REL_FLAG --pg-config $PGBIN/pg_config >/tmp/tc_install.log 2>&1 || {
  echo "EXTENSION INSTALL FAILED"; tail -30 /tmp/tc_install.log; exit 1; }
make -C "$SCRIPT_DIR/../plugin" PG_CONFIG=$PGBIN/pg_config install >/tmp/tc_plugin.log 2>&1 || {
  echo "PLUGIN INSTALL FAILED"; tail -20 /tmp/tc_plugin.log; exit 1; }

echo "=== cluster ==="
stop_pg
rm -rf $PGDATA; mkdir -p $PGDATA; chown postgres:postgres $PGDATA
su postgres -c "$PGBIN/initdb -D $PGDATA -U postgres" >/dev/null 2>&1
{
  echo "shared_preload_libraries = 'pg_keyspace'"
  echo "pg_keyspace.port = $RESP"
  echo "pg_keyspace.require_mask = off"
  echo "pg_keyspace.rowcache_decode = on"
  echo "pg_keyspace.rowcache_decode_ms = 200"
  echo "pg_keyspace.rowcache_refill = on"
  echo "pg_keyspace.rowcache_readthrough = on"
  echo "pg_keyspace.rowcache_invalidation_workers = 3"
  # The scope the feed is published under. A login whose tenant is `ta` and
  # which subscribes to `supacache:table_changes` meets it.
  echo "pg_keyspace.tenant = 'ta'"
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
restart
Q "CREATE EXTENSION pg_keyspace" >/dev/null
Q "CREATE DATABASE otherdb" >/dev/null
Q "CREATE EXTENSION pg_keyspace" otherdb >/dev/null
# A database with the extension and NO registered table. The table-change feed
# must still run there: a project that declares no cached table still needs the
# response cache invalidated.
Q "CREATE DATABASE bare" >/dev/null
Q "CREATE EXTENSION pg_keyspace" bare >/dev/null
Q "CREATE TABLE public.tc_bare(id int primary key, v text)" bare >/dev/null
restart

Q "CREATE TABLE public.tc_a(id bigint primary key, v text)" >/dev/null
Q "INSERT INTO public.tc_a VALUES (1,'one'),(2,'two')" >/dev/null
Q "CREATE TABLE public.tc_nopk(a int, b text)" >/dev/null
Q "INSERT INTO public.tc_nopk VALUES (1,'x'),(2,'y')" >/dev/null
Q "CREATE TABLE public.tc_src(id int primary key, v text)" >/dev/null
Q "CREATE TABLE public.tc_dst(id int, note text)" >/dev/null
Q "CREATE FUNCTION public.tc_src_trg() RETURNS trigger LANGUAGE plpgsql AS \$\$ BEGIN INSERT INTO public.tc_dst VALUES (NEW.id, NEW.v); RETURN NEW; END \$\$" >/dev/null
Q "CREATE TRIGGER tc_src_t AFTER INSERT ON public.tc_src FOR EACH ROW EXECUTE FUNCTION public.tc_src_trg()" >/dev/null
Q "CREATE TABLE public.tc_fnt(n int)" >/dev/null
Q "CREATE FUNCTION public.tc_fn() RETURNS void LANGUAGE plpgsql AS \$\$ BEGIN INSERT INTO public.tc_fnt VALUES (1); END \$\$" >/dev/null
Q "CREATE TABLE public.tc_other(id bigint primary key, v text)" otherdb >/dev/null
Q "SELECT supacache.rowcache_register('public.tc_a')" >/dev/null
Q "SELECT supacache.rowcache_register('public.tc_other')" otherdb >/dev/null
Q "INSERT INTO supacache.resp_credential(username,secret,role_name,tenant) VALUES ('alice','pw1','tenant_a','ta')" >/dev/null
Q "SELECT pg_reload_conf()" >/dev/null
wait_coherent postgres || echo "WARN: postgres never became coherent"
wait_coherent otherdb || echo "WARN: otherdb never became coherent"
sleep 2

echo
echo "########## 1. TRUNCATE invalidates a cached row ##########"
Q "SELECT supacache.rowcache_put('public.tc_a', 1)" >/dev/null
chk "the row is cached and served by the Custom Scan" \
    "Custom Scan (pg_keyspace_rowcache) on tc_a" \
    "$(Q "EXPLAIN (COSTS OFF) SELECT * FROM public.tc_a WHERE id=1" | head -1)"
chk "the cached row is served" "1|one" "$(Q "SELECT * FROM public.tc_a WHERE id=1")"
Q "TRUNCATE public.tc_a" >/dev/null
sleep 2
chk "after TRUNCATE the row is no longer served from the cache" "0" \
    "$(Q "SELECT count(*) FROM public.tc_a WHERE id=1")"
Q "INSERT INTO public.tc_a VALUES (1,'one'),(2,'two')" >/dev/null
sleep 1

echo
echo "########## 2. the table-change feed ##########"
TLS=$(tls_flag)
rm -f $CAP
# stdbuf so each pushed message reaches the file as it arrives.
timeout 90 stdbuf -oL redis-cli $TLS -p "$RESP" --user alice -a pw1 --no-auth-warning \
    SUBSCRIBE supacache:table_changes > $CAP 2>&1 &
SUBPID=$!
sleep 3
chk "heartbeats arrive with nothing changing (a message for db postgres)" "1" \
    "$([ "$(grep -c '"db":"postgres"' $CAP)" -ge 2 ] && echo 1 || echo 0)"

Q "UPDATE public.tc_a SET v='uno' WHERE id=1" >/dev/null
chk "UPDATE with a primary key names public.tc_a" "0" \
    "$(wait_named postgres public.tc_a 8; echo $?)"
Q "UPDATE public.tc_nopk SET b='z' WHERE a=1" >/dev/null
chk "UPDATE on a table with no primary key names public.tc_nopk" "0" \
    "$(wait_named postgres public.tc_nopk 8; echo $?)"
Q "DELETE FROM public.tc_nopk WHERE a=2" >/dev/null
sleep 1
Q "INSERT INTO public.tc_nopk VALUES (3,'w')" >/dev/null
Q "INSERT INTO public.tc_src VALUES (1,'t')" >/dev/null
chk "a write made by a trigger names the trigger's target public.tc_dst" "0" \
    "$(wait_named postgres public.tc_dst 8; echo $?)"
chk "the triggering table public.tc_src is named too" "0" \
    "$(wait_named postgres public.tc_src 8; echo $?)"
Q "SELECT public.tc_fn()" >/dev/null
chk "a write made inside a plpgsql function names public.tc_fnt" "0" \
    "$(wait_named postgres public.tc_fnt 8; echo $?)"
Q "TRUNCATE public.tc_fnt" >/dev/null
sleep 1.5
chk "TRUNCATE is announced (a message after it names public.tc_fnt twice over the run)" "1" \
    "$([ "$(named postgres public.tc_fnt)" -ge 2 ] && echo 1 || echo 0)"
Q "TRUNCATE public.tc_nopk, public.tc_dst" >/dev/null
sleep 1.5
Q "INSERT INTO public.tc_other VALUES (9,'o')" otherdb >/dev/null
chk "a write in the other database names public.tc_other in db otherdb" "0" \
    "$(wait_named otherdb public.tc_other 8; echo $?)"
Q "INSERT INTO public.tc_bare VALUES (1,'b')" bare >/dev/null
chk "a database with the extension and no registered table still names public.tc_bare" "0" \
    "$(wait_named bare public.tc_bare 8; echo $?)"
sleep 1

kill $SUBPID 2>/dev/null; wait $SUBPID 2>/dev/null
echo "        messages captured: $(grep -c '^{"v":1' $CAP)"

chk "the capture holds messages for all three databases (so the isolation checks below are not vacuous)" "1" \
    "$([ "$(grep -c '"db":"postgres"' $CAP)" -ge 1 ] && [ "$(grep -c '"db":"otherdb"' $CAP)" -ge 1 ] && [ "$(grep -c '"db":"bare"' $CAP)" -ge 1 ] && echo 1 || echo 0)"
chk "no message for db postgres names a table written only in otherdb" "0" \
    "$(grep '"db":"postgres"' $CAP | grep -c 'tc_other')"
chk "no message for db otherdb names a table written only in postgres" "0" \
    "$(grep '"db":"otherdb"' $CAP | grep -c 'tc_a\|tc_nopk\|tc_src\|tc_dst\|tc_fn')"
chk "no message for db bare names a table of another database" "0" \
    "$(grep '"db":"bare"' $CAP | grep -c 'tc_a\|tc_nopk\|tc_src\|tc_dst\|tc_fn\|tc_other')"
chk "no message for another database names public.tc_bare" "0" \
    "$(grep -v '"db":"bare"' $CAP | grep -c tc_bare)"
chk "the unregistered database publishes heartbeats (more than one message)" "1" \
    "$([ "$(grep -c '"db":"bare"' $CAP)" -ge 3 ] && echo 1 || echo 0)"
chk "every message is format version 1 with an epoch and a seq" "0" \
    "$(grep '^{"v":1' $CAP | grep -vc '"epoch":"[0-9a-f]\{16\}","seq":[0-9]\+,"interval_ms":[0-9]\+,"all":\(true\|false\),"tables":\[')"
# seq is consecutive within one (db, epoch). A gap here means a message was
# lost between the worker and this subscriber.
GAPS=$(perl -ne '
  next unless /^\{"v":1,"db":"([^"]+)","epoch":"([0-9a-f]+)","seq":(\d+)/;
  my ($d,$e,$s)=($1,$2,$3); my $k="$d/$e";
  $bad++ if exists $last{$k} && $s != $last{$k}+1;
  $last{$k}=$s; $n++;
  END { print(($n>0 ? ($bad||0) : "none"), "\n") }' $CAP)
chk "seq is consecutive within each (db, epoch)" "0" "$GAPS"
chk "tables lists are sorted and distinct" "0" \
    "$(perl -ne 'next unless /"tables":\[(.*)\]\}/; my @t=$1=~/"([^"]+)"/g; my @s=sort @t; my %u; $bad++ if "@t" ne "@s" || (grep {$u{$_}++} @t); END{print $bad||0}' $CAP)"

echo
echo "########## 3. the feed keeps the idle-xid property ##########"
sleep 3
X1=$(next_xid)
sleep "$WINDOW"
X2=$(next_xid)
echo "        next xid: $X1 -> $X2 over ${WINDOW}s"
chk "the next xid did not advance across ${WINDOW}s of idle with the feed running" "$X1" "$X2"

stop_pg
echo
echo "================================================"
echo "# result: $pass passed, $fail failed"
echo "================================================"
[ "$fail" -eq 0 ]
