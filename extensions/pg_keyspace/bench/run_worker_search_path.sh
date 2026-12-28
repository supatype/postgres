#!/usr/bin/env bash
# Every background worker runs its SQL with a fixed search order.
#
#   1. The database's own default search order does not reach a worker. The
#      database gets a default that puts copies of the catalog views and of
#      to_regclass() in another schema first. Each copy returns the real answer
#      and logs one line, and log_line_prefix names the process that logged it.
#      No worker of any of the five kinds may log that line. An ordinary session
#      must, or the check proves nothing.
#
#   2. A fixed order still finds a key type that an extension installed in
#      `public`. The invalidation worker re-reads a changed row by its primary
#      key, and citext and ltree have their own `=` there.
#
# Self-contained. Override PGBIN, PGDATA, PGKS_PG_PORT, PGKS_RESP_PORT.
set -uo pipefail
SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
EXT_DIR=${PGKS_EXT_DIR:-$SCRIPT_DIR/../extension}
PGBIN=${PGBIN:-/usr/lib/postgresql/17/bin}
PGDATA=${PGDATA:-/tmp/pgks-workerpath}
PORT=${PGKS_PG_PORT:-5491}
RESP=${PGKS_RESP_PORT:-6491}
PROFILE=${PGKS_BUILD_PROFILE:-release}
LOG=$PGDATA/log
pass=0; fail=0
chk() {
  if [ "$2" = "$3" ]; then echo "PASS  $1"; pass=$((pass+1));
  else echo "FAIL  $1"; echo "        expected: [$2]"; echo "        actual:   [$3]"; fail=$((fail+1)); fi
}
Q() { $PGBIN/psql -h /tmp -p $PORT -U postgres -d postgres -tAc "$1" 2>&1; }
stop_pg() { su postgres -c "$PGBIN/pg_ctl -D $PGDATA -m fast -w -t 120 stop" >/dev/null 2>&1; }
start_pg() {
  su postgres -c "$PGBIN/pg_ctl -D $PGDATA -l $LOG -o '-p $PORT -k /tmp' -w start" >/dev/null 2>&1
  for _ in $(seq 1 60); do Q "SELECT 1" | grep -q '^1$' && return 0; sleep 1; done
  echo "THE CLUSTER DID NOT START"; tail -20 $LOG; exit 1
}
wait_coherent() {
  for _ in $(seq 1 60); do
    [ "$(Q "SELECT coherent FROM supacache.rowcache_coherence()")" = "t" ] && return 0
    sleep 1
  done
  echo "THE ROW CACHE NEVER BECAME COHERENT"; tail -20 $LOG; return 1
}

echo "=== build + install ==="
cd "$EXT_DIR"
REL=""; [ "$PROFILE" = "release" ] && REL="--release"
cargo pgrx install $REL --pg-config $PGBIN/pg_config >/tmp/wsp_install.log 2>&1 || {
  echo "EXTENSION INSTALL FAILED"; tail -30 /tmp/wsp_install.log; exit 1; }
make -C "$SCRIPT_DIR/../plugin" PG_CONFIG=$PGBIN/pg_config install >/tmp/wsp_plugin.log 2>&1 || {
  echo "PLUGIN INSTALL FAILED"; tail -20 /tmp/wsp_plugin.log; exit 1; }

echo "=== a cluster with all five kinds of worker ==="
stop_pg
rm -rf "$PGDATA"; mkdir -p "$PGDATA"; chown postgres:postgres "$PGDATA"; chmod 700 "$PGDATA"
su postgres -c "$PGBIN/initdb -D $PGDATA -U postgres" >/dev/null 2>&1
{
  echo "shared_preload_libraries = 'pg_keyspace'"
  echo "pg_keyspace.port = $RESP"
  echo "pg_keyspace.require_mask = off"
  echo "pg_keyspace.durability = 'durable'"
  echo "pg_keyspace.relay_channels = 'inval:*'"
  echo "pg_keyspace.rowcache_decode = on"
  echo "pg_keyspace.rowcache_decode_ms = 200"
  echo "pg_keyspace.rowcache_refill = on"
  echo "wal_level = logical"
  echo "max_worker_processes = 16"
  echo "log_line_prefix = '%b [%p] '"
} >> "$PGDATA/postgresql.conf"
start_pg
# A PostgreSQL that restricts output plugins has to be told about this one.
if [ "$(Q "SELECT count(*) FROM pg_settings WHERE name='output_plugin_libraries'")" = "1" ]; then
  echo "output_plugin_libraries = 'supacache_keys'" >> "$PGDATA/postgresql.conf"
fi
Q "CREATE EXTENSION pg_keyspace" >/dev/null
Q "CREATE EXTENSION citext SCHEMA public; CREATE EXTENSION ltree SCHEMA public" >/dev/null
stop_pg; start_pg

echo ""
echo "########## 1. key types from public are found ##########"
Q "CREATE TABLE public.ks_ci(id citext PRIMARY KEY, v text)" >/dev/null
Q "INSERT INTO public.ks_ci SELECT 'Key' || g, 'old' FROM generate_series(1,5000) g; ANALYZE public.ks_ci" >/dev/null
Q "CREATE TABLE public.ks_lt(id ltree PRIMARY KEY, v text)" >/dev/null
Q "INSERT INTO public.ks_lt VALUES ('a.b','old')" >/dev/null
chk "the citext and ltree tables register" "t|t" \
    "$(Q "SELECT supacache.rowcache_register('public.ks_ci'), supacache.rowcache_register('public.ks_lt')")"
wait_coherent
hit() { Q "EXPLAIN (COSTS OFF) SELECT * FROM public.$1 WHERE id = '$2'::public.$3" | head -1 | grep -c 'pg_keyspace_rowcache'; }
for t in "ks_ci Key42 citext" "ks_lt a.b ltree"; do
  set -- $t
  Q "SELECT supacache.rowcache_put('public.$1', '$2'::public.$3)" >/dev/null
  worker=$(Q "SELECT pid FROM pg_stat_activity WHERE backend_type LIKE 'pg_keyspace: rowcache invalidation%' ORDER BY pid LIMIT 1")
  mark=$(wc -l < $LOG)
  Q "UPDATE public.$1 SET v = 'new' WHERE id = '$2'::public.$3" >/dev/null
  sleep 3
  chk "$3: the changed row is read back as it is now" "new" \
      "$(Q "SELECT v FROM public.$1 WHERE id = '$2'::public.$3")"
  chk "$3: the worker refilled it, so it is still served from the cache" "1" "$(hit $1 $2 $3)"
  chk "$3: the worker logged no error" "0" "$(tail -n +$((mark+1)) $LOG | grep -c 'pg_keyspace: rowcache.*ERROR')"
  chk "$3: and is the same process" "$worker" \
      "$(Q "SELECT pid FROM pg_stat_activity WHERE backend_type LIKE 'pg_keyspace: rowcache invalidation%' ORDER BY pid LIMIT 1")"
done
# The same re-read from a session with the workers' search order, where the scan
# counters can be seen: it must use the primary key, not read all 5000 rows.
chk "citext: the re-read uses the primary key index" "0|1" \
    "$(Q "BEGIN; SET LOCAL search_path = pg_catalog, pg_temp;
          SELECT 1 FROM supacache.rowcache_put('public.ks_ci', 'Key77'::public.citext);
          SELECT seq_scan, idx_scan FROM pg_stat_xact_user_tables WHERE relname = 'ks_ci'" | grep '|')"

echo ""
echo "########## 2. a database default does not reach a worker ##########"
Q "CREATE SCHEMA ks_first" >/dev/null
Q "CREATE FUNCTION ks_first.seen() RETURNS boolean LANGUAGE plpgsql STABLE AS
     \$f\$ BEGIN RAISE LOG 'ks_first was searched'; RETURN true; END \$f\$" >/dev/null
for v in pg_namespace pg_extension pg_available_extensions pg_class pg_inherits pg_index \
         pg_database pg_replication_slots pg_seclabel pg_settings; do
  Q "CREATE VIEW ks_first.$v AS SELECT * FROM pg_catalog.$v WHERE ks_first.seen()" >/dev/null
done
Q "CREATE FUNCTION ks_first.to_regclass(text) RETURNS regclass LANGUAGE sql STABLE AS
     \$f\$ SELECT CASE WHEN ks_first.seen() THEN pg_catalog.to_regclass(\$1) END \$f\$" >/dev/null
Q "ALTER DATABASE postgres SET search_path = ks_first, pg_catalog, public" >/dev/null
stop_pg
mark=$(wc -l < $LOG)
start_pg
wait_coherent
for i in $(seq 1 30); do redis-cli -p $RESP PING 2>/dev/null | grep -q PONG && break; sleep 1; done
# Work for each kind: a persisted key, one with a TTL, a relayed message, and a
# changed row in a registered table.
redis-cli -p $RESP SET wsp:a 1 >/dev/null 2>&1
redis-cli -p $RESP SET wsp:b 1 EX 60 >/dev/null 2>&1
redis-cli -p $RESP PUBLISH inval:x 1 >/dev/null 2>&1
Q "UPDATE public.ks_lt SET v = 'newer'" >/dev/null
sleep 12
tail -n +$((mark+1)) $LOG > /tmp/wsp_log.txt
chk "control: an ordinary session does search ks_first" "1" \
    "$(Q "SELECT count(*) FROM pg_namespace WHERE nspname = 'supacache'" >/dev/null
       [ "$(tail -n +$((mark+1)) $LOG | grep -c '^client backend.*ks_first was searched')" -ge 1 ] && echo 1 || echo 0)"
for kind in "RESP slot worker" "persistence worker" "expiry worker" "cross-instance relay" "rowcache invalidation worker"; do
  chk "$kind: running" "1" \
      "$([ "$(Q "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE backend_type LIKE 'pg_keyspace: $kind%'")" -ge 1 ] && echo 1 || echo 0)"
  chk "$kind: did not search ks_first" "0" \
      "$(grep -c "^pg_keyspace: $kind.*ks_first was searched" /tmp/wsp_log.txt)"
done

stop_pg
echo ""
echo "================================================"
echo "# result: $pass passed, $fail failed"
echo "================================================"
[ "$fail" -eq 0 ]
