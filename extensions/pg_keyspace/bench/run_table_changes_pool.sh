#!/usr/bin/env bash
# The table-change feed across a pool that has to cycle.
#
# A normal deployment has two participating databases (POSTGRES_DB and the
# keyspace's own database) and `rowcache_invalidation_workers` defaults to 1, so
# one worker serves each database in turn and hands it on. A hand-over loses
# nothing: the slot keeps the changes and the next worker resumes from it. The
# subscriber, though, treats a new epoch as "messages were missed" and throws
# away every cached answer, so a feed that started a new epoch on every
# hand-over would empty the response cache on every cycle.
#
# Asserted here, with two participating databases on a pool of ONE:
#   (a) across at least 3 hand-overs each database keeps ONE epoch, with
#       consecutive seq;
#   (b) the longest gap between consecutive messages for a database stays under
#       5 s, the subscriber's liveness floor (max(3*interval_ms, 5s)), and is
#       reported;
#   (c) when a database's slot is dropped and so recreated, the epoch changes,
#       because changes in the gap may have been missed.
#
# Self-contained. Override PGBIN, PGDATA, PGKS_PG_PORT, PGKS_RESP_PORT,
# PGKS_POOL_WINDOW (seconds of capture).
set -uo pipefail
SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
EXT_DIR=${PGKS_EXT_DIR:-$SCRIPT_DIR/../extension}
PGBIN=${PGBIN:-/usr/lib/postgresql/17/bin}
PGDATA=${PGDATA:-/tmp/pgks-tcpool}
PORT=${PGKS_PG_PORT:-5479}
RESP=${PGKS_RESP_PORT:-6481}
PROFILE=${PGKS_BUILD_PROFILE:-release}
WINDOW=${PGKS_POOL_WINDOW:-70}
CAP=/tmp/tcpool_feed.out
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
# Capture <seconds> of the feed into $CAP, each message prefixed with its arrival time.
capture() {
  local secs=$1 tls; tls=$(tls_flag)
  rm -f $CAP
  timeout "$secs" stdbuf -oL redis-cli $tls -p "$RESP" --user alice -a pw1 --no-auth-warning \
      SUBSCRIBE supacache:table_changes 2>&1 \
    | perl -MTime::HiRes=time -ne 'BEGIN{$|=1} print time, " $_" if /^\{"v":1/' > $CAP
}
# Per-database summary of the capture: epochs seen, seq breaks within an epoch,
# messages, longest gap in seconds, and gaps over 2 s (a hand-over each).
summ() { # <db> <field>
  perl -e '
    my ($db,$f)=@ARGV; my (%ep,$last,$prev,$bad,$n,$max,$ho);
    while (<STDIN>) {
      next unless /^([\d.]+) \{"v":1,"db":"\Q$db\E","epoch":"([0-9a-f]+)","seq":(\d+)/;
      my ($t,$e,$s)=($1,$2,$3); $ep{$e}++; $n++;
      $bad++ if defined $last && $e eq $last->[0] && $s != $last->[1]+1;
      if (defined $prev) { my $g=$t-$prev; $max=$g if !defined $max || $g>$max; $ho++ if $g>2 }
      $last=[$e,$s]; $prev=$t;
    }
    my %o=(epochs=>scalar(keys %ep), breaks=>$bad||0, n=>$n||0, maxgap=>sprintf("%.2f",$max||0), handovers=>$ho||0);
    print $o{$f};' "$1" "$2" < $CAP
}

echo "=== build + install ==="
cd "$EXT_DIR"
REL_FLAG=""; [ "$PROFILE" = "release" ] && REL_FLAG="--release"
cargo pgrx install $REL_FLAG --pg-config $PGBIN/pg_config >/tmp/tcpool_install.log 2>&1 || {
  echo "EXTENSION INSTALL FAILED"; tail -30 /tmp/tcpool_install.log; exit 1; }
make -C "$SCRIPT_DIR/../plugin" PG_CONFIG=$PGBIN/pg_config install >/tmp/tcpool_plugin.log 2>&1 || {
  echo "PLUGIN INSTALL FAILED"; tail -20 /tmp/tcpool_plugin.log; exit 1; }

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
  # ONE worker for two participating databases: the default, and the shape of a
  # normal deployment. Lease length is left at its default on purpose.
  echo "pg_keyspace.rowcache_invalidation_workers = 1"
  echo "pg_keyspace.tenant = 'ta'"
  # The keyspace's own database, as the image's keyspace-setup does.
  echo "pg_keyspace.database = 'dba'"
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
Q "CREATE DATABASE dba" >/dev/null
Q "CREATE DATABASE dbb" >/dev/null
for d in dba dbb; do Q "CREATE EXTENSION pg_keyspace" $d >/dev/null; done
restart
# The credential table is created by the RESP worker in the keyspace's database.
for _ in $(seq 1 60); do
  [ "$(Q "SELECT to_regclass('supacache.resp_credential') IS NOT NULL" dba)" = "t" ] && break
  sleep 1
done
Q "INSERT INTO supacache.resp_credential(username,secret,role_name,tenant) VALUES ('alice','pw1','tenant_a','ta')" dba >/dev/null
Q "SELECT pg_reload_conf()" >/dev/null
sleep 2

echo
echo "########## 1. two participating databases on a pool of one ##########"
for _ in $(seq 1 60); do
  [ "$(Q "SELECT count(*) FROM supacache.pg_stat_keyspace_rowcache_databases WHERE state='participating' AND datname IN ('dba','dbb')" dba)" = "2" ] && break
  sleep 1
done
chk "both databases participate" "2" \
    "$(Q "SELECT count(*) FROM supacache.pg_stat_keyspace_rowcache_databases WHERE state='participating' AND datname IN ('dba','dbb')" dba)"
chk "the pool is one worker" "1" "$(Q "SHOW pg_keyspace.rowcache_invalidation_workers")"

echo
echo "########## 2. hand-overs keep the epoch ##########"
echo "        capturing ${WINDOW}s of the feed"
capture "$WINDOW"
for d in dba dbb; do
  echo "        $d: $(summ $d n) messages, $(summ $d handovers) hand-overs, $(summ $d epochs) epoch(s), longest gap $(summ $d maxgap)s"
done
for d in dba dbb; do
  chk "$d: at least 3 hand-overs were observed" "1" \
      "$([ "$(summ $d handovers)" -ge 3 ] && echo 1 || echo 0)"
  chk "$d: one epoch across every hand-over" "1" "$(summ $d epochs)"
  chk "$d: seq is consecutive across hand-overs" "0" "$(summ $d breaks)"
done

echo
echo "########## 3. the longest gap stays under the subscriber's liveness floor ##########"
for d in dba dbb; do
  chk "$d: longest gap $(summ $d maxgap)s is under 5s" "1" \
      "$([ "$(perl -e 'print $ARGV[0] < 5 ? 1 : 0' "$(summ $d maxgap)")" = "1" ] && echo 1 || echo 0)"
done

echo
echo "########## 4. a recreated slot starts a new epoch ##########"
E0=$(grep '"db":"dba"' $CAP | tail -1 | sed 's/.*"epoch":"\([0-9a-f]*\)".*/\1/')
SLOT=$(Q "SELECT 'supacache_rowcache_' || oid FROM pg_database WHERE datname='dba'")
# Dropping needs the slot idle, which is true whenever the worker is on the
# other database; keep trying until it is.
DROPPED=0
for _ in $(seq 1 120); do
  if Q "SELECT pg_drop_replication_slot('$SLOT')" | grep -q '^$'; then DROPPED=1; break; fi
  sleep 0.5
done
chk "the slot of dba was dropped while idle" "1" "$DROPPED"
capture 40
E1=$(grep '"db":"dba"' $CAP | tail -1 | sed 's/.*"epoch":"\([0-9a-f]*\)".*/\1/')
echo "        dba epoch before: $E0, after: $E1"
chk "dba has a different epoch after its slot was recreated" "1" \
    "$([ -n "$E1" ] && [ "$E0" != "$E1" ] && echo 1 || echo 0)"
chk "dba's epoch is stable after the change (one new epoch, not one per hand-over)" "1" \
    "$(summ dba epochs)"
chk "dbb's epoch is unaffected by dba's slot loss" "1" \
    "$([ "$(summ dbb epochs)" = "1" ] && echo 1 || echo 0)"

stop_pg
echo
echo "================================================"
echo "# result: $pass passed, $fail failed"
echo "================================================"
[ "$fail" -eq 0 ]
