#!/bin/bash
# A restart on a new build updates the extension, or says why it could not, without the log flood that
# an old catalogue used to cause.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
source "$HERE/lib.sh"
new_cluster

# The last commit that ships 0.1.4 (tag v20.5.2), as in run_upgrade.sh.
OLD_REF=a40a8edd54
top=$(git -C "$HERE/.." rev-parse --show-toplevel)
mkdir "$WORK/old"
git -C "$top" archive "$OLD_REF:extensions/pg_topics" | tar -x -C "$WORK/old"
# Adds the 0.1.4 install script, and then puts the new library back.
(cd "$WORK/old/extension" && CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$HERE/../extension/target}-014" \
  cargo pgrx install --pg-config "$PG_CONFIG" >/dev/null)
(cd "$HERE/../extension" && cargo pgrx install --pg-config "$PG_CONFIG" >/dev/null)

NEW=$(psql_as postgres "SELECT default_version FROM pg_available_extensions WHERE name = 'pg_topics'")
version() {
  psql_as postgres "SELECT extversion FROM pg_extension WHERE extname = 'pg_topics'"
}
logged() {
  grep -c -- "$1" "$PGDATA/log" || true
}
# Puts the 0.1.4 catalogue under the new library, holding one topic, with an empty log. The server is
# stopped, as it is while a new build is installed.
old_catalogue() {
  psql_as postgres "ALTER SYSTEM SET pg_topics.auto_upgrade = off" >/dev/null
  stop_pg >/dev/null
  start_pg >/dev/null
  psql_as postgres "DROP EXTENSION pg_topics CASCADE" >/dev/null
  psql_as postgres "DROP TABLE IF EXISTS public.up_q" >/dev/null
  psql_as postgres "CREATE EXTENSION pg_topics VERSION '0.1.4'" >/dev/null
  psql_as postgres "SELECT topic.create_topic('public.up_q', 1)" >/dev/null
  psql_as postgres "SELECT topic.publish('public.up_q', '{\"n\": 1}')" >/dev/null
  wait_for '[ "$(unstamped public.up_q)" = 0 ]'
  stop_pg >/dev/null
  : >"$PGDATA/log"
}
auto_upgrade() {
  echo "pg_topics.auto_upgrade = $1" >>"$PGDATA/postgresql.auto.conf"
}

# --- On, the default ---
old_catalogue
auto_upgrade on
start_pg >/dev/null
wait_for "[ \"\$(version)\" = \"$NEW\" ]" || true
chk "a restart on the new build updates the extension" "$NEW" "$(version)"
chk "the log says so, once" 1 "$(logged "pg_topics stamper: updated the extension from version 0.1.4 to $NEW")"
psql_as postgres "SELECT topic.publish('public.up_q', '{\"n\": 2}')" >/dev/null
psql_as postgres "SELECT topic.publish('public.up_q', '{\"n\": 3}', not_before => now())" >/dev/null
wait_for "[ \"\$(psql_as postgres 'SELECT count(*) FROM public.up_q WHERE log_offset IS NOT NULL')\" = 3 ]" || true
chk "the topic carries on from its offsets, delayed publish included" "0,1,2" \
  "$(psql_as postgres "SELECT string_agg(log_offset::text, ',' ORDER BY log_offset) FROM public.up_q")"
stop_pg >/dev/null
: >"$PGDATA/log"
start_pg >/dev/null
sleep 3
chk "a restart with nothing to update logs nothing about it" 0 "$(logged 'the extension from version')"

# --- An update that cannot run ---
old_catalogue
start_pg >/dev/null
psql_as postgres "CREATE VIEW public.my_health AS SELECT * FROM topic.health()" >/dev/null
stop_pg >/dev/null
: >"$PGDATA/log"
auto_upgrade on
start_pg >/dev/null
wait_for "[ \"\$(logged 'could not update the extension')\" != 0 ]" || true
sleep 10
chk "a view on health() stops the update" 0.1.4 "$(version)"
chk "the log says why, once a minute" 1 "$(logged 'could not update the extension from version 0.1.4 to .*depend')"
psql_as postgres "SELECT topic.publish('public.up_q', '{\"n\": 2}')" >/dev/null
wait_for '[ "$(unstamped public.up_q)" = 0 ]' || true
chk "publishing still works" 0 "$(unstamped public.up_q)"
# Two stampers, one error a second each, for about 12 seconds.
flood=$(logged 'relation "topic.scheduled" does not exist')
chk "each stamper logs the missing table about once a second ($flood lines)" yes "$([ "$flood" -le 40 ] && echo yes || echo no)"
psql_as postgres "DROP VIEW public.my_health" >/dev/null
for _ in $(seq 70); do
  [ "$(version)" = "$NEW" ] && break
  sleep 1
done
chk "the update runs by itself once the view is gone" "$NEW" "$(version)"

# --- Off ---
old_catalogue
start_pg >/dev/null
wait_for "[ \"\$(logged 'pg_topics.auto_upgrade is off')\" != 0 ]" || true
sleep 3
chk "off leaves the extension alone" 0.1.4 "$(version)"
chk "off says what to run, once" 1 "$(logged 'pg_topics.auto_upgrade is off. Run ALTER EXTENSION pg_topics UPDATE')"

echo "passed: $pass  failed: $fail"
[ "$fail" -eq 0 ]
