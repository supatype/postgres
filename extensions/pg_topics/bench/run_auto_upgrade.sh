#!/bin/bash
# A restart on a new build updates the extension, or says why it could not, without the log flood that
# an old catalogue used to cause.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
source "$HERE/lib.sh"
source "$HERE/lib_upgrade.sh"
new_cluster

install_old_versions

NEW=$(psql_as postgres "SELECT default_version FROM pg_available_extensions WHERE name = 'pg_topics'")
version() {
  installed postgres
}
logged() {
  grep -c -- "$1" "$PGDATA/log" || true
}
# old_catalogue [version]: puts the catalogue of that version, 0.1.4 by default, under the new library,
# holding one topic, with an empty log. The server is stopped, as it is while a new build is installed.
old_catalogue() {
  psql_as postgres "ALTER SYSTEM SET pg_topics.auto_upgrade = off" >/dev/null
  stop_pg >/dev/null
  start_pg >/dev/null
  psql_as postgres "DROP EXTENSION pg_topics CASCADE" >/dev/null
  psql_as postgres "DROP TABLE IF EXISTS public.up_q" >/dev/null
  psql_as postgres "CREATE EXTENSION pg_topics VERSION '${1:-0.1.4}'" >/dev/null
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

# --- From 0.2.0, with a share group in use ---
old_catalogue 0.2.0
start_pg >/dev/null
letters() {
  psql_as postgres "SELECT string_agg(log_offset::text, ',' ORDER BY log_offset) FROM topic.share_dead"
}
psql_as postgres "SELECT topic.create_share_group('jobs')" >/dev/null
psql_as postgres "INSERT INTO topic.share_dead (schema_name, topic, owner_role, group_name, band, log_offset, delivery_count, reason, archived_at)
                  VALUES ('public', 'up_q', 'postgres', 'jobs', 0, 100, 1, 'old', now() - interval '8 days'),
                         ('public', 'up_q', 'postgres', 'jobs', 0, 101, 1, 'new', now())" >/dev/null
# More than one tick of the partition worker, which is 10 seconds.
sleep 12
chk "the partition worker deletes no dead letter before the update" "100,101" "$(letters)"
chk "and logs nothing about the functions that are missing" 0 "$(logged 'pg_topics partition worker')"
stop_pg >/dev/null
: >"$PGDATA/log"
auto_upgrade on
start_pg >/dev/null
wait_for "[ \"\$(version)\" = \"$NEW\" ]" || true
chk "a restart updates 0.2.0 too" "$NEW" "$(version)"
wait_for '[ "$(letters)" = 101 ]' || true
chk "after it the partition worker deletes the letter past the retention, and no newer one" 101 "$(letters)"
psql_as postgres "SELECT topic.set_share_settings('jobs', delivery_limit => 9)" >/dev/null
chk "the settings and the dead letters of the group can be changed" "9|1" \
  "$(psql_as postgres "SELECT delivery_limit, topic.share_dead_delete('public.up_q', 'jobs', 0, '{101}') FROM topic.share_groups")"
chk "the partition worker logged nothing around the update" 0 "$(logged 'pg_topics partition worker')"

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

# --- The catalogue after the update, in each named database ---
make_databases
psql_as postgres "ALTER SYSTEM SET pg_topics.databases = 'from-0.1.4,from-0.2.0'" >/dev/null
# Five workers for each database are more than the default of 8.
psql_as postgres "ALTER SYSTEM SET max_worker_processes = 16" >/dev/null
stop_pg >/dev/null
auto_upgrade on
start_pg >/dev/null
for version in $VERSIONS; do
  wait_for "[ \"\$(installed from-$version)\" = \"$NEW\" ]" || true
  chk "the stamper of from-$version updates its database" "$NEW" "$(installed "from-$version")"
  chk "from-$version has the functions that 0.2.1 adds" "t|t|t" \
    "$(sql "from-$version" "SELECT to_regprocedure('topic.set_share_settings(text, interval, int, interval)') IS NOT NULL,
                                   to_regprocedure('topic.share_dead_delete(text, text, int, bigint[])') IS NOT NULL,
                                   to_regprocedure('topic.share_dead_expire(text, text, int)') IS NOT NULL")"
done
share_grants from-0.1.4
compare_catalogues "an automatic update"

echo "passed: $pass  failed: $fail"
[ "$fail" -eq 0 ]
