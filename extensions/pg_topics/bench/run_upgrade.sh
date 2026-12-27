#!/bin/bash
# An install of each earlier version, updated by hand, has the same catalogue as a fresh install.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
source "$HERE/lib.sh"
source "$HERE/lib_upgrade.sh"
new_cluster
install_old_versions

make_databases
for version in $VERSIONS; do
  sql "from-$version" "ALTER EXTENSION pg_topics UPDATE"
done
share_grants from-0.1.4

# A share group with a held record and a dead letter from 0.2.0 works after the update. No worker stamps this
# database, and create_topic allows that only while pg_topics.databases is empty.
sql postgres "ALTER SYSTEM SET pg_topics.databases = ''"
stop_pg >/dev/null
start_pg >/dev/null
sql postgres "CREATE DATABASE used"
sql used "CREATE EXTENSION pg_topics VERSION '0.2.0';
          SELECT topic.create_topic('public.used_q', 1);
          SELECT topic.create_share_group('jobs');
          SELECT topic.publish('public.used_q', '{}') FROM generate_series(1, 2);
          SELECT topic.stamp_topic('public', 'used_q')" >/dev/null
sql used "SELECT * FROM topic.share_acquire('public.used_q', 'jobs', 'm')" >/dev/null
sql used "SELECT * FROM topic.share_ack('public.used_q', 'jobs', 'm', '[{\"band\":0,\"offset\":0,\"kind\":\"reject\"}]')" >/dev/null
sql used "ALTER EXTENSION pg_topics UPDATE"
chk "a group of 0.2.0 keeps its records and dead letters over the update" "1|1|1" \
  "$(sql used "SELECT topic.share_release_member('jobs', 'm'), dead, topic.share_dead_delete('public.used_q', 'jobs', 0, '{0}')
               FROM topic.share_lag('public.used_q', 'jobs')")"

compare_catalogues "an update"

echo "passed: $pass  failed: $fail"
[ "$fail" -eq 0 ]
