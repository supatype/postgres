#!/bin/bash
# An install of each earlier version below, updated, has the same catalogue as a fresh install.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
source "$HERE/lib.sh"
new_cluster

# The last commit that ships each version: 0.1.4 is in tag v20.5.2, and 0.2.0 in v20.6.0. Set OLD_SRC to a
# directory with a copy of extensions/pg_topics at each commit, named by version, where git cannot
# read the history.
VERSIONS="0.1.4 0.2.0"
declare -A OLD_REF=([0.1.4]=a40a8edd54 [0.2.0]=98f9649b67)

# old_source <version>: the directory of its sources.
old_source() {
  local dir top
  if [ -n "${OLD_SRC:-}" ]; then
    echo "$OLD_SRC/$1"
    return
  fi
  dir="$WORK/old-$1"
  mkdir "$dir"
  # Run from the top of the repository: inside a subdirectory, git archive keeps only the paths
  # under that subdirectory, and the tree of extensions/pg_topics has none, so the archive is empty.
  top=$(git -C "$HERE/.." rev-parse --show-toplevel)
  git -C "$top" archive "${OLD_REF[$1]}:extensions/pg_topics" | tar -x -C "$dir"
  echo "$dir"
}

# Adds the install script of each old version, and then puts the library of this one back.
for version in $VERSIONS; do
  old=$(old_source "$version")
  if [ ! -d "$old/extension" ]; then
    echo "FAIL  no $version sources at $old/extension" >&2
    exit 1
  fi
  (cd "$old/extension" && CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$HERE/../extension/target}-${version//./}" \
    cargo pgrx install --pg-config "$PG_CONFIG" >/dev/null)
done
(cd "$HERE/../extension" && cargo pgrx install --pg-config "$PG_CONFIG" >/dev/null)

sql() {
  "$PGBIN/psql" -h /tmp -p "$PORT" -U postgres -d "$1" -v ON_ERROR_STOP=1 -qtAc "$2"
}

# The grants that the updates must carry over: 0.2.0 makes topic.publish and topic.health() again, and
# 0.2.1 gives the share group functions a new body.
grants() {
  sql "$1" "GRANT EXECUTE ON FUNCTION topic.health() TO monitor_role;
            REVOKE EXECUTE ON FUNCTION topic.publish FROM PUBLIC;
            GRANT EXECUTE ON FUNCTION topic.publish TO monitor_role WITH GRANT OPTION"
}
share_grants() {
  sql "$1" "REVOKE EXECUTE ON FUNCTION topic.create_share_group FROM PUBLIC;
            GRANT EXECUTE ON FUNCTION topic.create_share_group TO monitor_role"
}

sql postgres "CREATE ROLE monitor_role"
sql postgres "CREATE DATABASE fresh"
sql fresh "CREATE EXTENSION pg_topics"
grants fresh
share_grants fresh
for version in $VERSIONS; do
  sql postgres "CREATE DATABASE \"from-$version\""
  sql "from-$version" "CREATE EXTENSION pg_topics VERSION '$version'"
  chk "the database starts at $version" "$version" \
    "$(sql "from-$version" "SELECT extversion FROM pg_extension WHERE extname = 'pg_topics'")"
  grants "from-$version"
  # 0.1.4 has no share groups, so there the grant comes after the update.
  [ "$version" = 0.1.4 ] || share_grants "from-$version"
  sql "from-$version" "ALTER EXTENSION pg_topics UPDATE"
  [ "$version" != 0.1.4 ] || share_grants "from-$version"
done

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

# The catalogue with its ACLs. pg_dump leaves out the members of an extension, so take them out of it
# first. The list of tables whose rows a dump keeps is read before that.
catalogue() {
  sql "$1" "SELECT 'config dump: ' || c.oid::regclass || ' ' || coalesce(u.condition, '')
            FROM pg_extension e, unnest(e.extconfig, e.extcondition) u(oid, condition)
            JOIN pg_class c ON c.oid = u.oid WHERE e.extname = 'pg_topics' ORDER BY 1"
  sql "$1" "SELECT 'version: ' || extversion FROM pg_extension WHERE extname = 'pg_topics'"
  sql "$1" "SELECT format('ALTER EXTENSION pg_topics DROP %s %s;', i.type, i.identity)
            FROM pg_depend d JOIN pg_extension e ON e.oid = d.refobjid
            CROSS JOIN LATERAL pg_identify_object(d.classid, d.objid, 0) i
            WHERE d.refclassid = 'pg_extension'::regclass AND e.extname = 'pg_topics' AND d.deptype = 'e'
              -- The row types of tables and their array types leave with their tables.
              AND NOT EXISTS (SELECT FROM pg_type y WHERE d.classid = 'pg_type'::regclass AND y.oid = d.objid
                              AND (y.typrelid <> 0 OR y.typelem <> 0))" \
    >"$WORK/$1.detach.sql"
  "$PGBIN/psql" -h /tmp -p "$PORT" -U postgres -d "$1" -v ON_ERROR_STOP=1 -q -f "$WORK/$1.detach.sql"
  "$PGBIN/pg_dump" -h /tmp -p "$PORT" -U postgres --schema-only "$1" | grep -vE '^(--|\\(un)?restrict|$)'
}

catalogue fresh >"$WORK/fresh.txt"
chk "the dump holds the catalogue" yes "$([ "$(wc -l <"$WORK/fresh.txt")" -gt 1000 ] && echo yes || echo no)"
for version in $VERSIONS; do
  catalogue "from-$version" >"$WORK/updated.txt"
  differences=$(diff "$WORK/fresh.txt" "$WORK/updated.txt" || true)
  chk "an update from $version gives the catalogue of a fresh install (< fresh, > updated)" "" "$differences"
done

echo "passed: $pass  failed: $fail"
[ "$fail" -eq 0 ]
