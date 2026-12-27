#!/bin/bash
# An install of 0.1.4 updated to the default version has the same catalogue as a fresh install.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
source "$HERE/lib.sh"
new_cluster

# The last commit that ships 0.1.4 (tag v20.5.2). Set OLD_SRC to a copy of extensions/pg_topics at
# that commit where git cannot read the history.
OLD_REF=a40a8edd54
old=${OLD_SRC:-}
if [ -z "$old" ]; then
  mkdir "$WORK/old"
  # Run from the top of the repository: inside a subdirectory, git archive keeps only the paths
  # under that subdirectory, and the tree of extensions/pg_topics has none, so the archive is empty.
  top=$(git -C "$HERE/.." rev-parse --show-toplevel)
  git -C "$top" archive "$OLD_REF:extensions/pg_topics" | tar -x -C "$WORK/old"
  old="$WORK/old"
fi
if [ ! -d "$old/extension" ]; then
  echo "FAIL  no 0.1.4 sources at $old/extension" >&2
  exit 1
fi
# Adds the 0.1.4 install script, and then puts the current library back.
(cd "$old/extension" && CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$HERE/../extension/target}-014" \
  cargo pgrx install --pg-config "$PG_CONFIG" >/dev/null)
(cd "$HERE/../extension" && cargo pgrx install --pg-config "$PG_CONFIG" >/dev/null)

sql() {
  "$PGBIN/psql" -h /tmp -p "$PORT" -U postgres -d "$1" -v ON_ERROR_STOP=1 -qtAc "$2"
}

# The grant that the update must carry over to the functions it makes again.
grants() {
  sql "$1" "GRANT EXECUTE ON FUNCTION topic.health() TO monitor_role;
            REVOKE EXECUTE ON FUNCTION topic.publish FROM PUBLIC;
            GRANT EXECUTE ON FUNCTION topic.publish TO monitor_role WITH GRANT OPTION"
}

sql postgres "CREATE ROLE monitor_role"
sql postgres "CREATE DATABASE fresh"
sql postgres "CREATE DATABASE upgraded"
sql fresh "CREATE EXTENSION pg_topics"
grants fresh
sql upgraded "CREATE EXTENSION pg_topics VERSION '0.1.4'"
grants upgraded
sql upgraded "ALTER EXTENSION pg_topics UPDATE"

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
catalogue upgraded >"$WORK/upgraded.txt"
chk "the dump holds the catalogue" yes "$([ "$(wc -l <"$WORK/fresh.txt")" -gt 1000 ] && echo yes || echo no)"
differences=$(diff "$WORK/fresh.txt" "$WORK/upgraded.txt" || true)
chk "an update from 0.1.4 gives the catalogue of a fresh install (< fresh, > updated)" "" "$differences"

echo "passed: $pass  failed: $fail"
[ "$fail" -eq 0 ]
