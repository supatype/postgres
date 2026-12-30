#!/bin/sh
# Asserts that every function of the image that runs with more rights than its caller searches
# temporary objects last, and that the event triggers still work with that search_path.
#
# See migrations/db/migrations/20261227230000_function_search_path_temp_last.sql. The members of an
# extension are left out: their search_path belongs to the extension.
#
# Usage: check.sh <container> [database]
#   Runs against a running container of this image. Needs POSTGRES_PASSWORD in the environment
#   when the container's pg_hba asks for one over the socket.
set -eu

container=$1
db=${2:-supatype_admin}
failed=0

as_admin() {
	docker exec -e PGPASSWORD="${POSTGRES_PASSWORD:-}" -e PGOPTIONS="-c client_min_messages=warning" \
		-i "$container" psql -v ON_ERROR_STOP=1 -U supatype_admin -d "$db" -tAq -c "$1"
}

# expect <label> <sql run as admin> <wanted>
expect() {
	got=$(as_admin "$2" 2>&1) || true
	if [ "$got" = "$3" ]; then
		echo "ok      $1"
	else
		echo "FAIL    $1 (expected [$3], got [$got])"
		failed=$((failed + 1))
	fi
}

image_functions="FROM pg_proc p
	WHERE (p.prosecdef OR p.prorettype = 'event_trigger'::regtype)
	  AND p.pronamespace <> 'pg_catalog'::regnamespace
	  AND NOT EXISTS (SELECT FROM pg_depend d WHERE d.classid = 'pg_proc'::regclass AND d.objid = p.oid
	                    AND d.deptype = 'e')"

expect "the check sees the functions of the image" \
	"SELECT count(*) >= 10 $image_functions" "t"
expect "each definer or event trigger function searches temporary objects last" \
	"SELECT string_agg(p.oid::regprocedure::text, ', ' ORDER BY p.oid::regprocedure::text) $image_functions
	   AND NOT EXISTS (SELECT FROM unnest(p.proconfig) c WHERE c LIKE 'search\_path=%, pg_temp')" ""

# That list leaves out what an extension owns. pg_graphql 1.5.9 made this one without a path.
expect "pg_graphql: its event trigger function has a fixed path" \
	"SELECT 'search_path=pg_catalog, pg_temp' = ANY (proconfig) FROM pg_proc
	  WHERE oid = to_regprocedure('graphql.increment_schema_version()')" "t"

# The event triggers, with the path they have now. Each block takes back what it made.
expect "pg_graphql: the wrapper calls it, and is a placeholder while it is dropped" \
	"BEGIN; DROP EXTENSION pg_graphql;
	 SELECT graphql_public.graphql(query := '{ __typename }') ->> 'errors' LIKE '%not enabled%';
	 CREATE EXTENSION pg_graphql;
	 SELECT graphql_public.graphql(query := '{ __typename }') -> 'data' ->> '__typename'; ROLLBACK" "t
Query"
expect "pg_net: creating it lets the API roles use its schema" \
	"BEGIN; DROP EXTENSION IF EXISTS pg_net; CREATE EXTENSION pg_net;
	 SELECT has_schema_privilege('anon', 'net', 'USAGE'); ROLLBACK" "t"
expect "pg_cron: creating it lets postgres read the jobs, and not write them" \
	"BEGIN; DROP EXTENSION IF EXISTS pg_cron; CREATE EXTENSION pg_cron;
	 SELECT has_table_privilege('postgres', 'cron.job', 'SELECT') || ',' || has_table_privilege('postgres', 'cron.job', 'INSERT');
	 ROLLBACK" "true,false"

echo "failed: $failed"
[ "$failed" -eq 0 ]
