#!/bin/sh
# Asserts that a function which its extension keeps from PUBLIC is not granted to anyone by the
# default privileges of the schema it lands in, on a new install and on a database that already
# holds the grants.
#
# Usage: check.sh <container> [database]
#   Runs against a running container of this image. Needs POSTGRES_PASSWORD in
#   the environment when the container's pg_hba asks for one over the socket.
set -eu

container=$1
db=${2:-supatype_admin}
migration=20261230120000_restricted_extension_functions.sql
failed=0

psql_in() {
	docker exec -e PGPASSWORD="${POSTGRES_PASSWORD:-}" -e PGOPTIONS="-c client_min_messages=warning" \
		-i "$container" psql -v ON_ERROR_STOP=1 -U supatype_admin -d "$db" -tAq -c "$1"
}

# expect <description> <expected> <sql returning one value>
expect() {
	got=$(psql_in "$3" 2>&1) || true
	if [ "$got" = "$2" ]; then
		echo "ok      $1"
	else
		echo "FAIL    $1 (expected [$2], got [$got])"
		failed=$((failed + 1))
	fi
}

# Every role that is not a superuser and can run a function of this name.
runners() {
	echo "SELECT coalesce(string_agg(DISTINCT r.rolname, ',' ORDER BY r.rolname), '')
	        FROM pg_roles r, pg_proc p
	       WHERE p.proname = '$1' AND NOT r.rolsuper
	         AND has_function_privilege(r.oid, p.oid, 'EXECUTE')"
}

cleanup="DROP EXTENSION IF EXISTS dblink, pg_walinspect, pgstattuple, pg_stat_statements CASCADE;
         DROP SERVER IF EXISTS cw_self CASCADE;
         DROP FOREIGN DATA WRAPPER IF EXISTS cw_wrapper CASCADE;
         DROP EXTENSION IF EXISTS postgres_fdw CASCADE;
         DROP SCHEMA IF EXISTS cw_elsewhere CASCADE;"

psql_in "$cleanup" > /dev/null
psql_in "DO \$\$ BEGIN CREATE ROLE cw_member NOLOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END \$\$;
         GRANT anon TO cw_member; GRANT CREATE ON DATABASE \"$db\" TO cw_member;
         GRANT CREATE ON SCHEMA public TO cw_member;" > /dev/null

# As a customer would: a role that is no superuser creates the extensions.
for schema in public extensions graphql_public; do
	psql_in "SET ROLE cw_member; CREATE EXTENSION dblink SCHEMA $schema;" > /dev/null
	expect "only a superuser runs dblink_connect_u in $schema" "" "$(runners dblink_connect_u)"
	psql_in "DROP EXTENSION dblink" > /dev/null
done

psql_in "SET ROLE cw_member; CREATE EXTENSION pg_walinspect SCHEMA public;
         CREATE EXTENSION pgstattuple SCHEMA public;" > /dev/null
expect "the WAL reader is for pg_read_server_files alone" pg_read_server_files \
	"$(runners pg_get_wal_block_info)"
for role in anon authenticated service_role; do
	expect "$role cannot run pgstattuple" f \
		"SELECT has_function_privilege('$role', 'public.pgstattuple(regclass)', 'EXECUTE')"
done
expect "pg_stat_scan_tables keeps pgstattuple" t \
	"SELECT has_function_privilege('pg_stat_scan_tables', 'public.pgstattuple(regclass)', 'EXECUTE')"
expect "a function that PUBLIC keeps is left as it was" t \
	"SET ROLE cw_member; CREATE EXTENSION dblink SCHEMA public;
	 SELECT has_function_privilege('anon', 'public.dblink_connect(text)', 'EXECUTE')"

# Dropping an extension with several objects in graphql_public works.
expect "dblink drops from graphql_public" "" \
	"DROP EXTENSION dblink; CREATE EXTENSION dblink SCHEMA graphql_public; DROP EXTENSION dblink"

# A database that already holds the grants, and a wrapper made before the validator was required.
psql_in "CREATE EXTENSION dblink SCHEMA public;
         GRANT EXECUTE ON FUNCTION public.dblink_connect_u(text), public.dblink_connect_u(text, text)
           TO PUBLIC, postgres, anon, authenticated, service_role;
         CREATE EXTENSION postgres_fdw SCHEMA public;
         CREATE FOREIGN DATA WRAPPER cw_wrapper HANDLER public.postgres_fdw_handler;
         CREATE SERVER cw_self FOREIGN DATA WRAPPER cw_wrapper;
         CREATE USER MAPPING FOR cw_member SERVER cw_self OPTIONS (password_required 'false');
         CREATE USER MAPPING FOR anon SERVER cw_self OPTIONS (password_required 'false', unknown_option 'x');" > /dev/null
docker exec -e PGPASSWORD="${POSTGRES_PASSWORD:-}" -e POSTGRES_PASSWORD="${POSTGRES_PASSWORD:-}" \
	-e POSTGRES_DB="$db" "$container" supatype migrate replay "$migration" > /dev/null 2>&1 || {
	echo "FAIL    the migration does not replay"
	failed=$((failed + 1))
}
expect "the migration closes dblink_connect_u" "" "$(runners dblink_connect_u)"
expect "the migration gives the wrapper its validator" postgres_fdw_validator \
	"SELECT fdwvalidator::regproc::text FROM pg_foreign_data_wrapper WHERE fdwname = 'cw_wrapper'"
expect "the migration takes password_required off the mapping" t \
	"SELECT coalesce(umoptions::text, '') NOT LIKE '%password_required%' FROM pg_user_mappings
	  WHERE srvname = 'cw_self' AND usename = 'cw_member'"
expect "a mapping that the validator refuses is dropped" 0 \
	"SELECT count(*) FROM pg_user_mappings WHERE srvname = 'cw_self' AND usename = 'anon'"
expect "the trigger's helper is in a schema of its owner" t \
	"SELECT bool_and(n.nspowner = p.proowner) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
	  WHERE p.proname = 'revoke_restricted_extension_functions'"

expect "no API role runs Studio's building blocks" "" \
	"$(runners supatype_studio_write_policy_body | tr ',' '\n' | grep -Ex 'anon|authenticated|service_role|postgres' || true)"

psql_in "$cleanup
         REVOKE CREATE ON DATABASE \"$db\" FROM cw_member; REVOKE CREATE ON SCHEMA public FROM cw_member;
         DROP ROLE cw_member;" > /dev/null

if [ "$failed" -ne 0 ]; then
	echo "$failed check(s) failed"
	exit 1
fi
echo "all extension function grant checks passed"
