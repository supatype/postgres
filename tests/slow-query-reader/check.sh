#!/bin/sh
# Asserts that Studio's slow query log reads other logins' statement text through the narrow
# SECURITY DEFINER reader, and only for the application logins.
#
# Usage: check.sh <container> [database]
#   Runs against a running container of this image. Needs POSTGRES_PASSWORD in the environment
#   when the container's pg_hba asks for one over the socket. The editor logs in over 127.0.0.1,
#   which asks for a password, so the check gives supatype_sql_editor a throwaway one first.
set -eu

container=$1
db=${2:-supatype_admin}
failed=0
fn="public.supatype_slow_query_statements(double precision, integer)"

as_admin() {
	docker exec -e PGPASSWORD="${POSTGRES_PASSWORD:-}" -e PGOPTIONS="-c client_min_messages=warning" \
		-i "$container" psql -v ON_ERROR_STOP=1 -U supatype_admin -d "$db" -tAq -c "$1"
}

as_role() {
	docker exec -e PGPASSWORD="${POSTGRES_PASSWORD:-}" -e PGOPTIONS="-c client_min_messages=warning" \
		-i "$container" psql -v ON_ERROR_STOP=1 -U supatype_admin -d "$db" -tAq \
		-c "SET ROLE $1" -c "$2"
}

login_pw="check-$$-$(date +%s)"
as_admin "ALTER ROLE supatype_sql_editor PASSWORD '$login_pw'" > /dev/null

as_editor() {
	docker exec -e PGPASSWORD="$login_pw" -e PGOPTIONS="-c client_min_messages=warning" \
		-i "$container" psql -v ON_ERROR_STOP=1 -h 127.0.0.1 -U supatype_sql_editor -d "$db" -tAq -c "$1"
}

pass() { echo "ok      $1"; }
fail() { echo "FAIL    $1"; failed=$((failed + 1)); }

expect() {
	got=$(as_admin "$2" 2>&1) || true
	if [ "$got" = "$3" ]; then pass "$1"; else fail "$1 (expected [$3], got [$got])"; fi
}

# --- Role, function and grants ---
expect "the reader is a plain non-login role with default inheritance" \
	"SELECT rolcanlogin || ',' || rolsuper || ',' || rolcreatedb || ',' || rolcreaterole || ',' || rolinherit FROM pg_roles WHERE rolname = 'supatype_slow_query_reader'" \
	"false,false,false,false,true"
expect "the reader is a member of pg_read_all_stats" \
	"SELECT pg_has_role('supatype_slow_query_reader', 'pg_read_all_stats', 'USAGE')" t
expect "the function is owned by the reader, runs as definer and pins search_path" \
	"SELECT pg_get_userbyid(proowner) || ',' || prosecdef || ',' || array_to_string(proconfig, ',') FROM pg_proc WHERE oid = to_regprocedure('$fn')" \
	"supatype_slow_query_reader,true,search_path=pg_catalog, pg_temp"
expect "only the SQL editor may execute the function" \
	"SELECT has_function_privilege('supatype_sql_editor', to_regprocedure('$fn'), 'EXECUTE')
	    || ',' || has_function_privilege('anon', to_regprocedure('$fn'), 'EXECUTE')
	    || ',' || has_function_privilege('authenticated', to_regprocedure('$fn'), 'EXECUTE')
	    || ',' || has_function_privilege('service_role', to_regprocedure('$fn'), 'EXECUTE')
	    || ',' || has_function_privilege('postgres', to_regprocedure('$fn'), 'EXECUTE')
	    || ',' || EXISTS (SELECT 1 FROM aclexplode((SELECT proacl FROM pg_proc WHERE oid = to_regprocedure('$fn'))) a
	                       WHERE a.grantee = 0 AND a.privilege_type = 'EXECUTE')
	  FROM pg_proc WHERE oid = to_regprocedure('$fn')" "true,false,false,false,false,false"

# --- Statement text for each kind of login ---
tables="anon authenticated service_role owner role privileged editor admin"
for tag in $tables; do
	as_admin "DROP TABLE IF EXISTS public.slow_reader_probe_$tag;
	          CREATE TABLE public.slow_reader_probe_$tag (id int);
	          GRANT SELECT ON public.slow_reader_probe_$tag TO PUBLIC;" > /dev/null
done
as_admin "DROP ROLE IF EXISTS slow_reader_probe_role; CREATE ROLE slow_reader_probe_role" > /dev/null

as_role anon "SELECT count(*) FROM public.slow_reader_probe_anon" > /dev/null
as_role authenticated "SELECT count(*) FROM public.slow_reader_probe_authenticated" > /dev/null
as_role service_role "SELECT count(*) FROM public.slow_reader_probe_service_role" > /dev/null
as_role supatype_owner "SELECT count(*) FROM public.slow_reader_probe_owner" > /dev/null
as_role slow_reader_probe_role "SELECT count(*) FROM public.slow_reader_probe_role" > /dev/null
as_role supatype_privileged_role "SELECT count(*) FROM public.slow_reader_probe_privileged" > /dev/null
as_role supatype_sql_editor "SELECT count(*) FROM public.slow_reader_probe_editor" > /dev/null
as_role supatype_admin "SELECT count(*) FROM public.slow_reader_probe_admin" > /dev/null

seen=$(as_editor "SELECT string_agg(query, ' ') FROM public.supatype_slow_query_statements(0, 500) WHERE query LIKE '%slow_reader_probe_%'")
for tag in anon authenticated service_role owner role; do
	case "$seen" in
		*"slow_reader_probe_$tag"*) pass "the log includes the $tag login's statement" ;;
		*) fail "the log includes the $tag login's statement (got [$seen])" ;;
	esac
done
for tag in privileged editor admin; do
	case "$seen" in
		*"slow_reader_probe_$tag"*) fail "the log leaves out the $tag login's statement" ;;
		*) pass "the log leaves out the $tag login's statement" ;;
	esac
done

# --- Clamping, filtering and absent extension ---
got=$(as_editor "SELECT count(*) FROM public.supatype_slow_query_statements(0, 0)")
if [ "$got" = 1 ]; then pass "the limit is clamped to at least one row"; else fail "the limit is clamped to at least one row (got [$got])"; fi
got=$(as_editor "SELECT count(*) FROM public.supatype_slow_query_statements(-10, 9000) WHERE query LIKE '%slow_reader_probe_%'")
if [ "$got" -ge 5 ] 2>/dev/null; then pass "a negative duration is clamped and a large limit is capped"; else fail "a negative duration is clamped and a large limit is capped (got [$got])"; fi
got=$(as_editor "SELECT count(*) FROM public.supatype_slow_query_statements(1000000000, 500) WHERE query LIKE '%slow_reader_probe_%'")
if [ "$got" = 0 ]; then pass "the duration threshold filters statements"; else fail "the duration threshold filters statements (got [$got])"; fi

got=$(as_role anon "SELECT count(*) FROM public.supatype_slow_query_statements(0, 1)" 2>&1) && rc=0 || rc=$?
case "$got" in
	*"permission denied"*) [ "$rc" -ne 0 ] && pass "another role cannot call the function" || fail "another role cannot call the function" ;;
	*) fail "another role cannot call the function (got [$got])" ;;
esac

got=$(as_admin "BEGIN; DROP EXTENSION pg_stat_statements; SET LOCAL ROLE supatype_sql_editor;
                SELECT count(*) FROM public.supatype_slow_query_statements(0, 500); ROLLBACK;")
if [ "$got" = 0 ]; then pass "the function returns no rows without the extension"; else fail "the function returns no rows without the extension (got [$got])"; fi

# Leave the probe objects out of the database.
as_admin "DROP TABLE IF EXISTS public.slow_reader_probe_anon, public.slow_reader_probe_authenticated,
  public.slow_reader_probe_service_role, public.slow_reader_probe_owner, public.slow_reader_probe_role,
  public.slow_reader_probe_privileged, public.slow_reader_probe_editor, public.slow_reader_probe_admin;
  DROP ROLE IF EXISTS slow_reader_probe_role;" > /dev/null

if [ "$failed" -ne 0 ]; then
	echo "$failed check(s) failed"
	exit 1
fi
echo "all slow query reader checks passed"
