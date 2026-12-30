#!/bin/sh
# Asserts that only their owner can add triggers to the tables that pg_net's and pg_cron's workers
# write, on a new install and on a database that already holds the grants, and that the other
# privileges on those tables stay.
#
# Usage: check.sh <container> [database]
#   Runs against a running container of this image, in the database pg_cron schedules from. Creates
#   and drops pg_net when the database does not have it. Needs POSTGRES_PASSWORD in the environment
#   when the container's pg_hba asks for one over the socket.
set -eu

container=$1
db=${2:-supatype_admin}
migration=20261230120400_extension_table_triggers.sql
tables="'net.http_request_queue', 'net._http_response', 'cron.job_run_details'"
failed=0

psql_in() {
	docker exec -e PGPASSWORD="${POSTGRES_PASSWORD:-}" -e PGOPTIONS="-c client_min_messages=warning" \
		-i "$container" psql -v ON_ERROR_STOP=1 -U supatype_admin -d "$db" -tAq -c "$1"
}

# check <description> <expected> <actual>
check() {
	if [ "$3" = "$2" ]; then
		echo "ok      $1"
	else
		echo "FAIL    $1 (expected [$2], got [$3])"
		failed=$((failed + 1))
	fi
}

# expect <description> <expected> <sql returning one value>
expect() {
	got=$(psql_in "$3" 2>&1) || true
	check "$1" "$2" "$got"
}

# holders <privilege>: every table with a role that is not a superuser and has it.
holders() {
	echo "SELECT coalesce(string_agg(DISTINCT t || ':' || r.rolname, ',' ORDER BY t || ':' || r.rolname), '')
	        FROM pg_roles r, unnest(ARRAY[$tables]) t
	       WHERE NOT r.rolsuper AND has_table_privilege(r.oid, t, '$1')"
}

had_net=$(psql_in "SELECT count(*) FROM pg_extension WHERE extname = 'pg_net'")
[ "$had_net" = 1 ] || psql_in "CREATE EXTENSION pg_net" > /dev/null

expect "no role adds triggers on a new install" "" "$(holders TRIGGER)"

psql_in "GRANT ALL ON net.http_request_queue, net._http_response TO PUBLIC;
         GRANT ALL ON cron.job_run_details TO postgres WITH GRANT OPTION" > /dev/null
rows=$(psql_in "$(holders 'SELECT, INSERT, UPDATE, DELETE')")
# Triggers that a non-superuser role added while it held TRIGGER, and one that the table owner
# added. The migration reports and drops the first three and leaves the owner's alone.
psql_in "CREATE FUNCTION public.fixb_customer_trigger() RETURNS trigger LANGUAGE plpgsql AS \$\$
         BEGIN RETURN NEW; END \$\$;
         ALTER FUNCTION public.fixb_customer_trigger() OWNER TO postgres;
         CREATE FUNCTION public.fixb_owner_trigger() RETURNS trigger LANGUAGE plpgsql AS \$\$
         BEGIN RETURN NEW; END \$\$;
         SET ROLE postgres;
         CREATE TRIGGER fixb_request BEFORE INSERT ON net.http_request_queue
           FOR EACH ROW EXECUTE FUNCTION public.fixb_customer_trigger();
         CREATE TRIGGER fixb_response BEFORE INSERT ON net._http_response
           FOR EACH ROW EXECUTE FUNCTION public.fixb_customer_trigger();
         CREATE TRIGGER fixb_details BEFORE INSERT ON cron.job_run_details
           FOR EACH ROW EXECUTE FUNCTION public.fixb_customer_trigger();
         RESET ROLE;
         CREATE TRIGGER fixb_owner BEFORE INSERT ON net.http_request_queue
           FOR EACH ROW EXECUTE FUNCTION public.fixb_owner_trigger()" > /dev/null
replay_out=$(docker exec -e PGPASSWORD="${POSTGRES_PASSWORD:-}" -e POSTGRES_PASSWORD="${POSTGRES_PASSWORD:-}" \
	-e POSTGRES_DB="$db" "$container" supatype migrate replay "$migration" 2>&1) || {
	echo "FAIL    the migration does not replay"
	failed=$((failed + 1))
}
# warned <trigger> <table>
warned() {
	printf '%s\n' "$replay_out" | grep -Fq "dropping trigger $1 on $2" && echo yes || echo no
}
check "the existing trigger on net.http_request_queue is reported" yes "$(warned fixb_request net.http_request_queue)"
check "the existing trigger on net._http_response is reported" yes "$(warned fixb_response net._http_response)"
check "the existing trigger on cron.job_run_details is reported" yes "$(warned fixb_details cron.job_run_details)"
check "the owner's trigger is not reported" "" \
	"$(printf '%s\n' "$replay_out" | grep -F 'fixb_owner' || true)"
expect "only the owner's trigger is left on the tables" "net.http_request_queue:fixb_owner" \
	"SELECT coalesce(string_agg(tgrelid::regclass || ':' || tgname, ',' ORDER BY tgrelid::regclass::text), '')
	   FROM pg_trigger WHERE NOT tgisinternal
	     AND tgrelid IN ('net.http_request_queue'::regclass, 'net._http_response'::regclass,
	                     'cron.job_run_details'::regclass)"
replay_again=$(docker exec -e PGPASSWORD="${POSTGRES_PASSWORD:-}" -e POSTGRES_PASSWORD="${POSTGRES_PASSWORD:-}" \
	-e POSTGRES_DB="$db" "$container" supatype migrate replay "$migration" 2>&1) || {
	echo "FAIL    the migration does not apply again"
	failed=$((failed + 1))
}
check "a second replay drops nothing" "" \
	"$(printf '%s\n' "$replay_again" | grep -F 'dropping trigger' || true)"
expect "no role adds triggers after the migration" "" "$(holders TRIGGER)"
expect "the roles keep their access to the rows" "$rows" "$(holders 'SELECT, INSERT, UPDATE, DELETE')"
expect "anon can still queue a request" 1 "SET ROLE anon; SELECT count(net.http_get('http://127.0.0.1:9/'))"

psql_in "DROP FUNCTION IF EXISTS public.fixb_owner_trigger(), public.fixb_customer_trigger() CASCADE" > /dev/null
[ "$had_net" = 1 ] || psql_in "DROP EXTENSION pg_net" > /dev/null

if [ "$failed" -ne 0 ]; then
	echo "$failed check(s) failed"
	exit 1
fi
echo "all extension table trigger checks passed"
