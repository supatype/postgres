#!/bin/sh
# Asserts that the migrations bring an older pg_net to the version the image ships: requests are
# sent again, the ones that waited go out too, and the grants on net's objects stay as they were.
#
# Usage: check.sh <container> [database]
#   The database must be the one pg_net's worker serves (pg_net.database_name). Drops and creates
#   pg_net there. Needs POSTGRES_PASSWORD in the environment when the container's pg_hba asks for one
#   over the socket. PG_NET_OLD_SQL names a local copy of pg_net's v0.14.0 sql/pg_net.sql; without it
#   the check downloads that file.
set -eu

container=$1
db=${2:-supatype_admin}
migrations="20261230120200_pg_net_update.sql 20261230120300_pg_net_wake.sql"
old=0.14.0
failed=0

psql_in() {
	docker exec -e PGPASSWORD="${POSTGRES_PASSWORD:-}" -e PGOPTIONS="-c client_min_messages=warning" \
		-i "$container" psql -v ON_ERROR_STOP=1 -U supatype_admin -d "$db" -tAq -c "$1"
}

# expect <description> <expected> <got>
expect() {
	if [ "$2" = "$3" ]; then
		echo "ok      $1"
	else
		echo "FAIL    $1 (expected [$2], got [$3])"
		failed=$((failed + 1))
	fi
}

replay() {
	docker exec -e PGPASSWORD="${POSTGRES_PASSWORD:-}" -e POSTGRES_PASSWORD="${POSTGRES_PASSWORD:-}" \
		-e POSTGRES_DB="$db" "$container" supatype migrate replay $migrations > /dev/null 2>&1 &&
		echo done || echo failed
}

# Every privilege on every object of net, one per line.
grants() {
	psql_in "SELECT o.name, a.grantee::regrole, a.privilege_type, a.is_grantable FROM (
	           SELECT nspname::text AS name, nspacl AS acl, nspowner AS owner, 'n'::\"char\" AS kind
	             FROM pg_namespace WHERE nspname = 'net'
	           UNION ALL SELECT oid::regclass::text, relacl, relowner, CASE relkind WHEN 'S' THEN 's' ELSE 'r' END::\"char\"
	             FROM pg_class WHERE relnamespace = 'net'::regnamespace AND relkind IN ('r', 'S')
	           UNION ALL SELECT proname, proacl, proowner, 'f'
	             FROM pg_proc WHERE pronamespace = 'net'::regnamespace AND proname NOT IN ('wake', 'wait_until_running')
	         ) o, aclexplode(coalesce(o.acl, acldefault(o.kind, o.owner))) a ORDER BY 1, 2, 3, 4"
}

waiting() { psql_in "SELECT count(*) FROM net.http_request_queue"; }

# wait_sent: until the queue is empty, or 20 seconds pass. Prints what is left.
wait_sent() {
	for _ in $(seq 1 20); do
		[ "$(waiting)" = 0 ] && break
		sleep 1
	done
	waiting
}

post() { psql_in "SELECT count(net.http_post('http://127.0.0.1:9/')) FROM generate_series(1, $1)" > /dev/null; }
version() { psql_in "SELECT extversion FROM pg_extension WHERE extname = 'pg_net'"; }

install_old() {
	psql_in "DROP EXTENSION IF EXISTS pg_net CASCADE; CREATE EXTENSION pg_net VERSION '$old'" > /dev/null
	# The worker looks at a new queue once, and then sleeps until something wakes it.
	sleep 3
}

script=$(mktemp)
trap 'rm -f "$script"' EXIT
if [ -n "${PG_NET_OLD_SQL:-}" ]; then
	cp "$PG_NET_OLD_SQL" "$script"
else
	curl -fsSL --retry 3 "https://raw.githubusercontent.com/supabase/pg_net/v$old/sql/pg_net.sql" -o "$script"
fi
docker exec -i "$container" sh -c "cat > \"\$(pg_config --sharedir 2>/dev/null || ls -d /usr/share/postgresql/[0-9]*)/extension/pg_net--$old.sql\"" < "$script"
shipped=$(psql_in "SELECT default_version FROM pg_available_extensions WHERE name = 'pg_net'")

install_old
expect "the database starts at $old" "$old" "$(version)"
psql_in "REVOKE EXECUTE ON FUNCTION net.http_delete FROM PUBLIC;
         GRANT EXECUTE ON FUNCTION net.http_delete TO anon;
         GRANT EXECUTE ON FUNCTION net.http_delete TO service_role WITH GRANT OPTION;
         REVOKE EXECUTE ON FUNCTION net.http_get FROM PUBLIC" > /dev/null
before=$(grants)
post 1
sleep 3
post 3
sleep 3
expect "requests wait at $old" yes "$([ "$(waiting)" -gt 0 ] && echo yes || echo no)"

expect "the migrations apply" done "$(replay)"
expect "pg_net is at the version the image ships" "$shipped" "$(version)"
expect "the requests that waited are sent" 0 "$(wait_sent)"
expect "each of them has a response" 4 "$(sleep 2; psql_in 'SELECT count(*) FROM net._http_response')"
post 2
expect "a new request is sent" 0 "$(wait_sent)"
expect "the grants on net are unchanged" "$before" "$(grants)"
expect "the migrations apply again" "done $shipped" "$(replay) $(version)"

# A view on net.http_delete stops the update. The migrations still apply, and pg_net stays usable.
install_old
psql_in "CREATE VIEW public.pg_net_update_probe AS SELECT net.http_delete('http://127.0.0.1:9/') WHERE false" > /dev/null
expect "an update that cannot run leaves pg_net as it was" "done $old" "$(replay) $(version)"
psql_in "DROP VIEW public.pg_net_update_probe" > /dev/null
expect "and runs once nothing is in its way" "done $shipped" "$(replay) $(version)"

psql_in "DROP EXTENSION pg_net" > /dev/null
expect "a database without pg_net is left alone" "done " "$(replay) $(version)"

if [ "$failed" -ne 0 ]; then
	echo "$failed check(s) failed"
	exit 1
fi
echo "all pg_net update checks passed"
