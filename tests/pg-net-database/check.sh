#!/bin/sh
# Asserts that pg_net's background worker serves the stack's own database, the one pg_cron uses.
#
# pg_net sends every request from one worker, which reads only the database named by
# pg_net.database_name, 'postgres' unless set. With the default, a net.http_post made in the
# stack's database waited in net.http_request_queue and was never sent, so a pg_cron job calling a
# webhook reported success and nothing went out.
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

pass() { echo "ok      $1"; }
fail() { echo "FAIL    $1"; failed=$((failed + 1)); }

# expect <label> <sql> <wanted>
expect() {
	got=$(as_admin "$2" 2>&1) || true
	if [ "$got" = "$3" ]; then pass "$1 ($got)"; else fail "$1 (expected [$3], got [$got])"; fi
}

expect "pg_net.database_name is the database pg_cron uses" \
	"SELECT current_setting('pg_net.database_name') = current_setting('cron.database_name')" "t"
expect "pg_net.database_name is this database" "SELECT current_setting('pg_net.database_name')" "$db"

# The worker connects a moment after the server starts.
got=""
for _ in $(seq 1 20); do
	got=$(as_admin "SELECT string_agg(datname, ',') FROM pg_stat_activity WHERE backend_type LIKE 'pg_net%'" 2>&1) || true
	[ "$got" = "$db" ] && break
	sleep 1
done
if [ "$got" = "$db" ]; then pass "the pg_net worker is connected to $db"; else fail "the pg_net worker is connected to $db (got [$got])"; fi

if [ "$failed" -ne 0 ]; then
	echo "$failed check(s) failed"
	exit 1
fi
echo "all pg_net database checks passed"
