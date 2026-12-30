#!/bin/sh
# Asserts pg_guard is preloaded cluster-wide, including in background workers.
#
# pg_guard has to be in shared_preload_libraries, not session_preload_libraries: session
# preload runs only for client backends, so background workers such as pg_cron jobs and
# event triggers they fire would run without pg_guard's hooks. The shared list is also
# PGC_POSTMASTER and cannot be replaced per role or per database.
#
# Usage: check.sh <container> [database]
#   Runs against a running container of this image. Needs POSTGRES_PASSWORD in the
#   environment when the container's pg_hba asks for one over the socket.
set -eu

container=$1
db=${2:-supatype_admin}
failed=0
table="public.ci_pg_guard_worker_probe_$$"
job="ci_pg_guard_worker_probe_$$"

as_admin() {
	docker exec -e PGPASSWORD="${POSTGRES_PASSWORD:-}" -e PGOPTIONS="-c client_min_messages=warning" \
		-i "$container" psql -v ON_ERROR_STOP=1 -U supatype_admin -d "$db" -tAq -c "$1"
}

cleanup() {
	as_admin "SELECT cron.unschedule('$job')" > /dev/null 2>&1 || true
	as_admin "DROP TABLE IF EXISTS $table" > /dev/null 2>&1 || true
}
trap cleanup EXIT

pass() { echo "ok      $1"; }
fail() { echo "FAIL    $1"; failed=$((failed + 1)); }

# expect <label> <sql> <wanted>
expect() {
	got=$(as_admin "$2" 2>&1) || true
	if [ "$got" = "$3" ]; then pass "$1 ($got)"; else fail "$1 (expected [$3], got [$got])"; fi
}

expect "pg_guard is in shared_preload_libraries once" \
	"SELECT count(*) FROM regexp_split_to_table(current_setting('shared_preload_libraries'), ',\s*') l WHERE l = 'pg_guard'" 1
expect "pg_guard loads before supatype_mask" \
	"SELECT array_position(regexp_split_to_array(current_setting('shared_preload_libraries'), ',\s*'), 'pg_guard')
	      < array_position(regexp_split_to_array(current_setting('shared_preload_libraries'), ',\s*'), 'supatype_mask')" t
expect "session_preload_libraries does not name pg_guard" \
	"SELECT position('pg_guard' in current_setting('session_preload_libraries')) = 0" t
expect "no role sets pg_guard in session_preload_libraries" \
	"SELECT NOT EXISTS (SELECT 1 FROM pg_roles WHERE array_to_string(rolconfig, ',') LIKE '%pg_guard%')" t
expect "authenticator keeps safeupdate in session_preload_libraries" \
	"SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'authenticator'
	                  AND array_to_string(rolconfig, ',') LIKE '%safeupdate%')" t

doctor() {
	docker exec -e PGPASSWORD="${POSTGRES_PASSWORD:-}" -e POSTGRES_DB="$db" \
		"$container" supatype migrate doctor
}
out=$(doctor 2>&1) || true
case "$out" in
	*"OK       authenticator keeps safeupdate and pg_guard is not set per role"*) pass "doctor reports the per-role pg_guard cleanup" ;;
	*) fail "doctor reports the per-role pg_guard cleanup" ;;
esac

# A pg_cron background worker is forked from the postmaster, not from a client backend.
# current_setting on a pg_guard GUC only succeeds in it when pg_guard was loaded by the
# postmaster through shared_preload_libraries.
as_admin "DROP TABLE IF EXISTS $table;
          CREATE TABLE $table (probe text);
          SELECT cron.schedule('$job', '* * * * *',
            'INSERT INTO $table SELECT current_setting(''pg_guard.log_skipped_evtrigs'')');" > /dev/null

got=""
for _ in $(seq 1 75); do
	got=$(as_admin "SELECT probe FROM $table LIMIT 1" 2>/dev/null) || got=""
	[ "$got" = "off" ] && break
	sleep 1
done
if [ "$got" = "off" ]; then
	pass "pg_guard is loaded in a pg_cron background worker"
else
	detail=$(as_admin "SELECT coalesce(max(return_message), '')
	                     FROM cron.job_run_details
	                    WHERE jobid = (SELECT jobid FROM cron.job WHERE jobname = '$job')" 2>/dev/null || true)
	fail "pg_guard is loaded in a pg_cron background worker (got [$got], job said [$detail])"
fi

if [ "$failed" -ne 0 ]; then
	echo "$failed check(s) failed"
	exit 1
fi
echo "all pg_guard preload checks passed"
