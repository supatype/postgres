#!/bin/sh
# Asserts that the server stops while pg_topics waits for a standby that is not answering.
#
# A stamper commits a durable topic's offsets with synchronous_commit on, so with a synchronous
# standby configured its commit waits for that standby. When the standby is gone, nothing but a stop
# request can end the wait. A stamper that does not hear the request holds the whole shutdown: on a
# failover the old primary then stays in "shutting down" and never comes back as the standby.
#
# What it proves, on the image as built, with a synchronous standby that never connects:
#   - A stamper is waiting for the standby (the case under test is really reached).
#   - A fast shutdown still completes, and is clean: no crash recovery on the next start.
#   - After the restart every event is there with a gap free offset, and new events are stamped.
#
# Usage: check.sh <image> [container-name-prefix]
#   Starts and removes its own container, named <prefix>. Publishes no port on the host.
set -eu

image=$1
name=${2:-pgtopics-shutdown}
db=topicsdb
failed=0
# Seconds a fast shutdown may take. It needs about one, and a stamper that blocks it never ends.
stop_limit=60

cleanup() { docker rm -f -v "$name" > /dev/null 2>&1 || true; }
trap cleanup EXIT
cleanup

ok() { echo "ok      $1"; }
fail() { echo "FAIL    $1"; failed=$((failed + 1)); }

# expect <label> <got> <wanted>
expect() {
	if [ "$2" = "$3" ]; then ok "$1 ($2)"; else fail "$1 (expected [$3], got [$2])"; fi
}

sql() {
	docker exec -e PGPASSWORD=testpassword -i "$name" \
		psql -v ON_ERROR_STOP=1 -U supatype_admin -d "$db" -tAq -c "$1"
}

# Over TCP: the temporary server used for initialisation listens on the socket alone.
wait_ready() {
	for _ in $(seq 1 90); do
		docker exec "$name" pg_isready -h 127.0.0.1 -U supatype_admin -d postgres -q 2> /dev/null && return 0
		sleep 2
	done
	return 1
}

# wait_sql <wanted> <query>: until the query returns that, or 30 seconds pass.
wait_sql() {
	for _ in $(seq 1 30); do
		[ "$(sql "$2" 2> /dev/null)" = "$1" ] && return 0
		sleep 1
	done
	return 1
}

waiting="SELECT count(*) FROM pg_stat_activity WHERE wait_event = 'SyncRep' AND backend_type"
offsets="SELECT coalesce(string_agg(log_offset::text, ',' ORDER BY log_offset), '') FROM public.stop_q"

docker run -d --name "$name" \
	-e POSTGRES_PASSWORD=testpassword -e POSTGRES_DB="$db" "$image" > /dev/null
if wait_ready; then ok "server accepts TCP"; else fail "server never accepted TCP"; fi

sql "CREATE EXTENSION IF NOT EXISTS pg_topics" > /dev/null
sql "SELECT topic.create_topic('public.stop_q', band_count => 1)" > /dev/null
sql "ALTER SYSTEM SET synchronous_standby_names = 'gone'"
sql "SELECT pg_reload_conf()" > /dev/null

# The publish waits for the standby too. Cancelling that wait leaves the event committed here.
sql "SELECT topic.publish('public.stop_q', '{\"n\": 1}')" > /dev/null 2>&1 &
wait_sql 1 "$waiting = 'client backend'" || fail "the publish never waited for the standby"
sql "SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE wait_event = 'SyncRep' AND backend_type = 'client backend'" > /dev/null
wait_sql 1 "$waiting LIKE 'pg_topics %'" || true
expect "a stamper waits for the missing standby" "$(sql "$waiting LIKE 'pg_topics %'")" 1

# SIGINT is PostgreSQL's fast shutdown.
docker kill -s INT "$name" > /dev/null
code=$(timeout "$stop_limit" docker wait "$name" || echo "still running after ${stop_limit} s")
expect "a fast shutdown completes" "$code" 0

if [ "$code" = 0 ]; then
	docker start "$name" > /dev/null
	if wait_ready; then ok "server accepts TCP again"; else fail "server never came back"; fi
	recovered=$(docker logs "$name" 2>&1 | grep -c 'not properly shut down' || true)
	expect "the shutdown was clean" "$recovered" 0
	sql "ALTER SYSTEM RESET synchronous_standby_names"
	sql "SELECT pg_reload_conf()" > /dev/null
	sql "SELECT topic.publish('public.stop_q', '{\"n\": 2}')" > /dev/null
	wait_sql "0,1" "$offsets" || true
	expect "both events are stamped, with no gap" "$(sql "$offsets")" "0,1"
fi

if [ "$failed" -ne 0 ]; then
	echo "$failed check(s) failed"
	docker logs "$name" 2>&1 | tail -20
	exit 1
fi
echo "all pg_topics shutdown checks passed"
