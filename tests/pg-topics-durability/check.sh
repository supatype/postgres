#!/bin/sh
# Asserts that pg_topics is loaded and working in the image, and that a durable topic survives a
# restart and a crash.
#
# What it proves, on the image as built:
#   - pg_topics is in shared_preload_libraries and its workers start for POSTGRES_DB, with no
#     setting from the operator. Without the library CREATE EXTENSION fails outright.
#   - The Kafka listener is not listening on any address.
#   - Events published with one key keep their order, get gap free offsets from the stamper, and
#     all survive a container restart together with a group offset committed with generation -1.
#   - The stamper still works after the restart: a new event is stamped with the next offset.
#   - The same holds after a kill -9 (docker kill), the crash case a durable topic is for.
#
# Usage: check.sh <image> [container-name-prefix]
#   Starts and removes its own container, named <prefix>. Publishes no port on the host.
set -eu

image=$1
name=${2:-pgtopics-check}
db=topicsdb
failed=0
bands=2
key=customer-42
first=20
second=5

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

# Over TCP: the temporary server used for initialisation listens on the socket alone, so a TCP
# answer means the real postmaster, the one whose workers stamp, is up.
wait_ready() {
	for _ in $(seq 1 90); do
		docker exec "$name" pg_isready -h 127.0.0.1 -U supatype_admin -d postgres -q 2> /dev/null && return 0
		sleep 2
	done
	return 1
}

# wait_stamped <rows>: until the band holds that many stamped records, or 60 seconds pass.
wait_stamped() {
	for _ in $(seq 1 60); do
		[ "$(sql "SELECT count(*) FROM topic.fetch('public.ci_q', $band, 0, 1000)" 2> /dev/null)" = "$1" ] && return 0
		sleep 1
	done
	return 1
}

# Everything about the one band, as a single line, so a before/after comparison is one string.
band_state() {
	sql "SELECT count(*) || ' ' || coalesce(min(log_offset), -1) || ' ' || coalesce(max(log_offset), -1) || ' ' ||
	            coalesce(string_agg((value->>'n'), ',' ORDER BY log_offset), '')
	     FROM topic.fetch('public.ci_q', $band, 0, 1000)"
}

# The offsets are 0..n-1 with no gap, the payloads are 1..n in the order they were published.
check_band() {
	n=$1
	label=$2
	state=$(band_state)
	want_values=$(seq -s, 1 "$n")
	expect "$label: every event is there, offsets 0 to $(( n - 1 )), in publish order" \
		"$state" "$n 0 $((n - 1)) $want_values"
}

docker run -d --name "$name" \
	-e POSTGRES_PASSWORD=testpassword -e POSTGRES_DB="$db" "$image" > /dev/null
if wait_ready; then ok "server accepts TCP"; else fail "server never accepted TCP"; fi

expect "pg_topics is preloaded" \
	"$(sql "SELECT count(*) FROM regexp_split_to_table(current_setting('shared_preload_libraries'), ',\s*') l WHERE l = 'pg_topics'")" 1
expect "pg_topics.databases names the project database" "$(sql "SHOW pg_topics.databases")" "$db"
expect "the Kafka listener is off" "$(sql "SHOW pg_topics.port")" 0

# The listener, if it were on, would bind 0.0.0.0:9092. Nothing in the container may listen there.
listening=$(docker exec "$name" bash -c 'exec 3<>/dev/tcp/127.0.0.1/9092' 2> /dev/null && echo open || echo closed)
expect "nothing listens on 9092" "$listening" closed

sql "CREATE EXTENSION IF NOT EXISTS pg_topics" > /dev/null
sql "SELECT topic.create_topic('public.ci_q', band_count => $bands)" > /dev/null
band=$(sql "SELECT topic.band_for('$key', $bands)")

# One transaction per publish, as separate producers would make them.
for i in $(seq 1 "$first"); do
	sql "SELECT topic.publish('public.ci_q', jsonb_build_object('n', $i), key => '$key')" > /dev/null
done
if wait_stamped "$first"; then ok "the stamper gave all $first events an offset"; else fail "the stamper never stamped $first events"; fi
check_band "$first" "before restart"

# Commit "next offset to read" as 10, as a SQL reader that has processed the first ten would.
expect "commit_offset with generation -1 succeeds" \
	"$(sql "SELECT topic.commit_offset('public.ci_q', 'public.ci_group', $band, 10, -1)")" NONE

# restart_case <label> <command>: stop the server that way, start it, and prove nothing was lost.
# Each case adds $second events, so $n is the running total.
n=$first
restart_case() {
	label=$1
	shift
	"$@" > /dev/null
	if wait_ready; then ok "$label: server accepts TCP again"; else fail "$label: server never came back"; return; fi
	check_band "$n" "$label"
	expect "$label: the committed group offset survived" \
		"$(sql "SELECT topic.fetch_offset('public.ci_q', 'public.ci_group', $band)")" 10
	for i in $(seq $((n + 1)) $((n + second))); do
		sql "SELECT topic.publish('public.ci_q', jsonb_build_object('n', $i), key => '$key')" > /dev/null
	done
	n=$((n + second))
	if wait_stamped "$n"; then ok "$label: the stamper stamps new events"; else fail "$label: events published after it were never stamped"; fi
	check_band "$n" "$label, after publishing again"
}

restart_case "docker restart" docker restart "$name"
# kill -9 leaves the server to recover from WAL, which is what a durable topic has to survive.
restart_case "docker kill" sh -c "docker kill '$name' && docker start '$name'"

if [ "$failed" -ne 0 ]; then
	echo "$failed check(s) failed"
	docker logs "$name" 2>&1 | grep -i 'topics' | tail -20
	exit 1
fi
echo "all pg_topics checks passed"
