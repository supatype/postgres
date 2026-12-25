#!/bin/bash
# Makes many delayed publishes fall due at one instant across topics of unequal size, and reports how
# fast the mover drains them, how the topics share it, and what a publish to another topic costs
# meanwhile.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
source "$HERE/lib.sh"
source "$HERE/benchmark/lib.sh"
new_cluster
install_release_build

rows=${BURST_ROWS:-1000000}
# Seconds between the start of the scheduling and the instant the rows fall due.
lead=${BURST_LEAD:-90}
rate=${BURST_PUBLISH_RATE:-200}
topics=(big_q small1_q small2_q small3_q)
# Tenths of the rows that each of them gets.
shares=(7 1 1 1)

publish_for() {
  local seconds=$1 prefix=$2
  "$PGBIN/pgbench" -h /tmp -p "$PORT" -U postgres -n -M prepared -c 4 -j 4 -R "$rate" -T "$seconds" \
    -l --log-prefix="$WORK/$prefix" -f "$WORK/publish.sql" postgres >/dev/null 2>>"$WORK/$prefix.errors" || true
}

# pgbench -R counts latency from the time a publish was due to start, so a client that falls behind
# adds its delay to later publishes. The second line leaves that delay out.
latency_line() {
  local prefix=$1 label=$2
  awk '{ printf "%.2f\n", $3 / 1000 }' "$WORK/$prefix".[0-9]* >"$WORK/$prefix.due"
  awk '{ printf "%.2f\n", ($3 - $7) / 1000 }' "$WORK/$prefix".[0-9]* >"$WORK/$prefix.run"
  printf '%s: %s publishes, errors %s\n' "$label" "$(wc -l <"$WORK/$prefix.due")" \
    "$(grep -c ERROR "$WORK/$prefix.errors" || true)"
  percentiles "from the due time" "$WORK/$prefix.due"
  percentiles "from the send" "$WORK/$prefix.run"
}

percentiles() {
  local label=$1 file=$2 p
  printf '  %-18s' "$label"
  for p in 50 99 100; do
    printf ' p%s %s ms' "$p" "$(percentile "$p" "$file")"
  done
  echo
}

# The seconds since the rows fell due, then the rows still scheduled on each topic.
sample() {
  local counts="" topic
  for topic in "${topics[@]}"; do
    counts+=", count(*) FILTER (WHERE topic = '$topic')"
  done
  psql_as postgres "SELECT round(extract(epoch FROM clock_timestamp() - '$due'::timestamptz), 1)$counts
    FROM topic.scheduled"
}

echo "SELECT topic.publish('public.normal_q', '{\"v\": 1}');" >"$WORK/publish.sql"
for topic in "${topics[@]}" normal_q; do
  psql_as postgres "SELECT topic.create_topic('public.$topic', 4)" >/dev/null
done
publish_for 20 quiet

due=$(psql_as postgres "SELECT clock_timestamp() + interval '$lead seconds'")
started=$SECONDS
for i in "${!topics[@]}"; do
  psql_as postgres "INSERT INTO topic.scheduled (schema_name, topic, band, value, not_before)
    SELECT 'public', '${topics[$i]}', i % 4, '{\"v\": 1}', '$due'
    FROM generate_series(1, $((rows * shares[i] / 10))) i" >/dev/null
done
echo "scheduled $rows rows in $((SECONDS - started)) s"
chk "every row was scheduled before it fell due" t \
  "$(psql_as postgres "SELECT clock_timestamp() < '$due'::timestamptz")"
psql_as postgres "VACUUM ANALYZE topic.scheduled" >/dev/null
wait_until=$(psql_as postgres "SELECT greatest(ceil(extract(epoch FROM '$due'::timestamptz - clock_timestamp())), 0)")
sleep "$wait_until"

(n=0; while [ ! -e "$WORK/drained" ]; do publish_for 5 "burst$((++n))"; done) &
publisher=$!
: >"$WORK/samples"
while :; do
  line=$(sample)
  echo "$line" >>"$WORK/samples"
  awk -F'|' '{ for (i = 2; i <= NF; i++) left += $i; exit left > 0 }' <<<"$line" && break
  sleep 1
done
drained=${line%%|*}
touch "$WORK/drained"
wait "$publisher"
cat "$WORK"/burst*.[0-9]* >"$WORK/during.0"
cat "$WORK"/burst*.errors >"$WORK/during.errors"

echo "drained $rows rows in $drained s, $(awk -v r="$rows" -v s="$drained" 'BEGIN { printf "%.0f", r / s }') rows/s"
for i in "${!topics[@]}"; do
  wanted=$((rows * shares[i] / 10))
  empty=$(awk -F'|' -v c=$((i + 2)) '$c == 0 { print $1; exit }' "$WORK/samples")
  echo "${topics[$i]}: $wanted rows, empty after $empty s"
  wait_for "[ \"\$(unstamped public.${topics[$i]})\" = 0 ]" || true
  chk "${topics[$i]} holds each of its rows once, stamped" "$wanted|$wanted" \
    "$(psql_as postgres "SELECT count(*), count(DISTINCT (band, log_offset)) FROM public.${topics[$i]}")"
done
echo "rows left on each topic (seconds since due | ${topics[*]}), every 10th sample:"
awk 'NR % 10 == 1' "$WORK/samples"
latency_line quiet "before the burst"
latency_line during "during the burst"
chk "no row failed" 0 "$(psql_as postgres "SELECT count(*) FROM topic.scheduled_failed")"
machine_facts release
echo "passed: $pass  failed: $fail"
[ "$fail" -eq 0 ]
