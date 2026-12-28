#!/bin/bash
# Share groups: concurrent consumers, lock expiry, delayed publish, retention and restarts.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
source "$HERE/lib.sh"
new_cluster

psql_as postgres "CREATE ROLE owner LOGIN; CREATE SCHEMA owner AUTHORIZATION owner;
                  CREATE ROLE worker LOGIN; GRANT USAGE ON SCHEMA owner TO worker; GRANT owner TO worker" >/dev/null

# queue <topic> <bands> <records> <group> [lock duration]
queue() {
  psql_as owner "SELECT topic.create_topic('owner.$1', $2);
                 SELECT topic.create_share_group('$4', lock_duration => '${5:-30 seconds}');
                 SELECT topic.grant_consume('owner.$1', 'worker');" >/dev/null
  if [ "$3" -gt 0 ]; then
    psql_as owner "SELECT topic.publish('owner.$1', jsonb_build_object('i', i)) FROM generate_series(1, $3) i" >/dev/null
  fi
  wait_for "[ \"\$(unstamped owner.$1)\" = 0 ]"
}

# acquire <topic> <group> <member> <max>: the records, one "band:offset:delivery_count" per line.
acquire() {
  psql_as worker "SELECT band || ':' || log_offset || ':' || delivery_count FROM topic.share_acquire('owner.$1', '$2', '$3', $4)"
}

# ack <kind> <topic> <group> <member> <records>: the number of acks that could not be applied.
ack() {
  local acks
  acks=$(awk -F: -v kind="$1" 'NF == 3 { s = s (s ? "," : "") "{\"band\":" $1 ",\"offset\":" $2 ",\"kind\":\"" kind "\",\"after\":\"0 seconds\"}" }
                               END { print "[" s "]" }' <<<"$5")
  psql_as worker "SELECT count(*) FROM topic.share_ack('owner.$2', '$3', '$4', '$acks')"
}

# open_txn <sql>: runs sql as the worker in a transaction that stays open for 4 s, in the background.
# Its output is in $WORK/open.out, and its process id in OPEN_PID.
open_txn() {
  "$PGBIN/psql" -h /tmp -p "$PORT" -U worker -d postgres -tAc "BEGIN; $1; SELECT pg_sleep(4); COMMIT" \
    >"$WORK/open.out" 2>&1 &
  OPEN_PID=$!
  wait_for "[ \"\$(psql_as postgres \"SELECT count(*) FROM pg_stat_activity WHERE wait_event = 'PgSleep'\")\" = 1 ]"
}

# Two consumers inside open transactions at once, on records that were released.
queue hold_q 2 40 hold
ack release hold_q hold a "$(acquire hold_q hold a 40)" >/dev/null
open_txn "SELECT band || ':' || log_offset || ':' || delivery_count FROM topic.share_acquire('owner.hold_q', 'hold', 'a', 10)"
started=$(date +%s%3N)
b=$(acquire hold_q hold b 40)
waited=$(($(date +%s%3N) - started))
wait "$OPEN_PID"
a=$(grep -E '^[0-9]+:[0-9]+:[0-9]+$' "$WORK/open.out")
chk "a consumer does not wait for another's open transaction" yes "$([ "$waited" -lt 2000 ] && echo yes || echo "${waited} ms")"
chk "the first consumer has its 10 records" 10 "$(wc -l <<<"$a")"
chk "the second consumer gets the other 30" 30 "$(wc -l <<<"$b")"
chk "two open transactions never hold the same record" "" "$(comm -12 <(sort <<<"$a") <(sort <<<"$b"))"

# A consumer holds only the band it takes from. Bands with nothing in flight stay free for the others.
queue idle_q 4 200 idle
acquire idle_q idle a 0 >/dev/null
open_txn "SELECT band || ':' || log_offset || ':' || delivery_count FROM topic.share_acquire('owner.idle_q', 'idle', 'a', 1)"
b=$(acquire idle_q idle b 200)
wait "$OPEN_PID"
band=$(grep -E "^[0-9]+:[0-9]+:[0-9]+$" "$WORK/open.out" | cut -d: -f1)
chk "an open acquire on one band leaves the other bands free" \
  "$(psql_as postgres "SELECT count(*) FROM owner.idle_q WHERE band <> $band")" "$(grep -c . <<<"$b" || true)"

# An acknowledgement in an open transaction does not keep the band from other consumers.
queue ack_q 1 10 acks
acquire ack_q acks a 1 >/dev/null
open_txn "SELECT * FROM topic.share_ack('owner.ack_q', 'acks', 'a', '[{\"band\":0,\"offset\":0,\"kind\":\"accept\"}]')"
chk "an open ack leaves the band free for others" 3 "$(acquire ack_q acks b 3 | grep -c . || true)"
wait "$OPEN_PID"

# An acquire that found nothing does not keep the band once records arrive.
queue calm_q 1 0 calm
acquire calm_q calm a 0 >/dev/null
open_txn "SELECT * FROM topic.share_acquire('owner.calm_q', 'calm', 'a', 10)"
psql_as owner "SELECT topic.publish('owner.calm_q', '{}') FROM generate_series(1, 5)" >/dev/null
wait_for "[ \"\$(unstamped owner.calm_q)\" = 0 ]"
chk "an open acquire on a caught-up band leaves it free once records arrive" 5 \
  "$(acquire calm_q calm b 10 | grep -c . || true)"
wait "$OPEN_PID"

# Many consumers at once. Each releases a record on its first delivery and accepts it on its second.
queue many_q 4 2000 many
consumer() {
  local got empty=0
  while [ "$empty" -lt 20 ]; do
    got=$(acquire many_q many "c$1" 7)
    if [ -z "$got" ]; then
      empty=$((empty + 1))
      sleep 0.05
      continue
    fi
    empty=0
    echo "$got" >>"$WORK/got.$1"
    ack release many_q many "c$1" "$(grep ':1$' <<<"$got" || true)" >>"$WORK/refused.$1"
    ack accept many_q many "c$1" "$(grep -v ':1$' <<<"$got" || true)" >>"$WORK/refused.$1"
  done
}
pids=()
for c in $(seq 1 8); do
  consumer "$c" &
  pids+=($!)
done
wait "${pids[@]}"
chk "8 consumers get each record twice, once per delivery" "2000 4000" \
  "$(cat "$WORK"/got.* | cut -d: -f1,2 | sort -u | wc -l) $(cat "$WORK"/got.* | wc -l)"
chk "no delivery goes to two consumers" "" "$(cat "$WORK"/got.* | sort | uniq -d | head -5)"
chk "every ack is applied" "" "$(cat "$WORK"/refused.* | grep -vx 0 | head -5)"
acquire many_q many c1 1 >/dev/null
chk "the state table is empty once every record is finished" 0 \
  "$(psql_as postgres "SELECT count(*) FROM topic.share_records WHERE group_name = 'many'")"

# An unacked record returns when its lock runs out.
queue lock_q 1 1 lock '2 seconds'
chk "a member gets the record" 0:0:1 "$(acquire lock_q lock a 1)"
chk "no other member gets it while the lock holds" "" "$(acquire lock_q lock b 1)"
sleep 2.5
chk "another member gets it after the lock" 0:0:2 "$(acquire lock_q lock b 1)"

# State survives a clean restart and a crash.
queue keep_q 1 4 keep '1 hour'
first=$(acquire keep_q keep a 3)
ack accept keep_q keep a "$(head -1 <<<"$first")" >/dev/null
state() {
  psql_as postgres "SELECT string_agg(log_offset || ':' || state || ':' || delivery_count || ':' || member_id, ',' ORDER BY log_offset)
                    FROM topic.share_records WHERE group_name = 'keep'"
}
before=$(state)
stop_pg >/dev/null
start_pg >/dev/null
chk "share state survives a restart" "$before" "$(state)"
kill9_pg
sleep 1
start_pg >/dev/null
chk "share state survives a crash" "$before" "$(state)"
chk "a record held over the restarts is not delivered again" 0:3:1 "$(acquire keep_q keep b 10)"

# A delayed publish, moved by the running stamper.
queue late_q 1 0 late
psql_as owner "SELECT topic.publish('owner.late_q', '{}', not_before => now() + interval '4 seconds')" >/dev/null
due=$(psql_as postgres "SELECT not_before FROM topic.scheduled")
sleep 1
chk "a delayed publish is not visible before not_before" "0|" \
  "$(psql_as postgres "SELECT count(*) FROM owner.late_q")|$(acquire late_q late a 1)"
chk "the stamper moves it when it is due" yes \
  "$(wait_for "[ \"\$(psql_as postgres \"SELECT count(log_offset) FROM owner.late_q\")\" = 1 ]" && echo yes || echo no)"
chk "it keeps its publisher, and was not moved early" "owner|true" \
  "$(psql_as postgres "SELECT published_by || '|' || (published_at >= '$due') FROM owner.late_q")"
chk "the group gets it" 0:0:1 "$(acquire late_q late a 1)"

# A function with its owner's rights serves a role with none, as an API does: api logs in and takes the
# role anon. The function acts as owner. anon itself is refused, and keeps its role after the error.
psql_as postgres "CREATE ROLE anon; CREATE ROLE api LOGIN NOINHERIT; GRANT anon TO api;
                  GRANT USAGE ON SCHEMA owner TO anon" >/dev/null
queue api_q 1 3 api
psql_as owner "CREATE FUNCTION owner.receive() RETURNS SETOF bigint LANGUAGE sql SECURITY DEFINER SET search_path = ''
               AS \$\$ SELECT log_offset FROM topic.share_acquire('owner.api_q', 'api', 'm', 1) \$\$" >/dev/null
out=$("$PGBIN/psql" -h /tmp -p "$PORT" -U api -d postgres -qtA -c "BEGIN" -c "SET LOCAL ROLE anon" \
  -c "SELECT * FROM owner.receive()" -c "SAVEPOINT s" \
  -c "SELECT * FROM topic.share_acquire('owner.api_q', 'api', 'm', 1)" -c "ROLLBACK TO SAVEPOINT s" \
  -c "SELECT current_user" -c "SELECT * FROM owner.receive()" -c "COMMIT" 2>&1 | grep -E '^([0-9]+|anon|ERROR:.*)$' || true)
chk "a definer function of the group's owner serves a role with no rights, which is refused directly" \
  "0 ERROR:  topic: role anon may not consume topic owner.api_q anon 1" "$(paste -sd' ' <<<"$out")"
out=$("$PGBIN/psql" -h /tmp -p "$PORT" -U worker -d postgres -qtA -c "BEGIN" -c "SAVEPOINT s" \
  -c "SELECT * FROM topic.share_claim('owner.api_q', 'api', '', 1)" -c "SELECT 1" -c "ROLLBACK TO SAVEPOINT s" \
  -c "SELECT current_user" -c "COMMIT" -c "SELECT current_user" 2>&1 | grep -c '^worker$' || true)
chk "an error inside a share function leaves current_user as it was, in the transaction and after it" 2 "$out"

# The partition worker deletes dead letters that are older than the topic's retention, in batches.
queue old_q 1 1 old
ack reject old_q old a "$(acquire old_q old a 1)" >/dev/null
psql_as postgres "INSERT INTO topic.share_dead (schema_name, topic, owner_role, group_name, band, log_offset, delivery_count, reason, archived_at)
                  SELECT 'owner', 'old_q', 'owner', 'old', 0, i, 1, 'old', now() - interval '8 days' FROM generate_series(1, 2500) i" >/dev/null
letters() {
  psql_as postgres "SELECT coalesce(string_agg(DISTINCT reason, ','), '') || ':' || count(*) FROM topic.share_dead WHERE topic = 'old_q'"
}
wait_for "[ \"\$(letters)\" = rejected:1 ]" || true
chk "the partition worker deletes the dead letters past the retention, and no newer one" rejected:1 "$(letters)"

# One topic with a large backlog of due rows does not keep the next one waiting.
psql_as postgres "ALTER SYSTEM SET pg_topics.scheduled_batch_per_topic = 10" >/dev/null
psql_as postgres "ALTER SYSTEM SET pg_topics.scheduled_batch_total = 10" >/dev/null
psql_as postgres "SELECT pg_reload_conf()" >/dev/null
psql_as owner "SELECT topic.create_topic('owner.a_hog_q', 1); SELECT topic.create_topic('owner.b_small_q', 1)" >/dev/null
psql_as owner "BEGIN;
  SELECT count(topic.publish('owner.a_hog_q', '{}', not_before => now() + interval '2 seconds')) FROM generate_series(1, 2000);
  SELECT count(topic.publish('owner.b_small_q', '{}', not_before => now() + interval '2500 ms')) FROM generate_series(1, 5);
  COMMIT" >/dev/null
wait_for "[ \"\$(psql_as postgres \"SELECT count(*) FROM owner.b_small_q\")\" = 5 ]" || true
chk "a small topic is served while most of an older backlog of another still waits" yes \
  "$(psql_as postgres "SELECT CASE WHEN count(*) < 1000 THEN 'yes' ELSE count(*)::text END FROM owner.a_hog_q
                       WHERE xact < (SELECT min(xact) FROM owner.b_small_q)")"
chk "the large backlog drains" yes \
  "$(wait_for "[ \"\$(psql_as postgres \"SELECT count(*) FROM owner.a_hog_q\")\" = 2000 ]" && echo yes || echo no)"

# Retention keeps a partition while a share group has an unfinished record in it.
LO=$(psql_as postgres "SELECT date_bin('1 minute', now(), '2000-01-01')")
OLD="'$LO'::timestamptz - interval '10 minutes'"
psql_as owner "SELECT topic.create_topic('owner.kept_q', 1, retention => '1 day', partition_interval => '1 minute');
               SELECT topic.create_share_group('kept', lock_duration => '1 hour');
               SELECT topic.grant_consume('owner.kept_q', 'worker')" >/dev/null
psql_as owner "CREATE TABLE owner.kept_q_old PARTITION OF owner.kept_q
                   FOR VALUES FROM ($OLD) TO ($OLD + interval '1 minute');
               CREATE UNIQUE INDEX ON owner.kept_q_old (band, log_offset) WHERE log_offset IS NOT NULL;
               INSERT INTO owner.kept_q (band, value, published_at)
               SELECT 0, '{}', $OLD + interval '1 second' FROM generate_series(1, 3)" >/dev/null
wait_for "[ \"\$(unstamped owner.kept_q)\" = 0 ]"
acquire kept_q kept a 0 >/dev/null
psql_as owner "SELECT topic.set_retention('owner.kept_q', '2 minutes')" >/dev/null
health() {
  psql_as postgres "SELECT split_part(retention_held, ', which', 1) FROM topic.health() WHERE topic = 'kept_q'"
}
kept() {
  psql_as postgres "SELECT to_regclass('owner.kept_q_old') IS NOT NULL"
}
chk "health() reports the held partition" yes \
  "$(wait_for "[ -n \"\$(health)\" ]" && echo yes || echo no)"
chk "health() counts records that no member has taken yet" \
  "share group owner.kept holds 3 unfinished records past retention" "$(health)"
chk "health() says when retention wins" t \
  "$(psql_as postgres "SELECT retention_held LIKE '%, which go to share_dead after % UTC' FROM topic.health() WHERE topic = 'kept_q'")"
chk "retention keeps the partition" t "$(kept)"

got=$(acquire kept_q kept a 2)
ack accept kept_q kept a "$got" >/dev/null
psql_as postgres "UPDATE topic.topic_config SET retention_hold_until = NULL WHERE topic = 'kept_q'" >/dev/null
chk "retention keeps it while one record is unfinished" yes \
  "$(wait_for "[ \"\$(health)\" = 'share group owner.kept holds 1 unfinished records past retention' ]" && echo yes || echo no)"
chk "the partition is still there" t "$(kept)"

got=$(acquire kept_q kept a 1)
ack accept kept_q kept a "$got" >/dev/null
psql_as postgres "UPDATE topic.topic_config SET retention_hold_until = NULL WHERE topic = 'kept_q'" >/dev/null
chk "retention drops the partition once every record is finished" yes \
  "$(wait_for "[ \"\$(kept)\" = f ]" && echo yes || echo no)"
chk "health() reports no hold after the drop" "" "$(health)"

# A group that binds while retention detaches a partition is waited for. With no workers, the test
# drives each retention step itself.
psql_as postgres "ALTER SYSTEM SET pg_topics.databases = ''" >/dev/null
stop_pg >/dev/null
start_pg >/dev/null
psql_as owner "SELECT topic.create_topic('owner.race_q', 1, retention => '2 minutes', partition_interval => '1 minute');
               SELECT topic.create_share_group('race');
               SELECT topic.grant_consume('owner.race_q', 'worker')" >/dev/null
psql_as owner "CREATE TABLE owner.race_q_old PARTITION OF owner.race_q
                   FOR VALUES FROM ($OLD) TO ($OLD + interval '1 minute');
               CREATE UNIQUE INDEX ON owner.race_q_old (band, log_offset) WHERE log_offset IS NOT NULL;
               INSERT INTO owner.race_q (band, value, published_at)
               SELECT 0, '{}', $OLD + interval '1 second' FROM generate_series(1, 3)" >/dev/null
psql_as postgres "SELECT topic.stamp_topic('owner', 'race_q')" >/dev/null
next_step() {
  psql_as postgres "SELECT topic.retention_next('owner', 'race_q')"
}
psql_as postgres "$(next_step)" >/dev/null
open_txn "SELECT * FROM topic.share_acquire('owner.race_q', 'race', 'a', 0)"
next_step >/dev/null
wait "$OPEN_PID"
chk "retention keeps a partition that a group bound to during the detach" t \
  "$(psql_as postgres "SELECT EXISTS (SELECT FROM pg_inherits WHERE inhrelid = to_regclass('owner.race_q_old'))")"

echo "passed: $pass  failed: $fail"
[ "$fail" -eq 0 ]
