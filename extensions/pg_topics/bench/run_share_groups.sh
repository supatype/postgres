#!/bin/bash
# Share groups: concurrent consumers, lock expiry, delayed publish, retention and restarts.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
source "$HERE/lib.sh"
new_cluster

psql_as postgres "CREATE ROLE owner LOGIN; CREATE SCHEMA owner AUTHORIZATION owner;
                  CREATE ROLE worker LOGIN; GRANT USAGE ON SCHEMA owner TO worker" >/dev/null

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

# Two consumers inside open transactions at once, on records that were released.
queue hold_q 2 40 hold
ack release hold_q hold a "$(acquire hold_q hold a 40)" >/dev/null
"$PGBIN/psql" -h /tmp -p "$PORT" -U worker -d postgres -tAc "BEGIN;
  SELECT band || ':' || log_offset || ':' || delivery_count FROM topic.share_acquire('owner.hold_q', 'hold', 'a', 10);
  SELECT pg_sleep(4); COMMIT" >"$WORK/hold.a" 2>&1 &
wait_for "[ \"\$(psql_as postgres \"SELECT count(*) FROM pg_stat_activity WHERE wait_event = 'PgSleep'\")\" = 1 ]"
started=$(date +%s%3N)
b=$(acquire hold_q hold b 40)
waited=$(($(date +%s%3N) - started))
wait %1
a=$(grep -E '^[0-9]+:[0-9]+:[0-9]+$' "$WORK/hold.a")
chk "a consumer does not wait for another's open transaction" yes "$([ "$waited" -lt 2000 ] && echo yes || echo "${waited} ms")"
chk "the first consumer has its 10 records" 10 "$(wc -l <<<"$a")"
chk "the second consumer gets the other 30" 30 "$(wc -l <<<"$b")"
chk "two open transactions never hold the same record" "" "$(comm -12 <(sort <<<"$a") <(sort <<<"$b"))"

# A consumer holds only the band it takes from. Bands with nothing in flight stay free for the others.
queue idle_q 4 200 idle
acquire idle_q idle a 0 >/dev/null
"$PGBIN/psql" -h /tmp -p "$PORT" -U worker -d postgres -tAc "BEGIN;
  SELECT band || ':' || log_offset || ':' || delivery_count FROM topic.share_acquire('owner.idle_q', 'idle', 'a', 1);
  SELECT pg_sleep(4); COMMIT" >"$WORK/idle.a" 2>&1 &
wait_for "[ \"\$(psql_as postgres \"SELECT count(*) FROM pg_stat_activity WHERE wait_event = 'PgSleep'\")\" = 1 ]"
b=$(acquire idle_q idle b 200)
wait %1
band=$(grep -E "^[0-9]+:[0-9]+:[0-9]+$" "$WORK/idle.a" | cut -d: -f1)
chk "an open acquire on one band leaves the other bands free" \
  "$(psql_as postgres "SELECT count(*) FROM owner.idle_q WHERE band <> $band")" "$(grep -c . <<<"$b" || true)"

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
  psql_as postgres "SELECT retention_held FROM topic.health() WHERE topic = 'kept_q'"
}
kept() {
  psql_as postgres "SELECT to_regclass('owner.kept_q_old') IS NOT NULL"
}
chk "health() reports the held partition" yes \
  "$(wait_for "[ -n \"\$(health)\" ]" && echo yes || echo no)"
chk "health() counts records that no member has taken yet" \
  "share group kept holds 3 unfinished records past retention" "$(health)"
chk "retention keeps the partition" t "$(kept)"

got=$(acquire kept_q kept a 2)
ack accept kept_q kept a "$got" >/dev/null
psql_as postgres "UPDATE topic.topic_config SET retention_hold_until = NULL WHERE topic = 'kept_q'" >/dev/null
chk "retention keeps it while one record is unfinished" yes \
  "$(wait_for "[ \"\$(health)\" = 'share group kept holds 1 unfinished records past retention' ]" && echo yes || echo no)"
chk "the partition is still there" t "$(kept)"

got=$(acquire kept_q kept a 1)
ack accept kept_q kept a "$got" >/dev/null
psql_as postgres "UPDATE topic.topic_config SET retention_hold_until = NULL WHERE topic = 'kept_q'" >/dev/null
chk "retention drops the partition once every record is finished" yes \
  "$(wait_for "[ \"\$(kept)\" = f ]" && echo yes || echo no)"
chk "health() reports no hold after the drop" "" "$(health)"

echo "passed: $pass  failed: $fail"
[ "$fail" -eq 0 ]
