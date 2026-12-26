#!/bin/bash
# Acquire plus ack per second for one share group, beside SQL publish on the same machine.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
source "$HERE/lib.sh"
source "$HERE/benchmark/lib.sh"
new_cluster
install_release_build

seconds=${BENCH_SECONDS:-10}
records=${BENCH_RECORDS:-1000000}

# tps <script> <clients> <synchronous_commit>
tps() {
  PGOPTIONS="-c synchronous_commit=$3" "$PGBIN/pgbench" -h /tmp -p "$PORT" -U postgres -n -M prepared \
    -c "$2" -j "$2" -T "$seconds" -f "$1" postgres |
    sed -n 's/^tps = \([0-9.]*\) .*/\1/p'
}

echo "SELECT topic.publish('public.pub_q', '{\"v\": 1}');" >"$WORK/publish.sql"
psql_as postgres "SELECT topic.create_topic('public.pub_q', 4)" >/dev/null
printf '%-28s %-8s %s\n' test clients transactions/s
for clients in 1 8 32; do
  printf '%-28s %-8s %.0f\n' "publish, durable" "$clients" "$(tps "$WORK/publish.sql" "$clients" on)"
done

for batch in 1 10; do
  cat >"$WORK/consume.sql" <<SQL
SELECT coalesce(jsonb_agg(jsonb_build_object('band', band, 'offset', log_offset, 'kind', 'accept')), '[]') AS acks
FROM topic.share_acquire('public.job_q', 'bench', concat('c', :client_id::int), $batch) \gset
SELECT count(*) FROM topic.share_ack('public.job_q', 'bench', concat('c', :client_id::int), :acks::jsonb);
SQL
  for clients in 1 8 32; do
    psql_as postgres "SELECT topic.create_topic('public.job_q', 4);
                      SELECT topic.create_share_group('bench')" >/dev/null
    psql_as postgres "INSERT INTO public.job_q (band, value) SELECT i % 4, '{\"v\": 1}' FROM generate_series(1, $records) i" >/dev/null
    wait_for "[ \"\$(unstamped public.job_q)\" = 0 ]"
    psql_as postgres "VACUUM ANALYZE public.job_q" >/dev/null
    rate=$(tps "$WORK/consume.sql" "$clients" on)
    # The records taken from the queue and finished, so an empty acquire does not count.
    done_records=$(psql_as postgres "SELECT sum(p.end_offset)
        - (SELECT count(*) FROM topic.share_records WHERE state IN ('available', 'acquired'))
      FROM topic.share_positions p")
    [ "$done_records" -lt "$records" ] || echo "warning: the queue ran dry, raise BENCH_RECORDS"
    printf '%-28s %-8s %.0f transactions/s, %s records/s\n' "acquire + ack, batch $batch" "$clients" "$rate" \
      "$((done_records / seconds))"
    psql_as postgres "SELECT topic.drop_topic('public.job_q'); DELETE FROM topic.share_groups" >/dev/null
  done
done
machine_facts release
