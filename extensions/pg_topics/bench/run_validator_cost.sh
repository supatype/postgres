#!/bin/bash
set -euo pipefail

# What the generated event-shape CHECK costs per published row. Two topics on the same cluster, one
# with the CHECK the schema engine generates for { id: uuid, total: number, note?: string } and one
# without, driven the same two ways: topic.publish from pgbench (one row per call, the SQL and SDK
# path), and one INSERT of BULK_ROWS rows (200000 by default) (the batch the Kafka listener writes). Runs alternate
# with and without the CHECK, REPS times, and the median of each is reported.
# synchronous_commit is off so the commit flush does not hide the CPU the validator costs.

HERE=$(cd "$(dirname "$0")" && pwd)
source "$HERE/lib.sh"
new_cluster

REPS=${REPS:-3}
SECONDS_PER_RUN=${SECONDS_PER_RUN:-10}
BULK_ROWS=${BULK_ROWS:-200000}

psql_as postgres "SELECT topic.create_topic('public.plain_q', 4, min_durability => 'relaxed');
  SELECT topic.create_topic('public.checked_q', 4, min_durability => 'relaxed');
  CREATE FUNCTION public.shape_valid(value jsonb) RETURNS boolean LANGUAGE sql IMMUTABLE SET search_path = '' AS \$\$
    SELECT COALESCE((
      (pg_catalog.jsonb_typeof(\$1) = 'object')
      AND (NOT EXISTS (SELECT 1 FROM pg_catalog.jsonb_object_keys(\$1) AS k0(n) WHERE k0.n NOT IN ('id', 'total', 'note')))
      AND ((\$1 -> 'id') IS NOT NULL AND (pg_catalog.jsonb_typeof((\$1 -> 'id')) = 'string'
           AND ((\$1 -> 'id') #>> '{}') ~ '^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\$'))
      AND ((\$1 -> 'total') IS NOT NULL AND (pg_catalog.jsonb_typeof((\$1 -> 'total')) = 'number'))
      AND ((\$1 -> 'note') IS NULL OR (pg_catalog.jsonb_typeof((\$1 -> 'note')) = 'string'))), FALSE)
  \$\$;
  ALTER TABLE public.checked_q ADD CONSTRAINT checked_event_shape CHECK (public.shape_valid(value))" >/dev/null

EVENT='{"id": "6f1c2a4e-9b7d-4c58-8a3e-0d5b2f7e1a90", "total": 41.5, "note": "first order"}'
for t in plain checked; do
  echo "SELECT topic.publish('public.${t}_q', '$EVENT');" >"$WORK/$t.sql"
done

publish_rate() {
  PGOPTIONS="-c synchronous_commit=off" "$PGBIN/pgbench" -h /tmp -p "$PORT" -U postgres -n -c 1 -j 1 \
    -T "$SECONDS_PER_RUN" -f "$WORK/$1.sql" postgres 2>/dev/null | sed -n 's/^tps = \([0-9.]*\) .*/\1/p'
}

bulk_rate() {
  local start end
  start=$(date +%s%N)
  psql_as postgres "SET synchronous_commit = off; INSERT INTO public.${1}_q (band, value)
    SELECT i % 4, '$EVENT' FROM generate_series(1, $BULK_ROWS) i" >/dev/null
  end=$(date +%s%N)
  echo $((BULK_ROWS * 1000000000 / (end - start)))
}

median() {
  sort -g | awk '{ v[NR] = $1 } END { print v[int((NR + 1) / 2)] }'
}

for kind in publish bulk; do
  for t in plain checked; do : >"$WORK/$kind.$t"; done
  for _ in $(seq 1 "$REPS"); do
    for t in plain checked; do
      "${kind}_rate" "$t" >>"$WORK/$kind.$t"
    done
  done
  plain=$(median <"$WORK/$kind.plain")
  checked=$(median <"$WORK/$kind.checked")
  awk -v k="$kind" -v p="$plain" -v c="$checked" 'BEGIN {
    printf "%-8s without CHECK %10.0f rows/s   with CHECK %10.0f rows/s   overhead %6.2f us/row (%.1f%%)\n",
      k, p, c, (1e6 / c) - (1e6 / p), (p - c) / p * 100 }'
done
