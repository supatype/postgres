#!/bin/bash
set -euo pipefail

# A topic's queue table carries the CHECK the schema engine generates from the declared event
# shape. A Kafka producer that breaks it must get INVALID_RECORD, scoped to its partition.

HERE=$(cd "$(dirname "$0")" && pwd)
source "$HERE/lib.sh"
new_cluster

psql_as postgres "CREATE ROLE alice LOGIN PASSWORD 'alice-pw'; CREATE SCHEMA alice AUTHORIZATION alice" >/dev/null
# The validator and constraint have the shape that generator/sql/topics.rs emits for the event
# { i: number }: an immutable SQL function over the jsonb value, and a CHECK that calls it.
psql_as alice "SELECT topic.create_topic('alice.shape_q', 3);
  CREATE FUNCTION alice.shape_valid(value jsonb) RETURNS boolean LANGUAGE sql IMMUTABLE SET search_path = '' AS \$\$
    SELECT COALESCE((
      (pg_catalog.jsonb_typeof(\$1) = 'object')
      AND (NOT EXISTS (SELECT 1 FROM pg_catalog.jsonb_object_keys(\$1) AS k0(n) WHERE k0.n NOT IN ('i')))
      AND ((\$1 -> 'i') IS NOT NULL AND (pg_catalog.jsonb_typeof((\$1 -> 'i')) = 'number'))), FALSE)
  \$\$;
  ALTER TABLE alice.shape_q ADD CONSTRAINT shape_event_shape CHECK (alice.shape_valid(value))" >/dev/null

refused=$(psql_as alice "INSERT INTO alice.shape_q (band, value) VALUES (0, '{\"i\": \"x\"}')" || true)
chk "SQL: a value that breaks the CHECK is refused with check_violation" "yes" \
  "$(grep -q 'violates check constraint "shape_event_shape"' <<<"$refused" && echo yes || echo no)"
chk "SQL: a value of the declared shape is accepted" "INSERT 0 1" \
  "$(psql_as alice "INSERT INTO alice.shape_q (band, value) VALUES (0, '{\"i\": 0}')" | tail -1 || true)"
psql_as postgres "DELETE FROM alice.shape_q" >/dev/null

start_listener

raw_out=$(kafka_py alice alice-pw produce_shapes alice.shape_q || true)
out=$(grep '^shape' <<<"$raw_out" | sort || true)
chk "Kafka: a record that breaks the CHECK gets INVALID_RECORD; a partition without one is acked" \
  "shape bad1 INVALID_RECORD
shape bad2 INVALID_RECORD
shape good0 ok
shape good1 INVALID_RECORD" "$out"
chk "only the partition whose batch held no bad record wrote a row" "0 {\"i\": 1}" \
  "$(psql_as postgres "SELECT band || ' ' || value::text FROM alice.shape_q")"

out=$(kafka_py alice alice-pw produce alice.shape_q 5 json | grep -c '^ok ' || true)
chk "Kafka: records of the declared shape still land after a refusal" 5 "$out"

echo "passed: $pass  failed: $fail"
[ "$fail" -eq 0 ]
