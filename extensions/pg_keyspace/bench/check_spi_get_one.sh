#!/usr/bin/env bash
# Guard against pgrx's Spi::get_one* coming back on a read-only path.
#
# Spi::get_one, Spi::get_one_with_args, Spi::get_two and Spi::get_three run
# through client.update(), which takes a transaction id even for a plain SELECT.
# On a timer or in a status function that is one xid and one WAL COMMIT record
# per call, forever (see get_one_ro in extension/src/lib.rs).
#
# Every such call in lib.rs must carry `// xid-ok: <reason>` on the same line or
# on the line directly before it, saying why the xid is already being paid for.
# Doc and line comments that merely mention the call are ignored.
#
# Usage: bench/check_spi_get_one.sh [path/to/lib.rs]
set -uo pipefail
SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
FILE=${1:-$SCRIPT_DIR/../extension/src/lib.rs}
[ -f "$FILE" ] || { echo "check_spi_get_one: no such file: $FILE"; exit 2; }

BAD=$(awk '
  /^[[:space:]]*\/\// { prev = $0; next }
  /Spi::get_(one|two|three)/ {
    if ($0 !~ /xid-ok:/ && prev !~ /xid-ok:/) printf "%s:%d: %s\n", FILENAME, NR, $0
  }
  { prev = $0 }
' "$FILE")

if [ -n "$BAD" ]; then
  echo "Spi::get_one* without an xid-ok marker:"
  echo "$BAD"
  echo "These calls take a transaction id even for a plain SELECT: use get_one_ro / get_one_ro_args, or add '// xid-ok: <reason>' on the same or the preceding line if the transaction writes anyway."
  exit 1
fi
echo "ok: every Spi::get_one* call in $(basename "$FILE") is marked xid-ok"
