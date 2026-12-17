#!/bin/bash
set -euo pipefail

PG_MAJOR="${1:-17}"
PREFIX="$HOME/.cache/pg_topics/pg${PG_MAJOR}"
PGRX_HOME="$HOME/.cache/pg_topics/pgrx"

copy_tree() {
  local src=$1 dst=$2
  if [ -d "$dst" ]; then
    return 0
  fi
  mkdir -p "$(dirname "$dst")"
  cp -a "$src" "$dst"
}

copy_tree "/usr/lib/postgresql/${PG_MAJOR}" "$PREFIX/usr/lib/postgresql/${PG_MAJOR}"
copy_tree "/usr/share/postgresql/${PG_MAJOR}" "$PREFIX/usr/share/postgresql/${PG_MAJOR}"
copy_tree "/usr/include/postgresql/${PG_MAJOR}" "$PREFIX/usr/include/postgresql/${PG_MAJOR}"

PG_CONFIG="$PREFIX/usr/lib/postgresql/${PG_MAJOR}/bin/pg_config"
echo "user-owned PostgreSQL ${PG_MAJOR} copy at $PREFIX"
echo "pg_config --sharedir: $("$PG_CONFIG" --sharedir)"

mkdir -p "$PGRX_HOME"
PGRX_HOME="$PGRX_HOME" cargo pgrx init "--pg${PG_MAJOR}" "$PG_CONFIG"

echo "pgrx initialised against the copy, PGRX_HOME=$PGRX_HOME"
