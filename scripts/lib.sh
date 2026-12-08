# shellcheck shell=bash
# lib.sh: helpers the native build scripts share (build-native.sh, build-native-extensions.sh and
# build-native-windows.sh). Sourced, not run.

die() { echo "ERROR: $*" >&2; exit 1; }

# download <url> <file>: download a source tarball, retrying a transient failure. A release builds
# five archives from several upstream mirrors, and one 500 from download.osgeo.org failed a whole
# Windows build, so every download retries (connection errors and 5xx included) before giving up.
download() {
	curl -fsSL --retry 5 --retry-delay 10 --retry-all-errors "$1" -o "$2"
}

# git_fetch <dir> <git-url> <ref>: a shallow fetch of one ref into an initialised repository, retried
# like download. git has no retry option of its own, and one macOS runner that could not reach
# github.com for 75 seconds failed a whole release build.
git_fetch() {
	local attempt
	for attempt in 1 2 3 4 5; do
		git -C "$1" fetch -q --depth 1 "$2" "$3" && return 0
		[ "${attempt}" -lt 5 ] || break
		echo "git fetch of $2 failed (attempt ${attempt} of 5); retrying in 10s" >&2
		sleep 10
	done
	die "git fetch of $2 $3 failed after 5 attempts"
}

# build_pgxs <source-dir> [make-variable=value...]: build an extension through PGXS against
# $PG_CONFIG with $JOBS parallel jobs, and install it there.
#
# PGXS takes every install directory from pg_config, which is relocatable and so reports the
# staged tree: the library lands in the server's $libdir (lib/postgresql/), the .control and .sql
# beside the other extensions. `clean` first, so a library left in the source tree is never
# mistaken for a fresh build. PG_CONFIG goes to `clean` as well, because a PGXS makefile runs
# `$(PG_CONFIG) --pgxs` for every target and fails wherever no system PostgreSQL is installed.
build_pgxs() {
	local dir=$1
	shift
	make -C "${dir}" clean PG_CONFIG="${PG_CONFIG}" "$@" >/dev/null
	make -C "${dir}" -j"${JOBS}" PG_CONFIG="${PG_CONFIG}" "$@"
	make -C "${dir}" install PG_CONFIG="${PG_CONFIG}" "$@"
}
