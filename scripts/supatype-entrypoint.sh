#!/usr/bin/env bash
#
# The image's ENTRYPOINT. Starting Postgres is still entirely the stock
# entrypoint's job; this wrapper exists for the one thing the stock entrypoint
# deliberately does not do.
#
# `docker_process_init_files /docker-entrypoint-initdb.d/*` runs only when the
# data directory is empty. The bootstrap script is installed there, so on any cluster that
# already exists it never runs, and every migration added since that volume was
# created is silently absent -- including the one that repairs role preload
# settings (#138).
#
# So before handing over: if the data directory already holds a cluster, start
# the same socket-only temporary server the stock entrypoint uses for first-boot
# init, and apply whatever the migration ledger does not record. Doing it here
# rather than in the background after start-up means a failed migration stops the
# container, instead of letting clients connect to a half-migrated database.

# Deliberately not -u: the stock entrypoint's own functions are not unset-safe
# yet (there is a TODO to that effect at the top of it), and we call several.
set -Eeo pipefail

# Sourcing gives us docker_setup_env, docker_temp_server_start/stop and friends
# without running the entrypoint: the `_is_sourced` guard at the foot of that
# file is there for exactly this.
# shellcheck source=/dev/null
source /usr/local/bin/docker-entrypoint.sh

readonly SUPATYPE_SELF="${BASH_SOURCE[0]}"
readonly SUPATYPE_MIGRATE_HBA=/etc/postgresql/pg_hba.migrate.conf

# Resolved here rather than left to the runner's own default so that the
# reachability probes below and the migrations themselves are certain to be
# talking about the same role.
SUPATYPE_MIGRATION_ROLE="${SUPATYPE_MIGRATION_ROLE:-supatype_admin}"
export SUPATYPE_MIGRATION_ROLE

supatype_note() { echo "supatype-entrypoint: $*"; }
supatype_warn() { echo "supatype-entrypoint: $*" >&2; }

readonly SUPATYPE_CRON_CONF=/etc/postgresql-custom/pg_cron.conf

# Point pg_cron at this stack's database.
#
# pg_cron runs its background worker against exactly one database per cluster, named by
# `cron.database_name`, and it refuses `CREATE EXTENSION pg_cron` in any other:
#
#   ERROR: can only create extension in database postgres
#   HINT:  Add cron.database_name = 'supatype' in postgresql.conf to use the current database.
#
# That name was hardcoded to 'postgres' in the image config while a stack's database is whatever
# POSTGRES_DB says, so on every deployment that names it anything else the extension could be
# created nowhere at all. Anything scheduled recorded its intent and nothing ever ran it, and the
# only hint was a NOTICE during schema push saying the scheduler was absent.
#
# It happens here rather than in a bootstrap script because the setting is PGC_POSTMASTER. Those
# scripts run against a temporary server that has already read its configuration, so the extension
# would still be refused on the first boot, which is the only boot that runs them.
#
# pg_net is written to the same file for the same reason. Its one background worker sends requests
# only from the database `pg_net.database_name` names, 'postgres' unless set, and reads it only when
# it starts. With the default, every net.http_post made in the stack's database, a pg_cron job's
# included, waited in net.http_request_queue and was never sent.
supatype_write_cron_database() {
	local db="${POSTGRES_DB:-postgres}"
	# A single quote in a database name would end the literal and leave a file Postgres refuses to
	# start on. Doubling is the escape it expects.
	local quoted="'${db//\'/\'\'}'"
	local content
	content=$(printf '%s\n%s\n%s' \
		"# Written at container start. Both values follow POSTGRES_DB; edits do not survive." \
		"cron.database_name = $quoted" \
		"pg_net.database_name = $quoted")

	# The second pass after the gosu re-exec below runs as `postgres`, which cannot write here and
	# has nothing to do: the first pass already wrote it.
	if [ -f "$SUPATYPE_CRON_CONF" ] && [ "$(cat "$SUPATYPE_CRON_CONF")" = "$content" ]; then
		return 0
	fi

	# 2>/dev/null on the group, not the command: there it comes after the redirect that fails, and
	# the shell's own "Permission denied" still reaches the log.
	if ! { printf '%s\n' "$content" > "$SUPATYPE_CRON_CONF"; } 2>/dev/null; then
		supatype_warn "could not write $SUPATYPE_CRON_CONF; pg_cron and pg_net keep whatever database"
		supatype_warn "they are already pointed at, and jobs and requests in '$db' will not run."
	fi
}

readonly SUPATYPE_TOPICS_CONF=/etc/postgresql-custom/pg_topics.conf

# Where secrets the server reads from a file are written at start. /dev/shm is a tmpfs in every
# Docker and Kubernetes container, so a file here is in no image layer, no `docker commit` and no
# volume, and is gone when the container stops. The tree is the postgres user's alone.
readonly SUPATYPE_SHM_DIR=/dev/shm/supatype

# supatype_write_private_file <path>: stdin into <path> under SUPATYPE_SHM_DIR, readable by the
# postgres user alone. Fails (non-zero) rather than leaving a file the server cannot read.
supatype_write_private_file() {
	(
		umask 077
		mkdir -p "$(dirname "$1")"
		cat > "$1"
		if [ "$(id -u)" = '0' ]; then
			chown -R postgres:postgres "$SUPATYPE_SHM_DIR"
		fi
		chmod 700 "$(dirname "$1")"
		chmod 600 "$1"
	)
}

# Where the listener's certificate pair is copied for the server to read.
readonly SUPATYPE_TOPICS_TLS_DIR="$SUPATYPE_SHM_DIR/topics-tls"
readonly SUPATYPE_TOPICS_TLS_CERT="$SUPATYPE_TOPICS_TLS_DIR/server.crt"
readonly SUPATYPE_TOPICS_TLS_KEY="$SUPATYPE_TOPICS_TLS_DIR/server.key"

# Point pg_topics at this stack's database, and open its Kafka listener only when asked to.
#
# pg_topics starts its workers only for the databases pg_topics.databases names, and reads the
# list at postmaster start, so it has to be right before any server starts, the bootstrap's
# temporary one included. For the same reason as pg_cron above it is written here from POSTGRES_DB
# rather than baked in. A name that does not exist makes that database's workers restart every
# 5 seconds, so the default is the database the stock entrypoint is about to create or has made.
#
# The listener stays closed (pg_topics.port = 0) unless SUPATYPE_TOPICS_PORT names a port. It
# binds 0.0.0.0 inside the container when it listens, so who can reach it is decided by where the
# port is published, and it speaks TLS only, so a port needs SUPATYPE_TOPICS_TLS_CERT_FILE and
# SUPATYPE_TOPICS_TLS_KEY_FILE. Clients log in with SASL PLAIN as a Postgres role and its password;
# the listener checks that password over 127.0.0.1, which pg_hba.conf answers with scram-sha-256.
supatype_topics_enabled() {
	case "${SUPATYPE_TOPICS_ENABLED:-on}" in
		0|false|FALSE|off|OFF|no|NO) return 1 ;;
		*) return 0 ;;
	esac
}

# The listener port SUPATYPE_TOPICS_PORT asks for, on stdout: 0 when unset, or when pg_topics is
# off. Anything but a port number stops the start: an ignored typo would look like a listener that
# is on.
supatype_topics_port() {
	local port="${SUPATYPE_TOPICS_PORT:-0}"
	case "$port" in
		''|*[!0-9]*) supatype_topics_fail "SUPATYPE_TOPICS_PORT must be a port number, not '$port'" ;;
	esac
	port=$((10#$port))
	if [ "$port" -gt 65535 ]; then
		supatype_topics_fail "SUPATYPE_TOPICS_PORT must be at most 65535, not $port"
	fi
	if [ "$port" -ne 0 ] && [ "$port" -eq "${PGPORT:-5432}" ]; then
		supatype_topics_fail "SUPATYPE_TOPICS_PORT is $port, the port Postgres itself listens on"
	fi
	if ! supatype_topics_enabled; then
		if [ "$port" -ne 0 ]; then
			supatype_warn "SUPATYPE_TOPICS_PORT is set but SUPATYPE_TOPICS_ENABLED is off; the Kafka listener stays closed."
		fi
		port=0
	fi
	echo "$port"
}

supatype_topics_fail() {
	printf >&2 'error: %s\n' "$1"
	exit 1
}

# Copy the listener's certificate and key where the postgres user can read them and nobody else
# can. A host bind mount often makes the key root-owned and 0600, or world-readable; neither should
# decide whether the listener starts or who reads the key.
#
# Runs on both passes. The first resolves the port, copies the pair and exports
# SUPATYPE_TOPICS_LISTENER_PORT; the second, after the gosu re-exec, finds it set and keeps it, so
# both render the same conf file.
supatype_stage_topics_tls() {
	if [ -n "${SUPATYPE_TOPICS_LISTENER_PORT:-}" ]; then
		return 0
	fi
	local port
	port="$(supatype_topics_port)"
	export SUPATYPE_TOPICS_LISTENER_PORT="$port"
	[ "$port" -ne 0 ] || return 0

	local cert="${SUPATYPE_TOPICS_TLS_CERT_FILE:-}" key="${SUPATYPE_TOPICS_TLS_KEY_FILE:-}"
	[ -n "$cert" ] || supatype_topics_fail "SUPATYPE_TOPICS_PORT is $port but SUPATYPE_TOPICS_TLS_CERT_FILE is unset; the Kafka listener speaks TLS only."
	[ -n "$key" ] || supatype_topics_fail "SUPATYPE_TOPICS_PORT is $port but SUPATYPE_TOPICS_TLS_KEY_FILE is unset; the Kafka listener speaks TLS only."
	[ -r "$cert" ] || supatype_topics_fail "SUPATYPE_TOPICS_TLS_CERT_FILE ($cert) cannot be read"
	[ -r "$key" ] || supatype_topics_fail "SUPATYPE_TOPICS_TLS_KEY_FILE ($key) cannot be read"

	if ! supatype_write_private_file "$SUPATYPE_TOPICS_TLS_CERT" < "$cert" ||
		! supatype_write_private_file "$SUPATYPE_TOPICS_TLS_KEY" < "$key"; then
		supatype_topics_fail "could not copy the Kafka listener's certificate to $SUPATYPE_TOPICS_TLS_DIR"
	fi
}

supatype_write_topics_conf() {
	local dbs=''
	local fenced
	fenced="$(supatype_keyspace_bool "${SUPATYPE_TOPICS_FAILOVER_IS_FENCED:-on}")"
	local port="${SUPATYPE_TOPICS_LISTENER_PORT:-0}"
	if supatype_topics_enabled; then
		dbs="${SUPATYPE_TOPICS_DATABASES:-${POSTGRES_DB:-${POSTGRES_USER:-postgres}}}"
	fi
	local content
	content="$(supatype_render_topics_conf "$dbs" "$fenced" "$port")"

	# The second pass after the gosu re-exec runs as `postgres`, which cannot write here and has
	# nothing to do: the first pass already wrote it.
	if [ -f "$SUPATYPE_TOPICS_CONF" ] && [ "$(cat "$SUPATYPE_TOPICS_CONF")" = "$content" ]; then
		return 0
	fi
	if ! { printf '%s\n' "$content" > "$SUPATYPE_TOPICS_CONF"; } 2>/dev/null; then
		supatype_warn "could not write $SUPATYPE_TOPICS_CONF; pg_topics keeps whatever databases it is already pointed at."
		return 0
	fi
	if [ -z "$dbs" ]; then
		supatype_note "pg_topics idle: no database named"
	elif [ "$port" -eq 0 ]; then
		supatype_note "pg_topics enabled for database(s): ${dbs} (Kafka listener off)"
	else
		supatype_note "pg_topics enabled for database(s): ${dbs}; Kafka listener on :${port} (TLS, SASL PLAIN), advertised as ${SUPATYPE_TOPICS_ADVERTISED_HOST:-localhost}"
	fi
}

# supatype_render_topics_conf <databases> <fenced> <port>: the pg_topics configuration, on stdout.
supatype_render_topics_conf() {
	# A single quote would end a literal and leave a file Postgres refuses to start on.
	local dbs="$1" host="${SUPATYPE_TOPICS_ADVERTISED_HOST:-localhost}"
	echo "# Written at container start from SUPATYPE_TOPICS_*; edits do not survive."
	echo "pg_topics.databases = '${dbs//\'/\'\'}'"
	echo "pg_topics.failover_is_fenced = $2"
	echo "pg_topics.port = $3"
	if [ "$3" -ne 0 ]; then
		echo "pg_topics.advertised_host = '${host//\'/\'\'}'"
		echo "pg_topics.tls_cert_file = '${SUPATYPE_TOPICS_TLS_CERT}'"
		echo "pg_topics.tls_key_file = '${SUPATYPE_TOPICS_TLS_KEY}'"
	fi
}

readonly SUPATYPE_KEYSPACE_CONF=/etc/postgresql-custom/pg_keyspace.conf

# Whether this server binary knows a setting at all.
#
# Writing an unrecognised parameter into a conf file does not degrade, it stops the cluster from
# starting -- so a setting that exists only in some minor releases has to be probed before it is
# written. --describe-config lists every GUC the binary has and needs no data directory, which
# matters because on a first boot there is not one yet.
supatype_pg_knows_setting() {
	postgres --describe-config 2>/dev/null | awk '{print $1}' | grep -qx "$1"
}

# The spellings SUPATYPE_KEYSPACE_ENABLED already accepts, mapped to what Postgres wants in a conf
# file. Shared so an operator who wrote =1 for one toggle does not discover that another wanted =on.
supatype_keyspace_bool() {
	case "${1:-}" in
		1 | true | TRUE | True | on | ON | On | yes | YES | Yes) echo on ;;
		*) echo off ;;
	esac
}

# Whether SUPATYPE_KEYSPACE_ENABLED asks for the keyspace. The same spellings as the bootstrap
# script's check in migrate.sh, which has to agree with this one about when to create the extension.
supatype_keyspace_enabled() {
	case "${SUPATYPE_KEYSPACE_ENABLED:-}" in
		1|true|TRUE|on|ON|yes|YES) return 0 ;;
		*) return 1 ;;
	esac
}

# Turn pg_keyspace on from the environment, or leave the image exactly as it was.
#
# pg_keyspace registers background workers and requests shared memory at postmaster start, so it
# has to be in shared_preload_libraries -- there is no runtime toggle, and `CREATE EXTENSION`
# alone does nothing. That makes enabling it a property of the configuration a server reads before
# it starts, which is why this happens here rather than in a bootstrap script: those run against a
# temporary server that has already read its configuration.
#
# The whole preload list is restated because shared_preload_libraries is a single string, and this
# include is read *after* the one in postgresql.conf, so the last assignment wins. It keeps
# pg_guard, which must load in background workers too. Order matters: pg_keyspace goes BEFORE
# supatype_mask so the mask stays outermost and pg_keyspace.require_mask is satisfied rather than
# refusing to serve.
#
# With SUPATYPE_KEYSPACE_ENABLED unset the file is left alone, and the image behaves exactly as it
# did before this existed: the extension ships built but not loaded.
#
# The function runs on both passes of the entrypoint. The second, after the gosu re-exec, runs as
# `postgres`, which cannot write this root-owned file and has nothing to write: the first pass
# already did. It used to try anyway and report that failure as "pg_keyspace stays disabled" on
# every start, next to a keyspace that was serving. So the file is compared before it is written,
# and the warning is kept for a write that fails when the file does not already say the same thing.
supatype_write_keyspace_conf() {
	supatype_keyspace_enabled || return 0

	# Defaults are the measured floor for a small stack rather than the extension's own, which
	# reserve ~689 MiB per worker before rings and row cache -- larger than some deployments'
	# whole memory limit. Every one of these is shared memory taken at postmaster start.
	local db="${SUPATYPE_KEYSPACE_DATABASE:-${POSTGRES_DB:-postgres}}"
	local durability="${SUPATYPE_KEYSPACE_DURABILITY:-ephemeral}"
	local overrides="${SUPATYPE_KEYSPACE_DURABILITY_OVERRIDES:-}"
	local port="${SUPATYPE_KEYSPACE_PORT:-6379}"
	local keys="${SUPATYPE_KEYSPACE_KEYS:-200000}"
	local val_bytes="${SUPATYPE_KEYSPACE_VAL_BYTES:-512}"
	local ring_mb="${SUPATYPE_KEYSPACE_RING_MB:-16}"
	local rowcache_mb="${SUPATYPE_KEYSPACE_ROWCACHE_MB:-1}"
	local rowcache_decode
	rowcache_decode="$(supatype_keyspace_bool "${SUPATYPE_KEYSPACE_ROWCACHE_DECODE:-}")"
	local rowcache_readthrough
	rowcache_readthrough="$(supatype_keyspace_bool "${SUPATYPE_KEYSPACE_ROWCACHE_READTHROUGH:-}")"
	local rowcache_decode_ms="${SUPATYPE_KEYSPACE_ROWCACHE_DECODE_MS:-200}"
	local slot_wal_keep="${SUPATYPE_KEYSPACE_SLOT_WAL_KEEP:-512MB}"
	local output_plugins="${SUPATYPE_KEYSPACE_OUTPUT_PLUGIN_LIBRARIES:-supacache_keys}"
	local require_mask="${SUPATYPE_KEYSPACE_REQUIRE_MASK:-on}"
	local preload="${SUPATYPE_SHARED_PRELOAD_LIBRARIES:-pg_stat_statements, pg_cron, pg_net, plan_filter, safeupdate, pg_guard, pg_topics, pg_keyspace, supatype_mask}"

	# Read-through without the decoder is the one combination that serves wrong answers rather than
	# merely wasting memory: it warms a row on a primary-key miss, and with no invalidation worker
	# nothing ever drops that row when the table changes, so the stale copy is served until it is
	# evicted. The extension ignores the setting in that state; the image refuses it out loud,
	# because an ignored setting looks like a feature that is on.
	local readthrough_forced_off=no
	if [ "$rowcache_readthrough" = on ] && [ "$rowcache_decode" = off ]; then
		rowcache_readthrough=off
		readthrough_forced_off=yes
	fi

	local conf
	conf="$(supatype_render_keyspace_conf)"

	if [ -f "$SUPATYPE_KEYSPACE_CONF" ] && [ "$(cat "$SUPATYPE_KEYSPACE_CONF")" = "$conf" ]; then
		# Already what the server will read: a restart whose writable layer kept the file, or the
		# second pass. Only the first pass (root) announces it, so each start says so once.
		[ "$(id -u)" = '0' ] || return 0
	# The group carries the 2>/dev/null so the shell's own "Permission denied" for the redirect is
	# silenced too; on the command itself it applies only after the failing redirect is attempted.
	elif ! { printf '%s\n' "$conf" > "$SUPATYPE_KEYSPACE_CONF"; } 2>/dev/null; then
		supatype_warn_keyspace_unwritten
		return 0
	fi

	if [ "$readthrough_forced_off" = yes ]; then
		supatype_warn "SUPATYPE_KEYSPACE_ROWCACHE_READTHROUGH needs SUPATYPE_KEYSPACE_ROWCACHE_DECODE; forcing it off."
	fi
	supatype_note "pg_keyspace enabled: RESP on :${port}, durability=${durability}${overrides:+ (${overrides})}, database=${db}${SUPATYPE_KEYSPACE_PASSWORD_PATH:+, AUTH required}"
	if [ "$rowcache_decode" = on ]; then
		local allowlisted="${output_plugins}"
		supatype_pg_knows_setting output_plugin_libraries || allowlisted="not needed on this server"
		supatype_note "pg_keyspace row cache: decode on (${rowcache_decode_ms}ms), readthrough=${rowcache_readthrough}, max_slot_wal_keep_size=${slot_wal_keep}, output_plugin_libraries=${allowlisted}"
	fi
}

# Say what a failed write actually leaves behind. The shipped file does not load pg_keyspace, so a
# container that could never write it (one run as a non-root user from the start, say) really is
# without the keyspace. A file an earlier start wrote still loads it, only with those settings
# rather than the ones the environment now asks for, and "disabled" would be the wrong word.
supatype_warn_keyspace_unwritten() {
	if grep -Eq '^[[:space:]]*shared_preload_libraries[[:space:]]*=.*pg_keyspace' "$SUPATYPE_KEYSPACE_CONF" 2>/dev/null; then
		supatype_warn "could not write $SUPATYPE_KEYSPACE_CONF; pg_keyspace keeps the settings already in it, not the ones SUPATYPE_KEYSPACE_* now asks for."
	else
		supatype_warn "could not write $SUPATYPE_KEYSPACE_CONF; pg_keyspace stays disabled."
	fi
}

# The keyspace configuration for the settings supatype_write_keyspace_conf resolved, on stdout. It
# reads that function's locals, which bash scoping makes visible here, so the values are resolved
# in one place and the file is rendered in another.
supatype_render_keyspace_conf() {
	# A single quote would end the literal and leave a file Postgres refuses to start on.
	local db_lit="${db//\'/\'\'}"
	local overrides_lit="${overrides//\'/\'\'}"
	local password_path="${SUPATYPE_KEYSPACE_PASSWORD_PATH:-}"
	local password_path_lit="${password_path//\'/\'\'}"

	{
		echo "# Written at container start from SUPATYPE_KEYSPACE_*; edits do not survive."
		echo "# Unset SUPATYPE_KEYSPACE_ENABLED to go back to the shipped, inert configuration."
		echo "shared_preload_libraries = '${preload}'"
		echo "pg_keyspace.require_mask = ${require_mask}"
		# The path, never the password: the extension reads the file itself, requires AUTH from
		# its first connection, and reads the file again on every reload.
		if [ -n "$password_path" ]; then
			echo "pg_keyspace.password_file = '${password_path_lit}'"
		fi
		echo "pg_keyspace.port = ${port}"
		echo "pg_keyspace.database = '${db_lit}'"
		echo "pg_keyspace.durability = '${durability}'"
		# An if rather than `[ … ] && echo`: this is not the last line of the block, so under a
		# future `set -e` a false test would abort the group and leave a truncated file, which is
		# a cluster that refuses to start rather than one missing a setting.
		if [ -n "$overrides" ]; then
			echo "pg_keyspace.durability_overrides = '${overrides_lit}'"
		fi
		echo "pg_keyspace.keys = ${keys}"
		echo "pg_keyspace.val_bytes = ${val_bytes}"
		echo "pg_keyspace.ring_mb = ${ring_mb}"
		# rowcache_mb is a request, not a reservation: the segment carries a fixed directory for
		# 200k entries on top, about 15.8 MiB, so even 1 costs ~17 MiB and 0 is not accepted.
		echo "pg_keyspace.rowcache_mb = ${rowcache_mb}"
		# Mode B. Off leaves the row cache inert: the segment is still reserved (that is rowcache_mb
		# above, taken at postmaster start either way) but nothing registers, decodes or serves from
		# it. On starts the keys-only invalidation worker, which needs wal_level = logical -- the
		# image sets that in postgresql.conf, so it holds unless a deployment overrides it.
		echo "pg_keyspace.rowcache_decode = ${rowcache_decode}"
		echo "pg_keyspace.rowcache_readthrough = ${rowcache_readthrough}"
		if [ "$rowcache_decode" = on ]; then
			echo "pg_keyspace.rowcache_decode_ms = ${rowcache_decode_ms}"
			# Not a pg_keyspace setting, and here on purpose: the decoder is what creates the
			# replication slot, and a slot pins WAL from its restart_lsn until this bound cuts it
			# loose. The image's global default is 4096 (4 GB in postgresql.conf), which is larger
			# than the spare volume on a small deployment -- a pro-tier project is a 10Gi PVC
			# against an 8 GB allowance, so ~2 GB for everything else including this. 512MB is
			# bounded well inside that and generous next to a decoder that advances every
			# rowcache_decode_ms. This include is read after postgresql.conf so it wins over the
			# global, and a -c on the command line still wins over both.
			echo "max_slot_wal_keep_size = '${slot_wal_keep}'"
			# Without this the row cache cannot work at all, and the way it fails is the reason
			# the line is here rather than in a runbook. PostgreSQL now allowlists logical decoding
			# output plugins, so creating the slot is refused:
			#
			#   ERROR: library "supacache_keys" may not be used as an output plugin
			#   HINT:  ... add it to "output_plugin_libraries" and reload
			#
			# The invalidation worker retries, so what an operator sees is a background worker
			# exiting with code 1 once a second forever, next to a keyspace that is otherwise
			# healthy. It reads like a broken build rather than a missing GUC. Reproduced on
			# PostgreSQL 16.15, fixed by this line, worker up and draining immediately after.
			#
			# Set SUPATYPE_KEYSPACE_OUTPUT_PLUGIN_LIBRARIES to the whole list if this deployment
			# uses other output plugins: this include is read last, so it replaces rather than
			# adds to anything postgresql.conf set.
			#
			# Probed rather than written unconditionally. The allowlist arrived in a minor release,
			# and on a server that predates it there is nothing to allow, but an unrecognised
			# parameter is not ignored, it stops the cluster from starting. So an image pinned to
			# an older base would be bricked by Mode B rather than merely unable to use it.
			if supatype_pg_knows_setting output_plugin_libraries; then
				echo "output_plugin_libraries = '${output_plugins}'"
			fi
		fi
	}
}

# Named explicitly, by the same rule the runner uses. Without -d, psql would
# connect to a database named after the role: identical in the default image
# (POSTGRES_DB defaults to POSTGRES_USER) and wrong the moment an operator sets
# POSTGRES_DB, which would make both probes below fail and silently skip every
# migration.
supatype_psql() {
	psql -U "$SUPATYPE_MIGRATION_ROLE" \
		-d "${POSTGRES_DB:-${POSTGRES_USER:-postgres}}" \
		--no-password --no-psqlrc -tAc "$1"
}

# True when we can reach the cluster as the role that owns the migrations. A
# volume from some other image will not have that role, and that is not a
# failure -- it is simply not a database this image has migrations for.
supatype_can_connect() {
	supatype_psql 'SELECT 1' > /dev/null 2>&1
}

# True when this data directory is a standby. Replaying the primary's WAL is how
# a standby gets its schema; migrating one directly is both impossible (it is
# read-only) and wrong.
supatype_in_recovery() {
	[ "$(supatype_psql 'SELECT pg_is_in_recovery()' 2>/dev/null)" = 't' ]
}

# Set the keyspace up while the temporary server is up, so the real one starts with it in place.
# `supatype keyspace-setup` creates the extension in POSTGRES_DB, and creates SUPATYPE_KEYSPACE_DATABASE
# and the extension in it when that names another database (the worker connects there, so that is
# where its tables have to be). The bootstrap runs the same command on the first boot.
#
# Without the extension the worker serves RESP but refuses to persist, saying so once in the log and
# nowhere else:
#
#   pg_keyspace worker: the pg_keyspace extension is not installed in database '...'; run
#   CREATE EXTENSION pg_keyspace and restart to enable persistence. Serving RESP in ephemeral
#   mode until then.
#
# "and restart" is the part that matters: creating it against the running server would not take
# effect until the next boot, so a stack configured for durability would silently be ephemeral
# for its whole first life. Doing it here means the restart is the one that was going to happen
# anyway -- this temporary server stops, and the real postmaster starts with the extension
# already present.
#
# Non-fatal: a cluster serving RESP without persistence is degraded, not broken, and the worker
# already says so. The command says what went wrong itself.
supatype_setup_keyspace() {
	supatype_keyspace_enabled || return 0
	supatype keyspace-setup || true
}

# Where a password given as SUPATYPE_KEYSPACE_PASSWORD is written for the extension to read (see
# SUPATYPE_SHM_DIR).
readonly SUPATYPE_KEYSPACE_PASSWORD_DIR="$SUPATYPE_SHM_DIR"

# The RESP password, as a file pg_keyspace.password_file can name. The extension reads it, so the
# password never passes through psql, a log or the conf file, and the server's processes do not
# inherit it: the variable is unset here, before anything starts.
#
# SUPATYPE_KEYSPACE_PASSWORD_FILE works the way POSTGRES_PASSWORD_FILE does: the stock helper stops
# the start when both forms are set, and that file is the one the extension is pointed at. A file
# holding nothing but whitespace also stops the start; read as unset, it would quietly leave the
# keyspace open when whoever mounted it asked for a password.
#
# Runs on both passes. The first exports SUPATYPE_KEYSPACE_PASSWORD_PATH, and the second, after the
# gosu re-exec, finds it set and keeps it, so both render the same conf file.
supatype_stage_keyspace_password() {
	if [ -n "${SUPATYPE_KEYSPACE_PASSWORD_PATH:-}" ]; then
		return 0
	fi
	local file="${SUPATYPE_KEYSPACE_PASSWORD_FILE:-}"
	file_env 'SUPATYPE_KEYSPACE_PASSWORD'
	local path=''
	if [ -n "$file" ]; then
		if [ -z "${SUPATYPE_KEYSPACE_PASSWORD//[[:space:]]/}" ]; then
			printf >&2 'error: SUPATYPE_KEYSPACE_PASSWORD_FILE (%s) holds no password\n' "$file"
			exit 1
		fi
		path="$file"
	elif [ -n "${SUPATYPE_KEYSPACE_PASSWORD:-}" ] && supatype_keyspace_enabled; then
		path="$SUPATYPE_KEYSPACE_PASSWORD_DIR/keyspace-password"
		supatype_write_keyspace_password "$path"
	fi
	unset SUPATYPE_KEYSPACE_PASSWORD
	export SUPATYPE_KEYSPACE_PASSWORD_PATH="$path"
}

# Write SUPATYPE_KEYSPACE_PASSWORD to $1, owned by postgres and readable by nobody else. A failure
# stops the start: the conf file would name a file that is not there, and the keyspace would refuse
# every client with nothing at start-up saying why.
supatype_write_keyspace_password() {
	if ! printf '%s' "$SUPATYPE_KEYSPACE_PASSWORD" | supatype_write_private_file "$1"; then
		printf >&2 'error: could not write the keyspace password to %s\n' "$1"
		exit 1
	fi
}

# Give supatype_mcp_data the password SUPATYPE_MCP_DATA_PASSWORD names, on every start of an existing
# cluster. The role is made by a migration with no password, and the bootstrap script that sets one
# runs only on first boot, so a cluster that predates the role (or one whose variable arrived later)
# would otherwise have a login nobody can use, and the app MCP's data pool would stay off with no sign.
# The same convergence the bootstrap does, every start, so compose up, dev and an operator all agree.
#
# The password reaches SQL through psql's getenv command, never the command line or a file, and the
# session turns statement logging off first (in the server log and in pg_stat_statements): ALTER ROLE
# ... PASSWORD is DDL, and the image logs DDL verbatim. Not fatal: a failure is a warning, and the
# data pool stays off.
supatype_reconcile_mcp_data_password() {
	[ -n "${SUPATYPE_MCP_DATA_PASSWORD:-}" ] || return 0
	psql -v ON_ERROR_STOP=1 -U "$SUPATYPE_MIGRATION_ROLE" \
		-d "${POSTGRES_DB:-${POSTGRES_USER:-postgres}}" --no-password --no-psqlrc -q > /dev/null <<'EOSQL' \
		|| supatype_warn "could not set supatype_mcp_data's password; the app MCP data pool stays off."
SET log_statement = 'none'; SET log_min_error_statement = 'panic'; SET pg_stat_statements.track = 'none';
\getenv pw SUPATYPE_MCP_DATA_PASSWORD
SELECT format('ALTER ROLE supatype_mcp_data WITH PASSWORD %L', :'pw')
 WHERE EXISTS (SELECT FROM pg_roles WHERE rolname = 'supatype_mcp_data') \gexec
EOSQL
}

supatype_migrate_existing_cluster() {
	if [ -n "${SUPATYPE_SKIP_MIGRATIONS:-}" ]; then
		supatype_warn "SUPATYPE_SKIP_MIGRATIONS is set; not checking for unapplied migrations."
		return 0
	fi

	supatype_note "existing data directory; checking for unapplied migrations."

	# The temporary server listens on "${PGPORT:-5432}" and nothing else, so pin
	# the runner's port to the same value: POSTGRES_PORT is what it reads.
	local port="${PGPORT:-5432}"

	# Socket-only (docker_temp_server_start forces listen_addresses='') and with
	# an hba file that allows nothing but peer-mapped local connections, so
	# nothing outside this container's filesystem can reach the server during
	# the migration window.
	#
	# The shipped pg_hba.conf requires scram-sha-256 for supatype_admin even over
	# the socket, and a restart carries no POSTGRES_PASSWORD -- upstream requires
	# it only to initialise. Peer is what makes this work without one.
	docker_temp_server_start "$@" -c hba_file="$SUPATYPE_MIGRATE_HBA"

	local rc=0
	if ! supatype_can_connect; then
		supatype_warn "cannot connect as '$SUPATYPE_MIGRATION_ROLE'; leaving this cluster alone."
	elif supatype_in_recovery; then
		supatype_note "cluster is in recovery (standby); its schema comes from the primary."
	else
		# The socket, always: a PGHOST inherited from the environment would send
		# the runner and the keyspace setup somewhere that is not the server we
		# just started. The keyspace is set up whether or not the migration
		# succeeded, and the migration's status is what this subshell exits with.
		(
			unset PGHOST POSTGRES_HOST
			status=0
			POSTGRES_PORT="$port" supatype migrate sync || status=$?
			supatype_reconcile_mcp_data_password
			supatype_setup_keyspace
			exit "$status"
		) || rc=$?
	fi

	docker_temp_server_stop

	if [ "$rc" -ne 0 ]; then
		supatype_warn "migration failed (exit $rc); refusing to start."
		supatype_warn "fix the migration, or set SUPATYPE_SKIP_MIGRATIONS=1 to start anyway."
		exit "$rc"
	fi
}

# Mirror _main's argument handling so that we and it agree on what counts as
# "starting the server"; anything else (psql, a shell, --help) we just pass on.
if [ -n "${1-}" ] && [ "${1:0:1}" = '-' ]; then
	set -- postgres "$@"
fi

if [ "${1-}" = 'postgres' ] && ! _pg_want_help "$@"; then
	docker_setup_env
	docker_create_db_directories

	# Before the keyspace conf is written, which names the password file.
	supatype_stage_keyspace_password
	# Before the topics conf is written, which names the certificate copies.
	supatype_stage_topics_tls

	# Before anything starts a server, including the temporary one the migration path below uses:
	# cron.database_name is read at postmaster start and never re-read, and pg_keyspace cannot be
	# loaded at all without being in shared_preload_libraries first.
	supatype_write_cron_database
	supatype_write_topics_conf
	supatype_write_keyspace_conf

	if [ "$(id -u)" = '0' ]; then
		# Same re-exec as the stock entrypoint: the temporary server and psql
		# below have to run as the user that owns the data directory.
		exec gosu postgres "$SUPATYPE_SELF" "$@"
	fi

	if [ -n "${DATABASE_ALREADY_EXISTS:-}" ]; then
		supatype_migrate_existing_cluster "$@"
	fi
fi

exec /usr/local/bin/docker-entrypoint.sh "$@"
