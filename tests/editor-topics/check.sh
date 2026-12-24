#!/bin/sh
# Asserts that Studio's Topics pages can read what they show when they run as the SQL editor's
# login, and that the login can change none of pg_topics' own state.
#
# Studio reads through supatype_sql_editor, which had no grant on pg_topics' catalog or on the
# schema a push makes for the queue tables, so the overview failed with
# `permission denied for view consumer_lag`.
#
# The set-up is what a push does, as the role a push connects as on self-host (supatype_admin):
# the extension, then schema topics, then its tables. It is left in place and is safe to run
# again, so the same container can be checked before and after a restart.
#
# Usage: check.sh <container> [database]
#   The database must be the one pg_topics works in (pg_topics.databases). Needs
#   POSTGRES_PASSWORD in the environment when the container's pg_hba asks for one over the
#   socket. The editor logs in over 127.0.0.1, which asks for a password, so the check gives
#   supatype_sql_editor a throwaway one first, as the host that runs it would give it its own.
set -eu

container=$1
db=${2:-supatype_admin}
failed=0

as_admin() {
	docker exec -e PGPASSWORD="${POSTGRES_PASSWORD:-}" -e PGOPTIONS="-c client_min_messages=warning" \
		-i "$container" psql -v ON_ERROR_STOP=1 -U supatype_admin -d "$db" -tAq -c "$1"
}

login_pw="check-$$-$(date +%s)"
as_admin "ALTER ROLE supatype_sql_editor PASSWORD '$login_pw'" > /dev/null

as_editor() {
	docker exec -e PGPASSWORD="$login_pw" -e PGOPTIONS="-c client_min_messages=warning" -i "$container" \
		psql -v ON_ERROR_STOP=1 -h 127.0.0.1 -U supatype_sql_editor -d "$db" -tAq -c "$1"
}

pass() { echo "ok      $1"; }
fail() { echo "FAIL    $1"; failed=$((failed + 1)); }

# reads <label> <sql> <wanted>
reads() {
	got=$(as_editor "$2" 2>&1) || true
	if [ "$got" = "$3" ]; then pass "$1"; else fail "$1 (expected [$3], got [$got])"; fi
}

# refused <label> <sql>: fails for want of a privilege, not for any other reason.
refused() {
	if got=$(as_editor "$2" 2>&1); then
		fail "$1 (was allowed: [$got])"
	else
		case "$got" in
			*"permission denied"*) pass "$1" ;;
			*) fail "$1 (failed for another reason: [$got])" ;;
		esac
	fi
}

# --- What a push makes ---
as_admin "CREATE EXTENSION IF NOT EXISTS pg_topics" > /dev/null
as_admin "CREATE SCHEMA IF NOT EXISTS topics" > /dev/null
as_admin "
	CREATE TABLE IF NOT EXISTS topics.leases (topic text NOT NULL, group_name text NOT NULL,
	  lease_id uuid, holder text, expires_at timestamptz, PRIMARY KEY (topic, group_name));
	REVOKE ALL ON TABLE topics.leases FROM PUBLIC;
	DO \$\$ BEGIN
	  IF to_regclass('topics.editor_probe_q') IS NULL THEN
	    PERFORM topic.create_topic('topics.editor_probe_q', band_count => 1);
	  END IF;
	END \$\$;" > /dev/null
as_admin "SELECT topic.publish('topics.editor_probe_q', '{\"n\": 1}', 'k')" > /dev/null

# --- A typed table kept in sync. pg_topics puts its queue and error tables beside it. ---
as_admin "
	DO \$\$ BEGIN
	  IF to_regclass('public.editor_probe_orders') IS NULL THEN
	    CREATE TABLE public.editor_probe_orders (id int PRIMARY KEY, total int, event_at timestamptz NOT NULL);
	    ALTER TABLE public.editor_probe_orders OWNER TO supatype_owner;
	    PERFORM topic.attach('public.editor_probe_orders', 'id', band_count => 1);
	  END IF;
	END \$\$;
	TRUNCATE public.editor_probe_orders, public.editor_probe_orders_qe;
	ALTER TABLE public.editor_probe_orders ADD CONSTRAINT editor_probe_total CHECK (total > 0);" > /dev/null
as_admin "SELECT topic.publish('public.editor_probe_orders_q', '{\"id\": 1, \"total\": -1}', '1')" > /dev/null

errors=0
for _ in $(seq 1 30); do
	errors=$(as_admin "SELECT count(*) FROM public.editor_probe_orders_qe")
	[ "$errors" -gt 0 ] && break
	sleep 1
done
if [ "$errors" = 1 ]; then pass "set-up: the refused record is in the error table"; else fail "set-up: the refused record is in the error table (got [$errors])"; fi
as_admin "ALTER TABLE public.editor_probe_orders DROP CONSTRAINT editor_probe_total" > /dev/null

# --- What Studio reads ---
reads "the overview reads topics and their lag" "
	SELECT count(DISTINCT c.topic) FROM topic.topic_config c
	  LEFT JOIN topic.consumer_lag l ON l.schema_name = c.schema_name AND l.topic = c.topic
	 WHERE c.topic IN ('editor_probe_q', 'editor_probe_orders_q')" 2
reads "the groups page reads each band's position" "
	SELECT count(*) FROM topic.topic_band_position WHERE topic = 'editor_probe_q'" 1
reads "the overview reads health" "
	SELECT count(*) FROM topic.health() WHERE topic IN ('editor_probe_q', 'editor_probe_orders_q')" 2
reads "the events page reads a pushed topic's queue" "
	SELECT count(*) > 0 FROM topics.editor_probe_q" t
reads "the groups page reads the leases" "SELECT count(*) FROM topics.leases" 0
reads "the sync errors page reads the error table" "
	SELECT count(*) FROM public.editor_probe_orders_qe" 1
reads "Retry applies the failed record" "
	SELECT retried || ',' || failed FROM topic.retry_errors('public.editor_probe_orders_q')" 1,0

# --- What it may not do ---
refused "the editor cannot change a topic's settings" "UPDATE topic.topic_config SET retention_interval = '1 second' WHERE true"
refused "the editor cannot move a band's position" "UPDATE topic.topic_band_position SET next_offset = 0 WHERE true"
refused "the editor cannot delete events from a queue" "DELETE FROM topics.editor_probe_q WHERE true"
refused "the editor cannot take a lease" "INSERT INTO topics.leases (topic, group_name) VALUES ('t', 'g')"
refused "the editor cannot read who is connected to the listener" "SELECT * FROM topic.listener_status"
reads "the editor is not in pg_monitor" "SELECT pg_has_role('pg_monitor', 'MEMBER')" f

# --- A push by a role that is not a superuser (Supatype Cloud) ---
# The schema's own grants run while that role makes it, so they must neither fail for want of its
# rights nor stop the push. Rolled back.
got=$(docker exec -e PGPASSWORD="${POSTGRES_PASSWORD:-}" -e PGOPTIONS="-c client_min_messages=warning" \
	-i "$container" psql -v ON_ERROR_STOP=1 -U supatype_admin -d "$db" -tAq 2>&1 <<'SQL'
BEGIN;
CREATE ROLE editor_probe_pusher;
SELECT format('GRANT CREATE ON DATABASE %I TO editor_probe_pusher', current_database()) \gexec
ALTER SCHEMA topics RENAME TO topics_moved;
SET LOCAL ROLE editor_probe_pusher;
CREATE SCHEMA topics;
RESET ROLE;
SELECT has_schema_privilege('supatype_sql_editor', 'topics', 'USAGE');
ROLLBACK;
SQL
) || true
if [ "$got" = t ]; then pass "a push by a non-superuser makes schema topics, readable by the editor"; else fail "a push by a non-superuser makes schema topics, readable by the editor (got [$got])"; fi

if [ "$failed" -ne 0 ]; then
	echo "$failed check(s) failed"
	exit 1
fi
echo "all editor Topics checks passed"
