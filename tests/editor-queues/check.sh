#!/bin/sh
# Asserts that Studio's Queues pages can read what they show when they run as the SQL editor's
# login, and that the login can change none of a queue's state.
#
# Studio reads through supatype_sql_editor, which had no grant on the schema a push makes for the
# queues, so every page failed with `permission denied for schema queues`.
#
# The set-up is what a push does, as the role a push connects as on self-host (supatype_admin):
# the extension, then schema queues, then queues.config and each queue's topic and share group.
# It is left in place and is safe to run again, so the same container can be checked before and
# after a restart.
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
as_admin "CREATE SCHEMA IF NOT EXISTS queues" > /dev/null
as_admin "
	CREATE TABLE IF NOT EXISTS queues.config (queue text PRIMARY KEY, visibility interval NOT NULL,
	  attempts int NOT NULL, backoff interval NOT NULL, retention interval NOT NULL,
	  partitions int NOT NULL, handler jsonb);
	REVOKE ALL ON TABLE queues.config FROM PUBLIC;
	INSERT INTO queues.config VALUES ('editor_probe_job', '30 seconds', 3, '0', '1 day', 1, NULL)
	  ON CONFLICT (queue) DO NOTHING;
	DO \$\$
	DECLARE
	  v_group text := format('%I.%s', current_user, 'queues.editor_probe_job');
	  v_message record;
	BEGIN
	  IF to_regclass('queues.editor_probe_job_q') IS NOT NULL THEN
	    RETURN;
	  END IF;
	  PERFORM topic.create_topic('queues.editor_probe_job_q', band_count => 1, min_durability => 'relaxed');
	  PERFORM topic.create_share_group('queues.editor_probe_job', '30 seconds', 3, '0', '1 day');
	  PERFORM topic.share_acquire('queues.editor_probe_job_q', v_group, 'bind', 0);
	END \$\$;" > /dev/null

# One dead letter, then one message waiting and one delayed. Each step commits on its own, since a
# record is received only after the publish that wrote it.
if [ "$(as_admin "SELECT count(*) FROM topic.share_dead WHERE schema_name = 'queues' AND topic = 'editor_probe_job_q'")" = 0 ]; then
	as_admin "SELECT topic.publish('queues.editor_probe_job_q', '{\"n\": 1}')" > /dev/null
	sleep 2
	as_admin "
		DO \$\$
		DECLARE
		  v_group text := format('%I.%s', current_user, 'queues.editor_probe_job');
		  v_message record;
		BEGIN
		  FOR v_message IN SELECT * FROM topic.share_acquire('queues.editor_probe_job_q', v_group, 'probe', 1) LOOP
		    PERFORM topic.share_ack('queues.editor_probe_job_q', v_group, 'probe', jsonb_build_array(
		      jsonb_build_object('band', v_message.band, 'offset', v_message.log_offset, 'kind', 'reject')));
		  END LOOP;
		END \$\$;" > /dev/null
	as_admin "SELECT topic.publish('queues.editor_probe_job_q', '{\"n\": 2}')" > /dev/null
	as_admin "SELECT topic.publish('queues.editor_probe_job_q', '{\"n\": 3}', not_before => now() + interval '1 hour')" > /dev/null
fi

# --- What Studio reads ---
group="schema_name = 'queues' AND topic = 'editor_probe_job_q' AND group_name = 'queues.editor_probe_job'"

reads "every page lists the declared queues, and may read them" "
	SELECT c.queue || ',' || (has_table_privilege(k.oid, 'SELECT')
	    AND (SELECT bool_and(has_table_privilege(to_regclass(t), 'SELECT'))
	      FROM unnest(ARRAY['topic.share_positions', 'topic.share_records', 'topic.share_dead', 'topic.scheduled']) t)
	    AND (pg_has_role(current_user, k.relowner, 'USAGE')
	      OR (SELECT rolsuper OR rolbypassrls FROM pg_roles WHERE rolname = current_user)))
	  FROM queues.config c
	  JOIN pg_class k ON k.oid = to_regclass(format('%I.%I', 'queues', c.queue || '_q'))
	 WHERE c.queue = 'editor_probe_job'" editor_probe_job,true
reads "the messages page reads the queue with its group's state" "
	SELECT count(*) > 0 FROM queues.editor_probe_job_q q
	  LEFT JOIN topic.share_positions p ON p.group_name = 'queues.editor_probe_job' AND p.band = q.band
	  LEFT JOIN topic.share_records r ON r.group_name = 'queues.editor_probe_job' AND r.band = q.band
	    AND r.log_offset = q.log_offset" t
reads "the messages page reads the delayed messages" "
	SELECT count(*) FROM topic.scheduled WHERE schema_name = 'queues' AND topic = 'editor_probe_job_q'" 1
reads "the dead letters page reads the dead letters" "
	SELECT count(*) FROM topic.share_dead WHERE $group" 1

# --- What it may not do ---
refused "the editor cannot change a queue's settings" "UPDATE queues.config SET attempts = 1 WHERE true"
refused "the editor cannot remove a queue from the list" "DELETE FROM queues.config WHERE true"
refused "the editor cannot delete messages from a queue" "DELETE FROM queues.editor_probe_job_q WHERE true"
refused "the editor cannot delete dead letters" "DELETE FROM topic.share_dead WHERE true"

# --- A push by a role that is not a superuser (Supatype Cloud) ---
# The schema's own grants run while that role makes it, so they must neither fail for want of its
# rights nor stop the push. Rolled back.
got=$(docker exec -e PGPASSWORD="${POSTGRES_PASSWORD:-}" -e PGOPTIONS="-c client_min_messages=warning" \
	-i "$container" psql -v ON_ERROR_STOP=1 -U supatype_admin -d "$db" -tAq 2>&1 <<'SQL'
BEGIN;
CREATE ROLE editor_probe_queue_pusher;
SELECT format('GRANT CREATE ON DATABASE %I TO editor_probe_queue_pusher', current_database()) \gexec
ALTER SCHEMA queues RENAME TO queues_moved;
SET LOCAL ROLE editor_probe_queue_pusher;
CREATE SCHEMA queues;
RESET ROLE;
SELECT has_schema_privilege('supatype_sql_editor', 'queues', 'USAGE');
ROLLBACK;
SQL
) || true
if [ "$got" = t ]; then pass "a push by a non-superuser makes schema queues, readable by the editor"; else fail "a push by a non-superuser makes schema queues, readable by the editor (got [$got])"; fi

if [ "$failed" -ne 0 ]; then
	echo "$failed check(s) failed"
	exit 1
fi
echo "all editor Queues checks passed"
