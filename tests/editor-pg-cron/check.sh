#!/bin/sh
# Asserts that Studio's SQL editor can schedule a pg_cron job, that the job runs as the editor,
# and that the editor cannot remove a job another role scheduled.
#
# On Supatype Cloud the SQL editor is the only way into a project's database, so without USAGE on
# schema cron a project there could not schedule anything: `cron.schedule` failed with
# `permission denied for schema cron`.
#
# Usage: check.sh <container> [database]
#   The database must be the one pg_cron schedules from (cron.database_name). Needs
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

# Loopback asks for a password, so supatype_sql_editor gets a throwaway one for this run.
login_pw="check-$$-$(date +%s)"
as_admin "ALTER ROLE supatype_sql_editor PASSWORD '$login_pw'" > /dev/null || true

as_editor() {
	docker exec -e PGPASSWORD="$login_pw" -e PGOPTIONS="-c client_min_messages=warning" -i "$container" \
		psql -v ON_ERROR_STOP=1 -h 127.0.0.1 -U supatype_sql_editor -d "$db" -tAq -c "$1"
}

pass() { echo "ok      $1"; }
fail() { echo "FAIL    $1"; failed=$((failed + 1)); }

cleanup() {
	as_admin "SELECT cron.unschedule(jobid) FROM cron.job WHERE jobname IN ('editor_cron_probe', 'editor_cron_admin_probe');
	          DROP TABLE IF EXISTS public.editor_cron_runs" > /dev/null 2>&1 || true
}
cleanup

if got=$(as_editor "CREATE TABLE public.editor_cron_runs (at timestamptz DEFAULT now());
	SELECT cron.schedule('editor_cron_probe', '1 seconds', 'INSERT INTO public.editor_cron_runs DEFAULT VALUES')" 2>&1); then
	pass "editor schedules a job"
else
	fail "editor schedules a job ([$got])"
fi

got=$(as_admin "SELECT username FROM cron.job WHERE jobname = 'editor_cron_probe'" 2>&1) || true
if [ "$got" = "supatype_sql_editor" ]; then pass "the job runs as the editor"; else fail "the job runs as the editor (got [$got])"; fi

runs=0
for _ in $(seq 1 20); do
	runs=$(as_admin "SELECT count(*) FROM public.editor_cron_runs" 2>/dev/null || echo 0)
	[ "$runs" -gt 0 ] && break
	sleep 1
done
if [ "$runs" -gt 0 ]; then pass "the job ran ($runs runs)"; else fail "the job ran (no runs in 20 seconds)"; fi

# The job runs every second, so its newest run can still be in progress: read the newest
# one that has finished, and give the first run a moment to record its end.
got=""
for _ in $(seq 1 10); do
	got=$(as_editor "SELECT status FROM cron.job_run_details d JOIN cron.job j USING (jobid) WHERE j.jobname = 'editor_cron_probe' AND d.status IN ('succeeded', 'failed') ORDER BY runid DESC LIMIT 1" 2>&1) || true
	[ -n "$got" ] && break
	sleep 1
done
if [ "$got" = "succeeded" ]; then pass "the editor reads its job's run history"; else fail "the editor reads its job's run history (got [$got])"; fi

as_admin "SELECT cron.schedule('editor_cron_admin_probe', '0 3 * * *', 'SELECT 1')" > /dev/null
if got=$(as_editor "SELECT cron.unschedule('editor_cron_admin_probe')" 2>&1); then
	fail "editor cannot remove the admin's job (was allowed: [$got])"
else
	pass "editor cannot remove the admin's job"
fi

if got=$(as_editor "SELECT cron.unschedule('editor_cron_probe')" 2>&1) && [ "$got" = "t" ]; then
	pass "editor removes its own job"
else
	fail "editor removes its own job ([$got])"
fi

cleanup

if [ "$failed" -ne 0 ]; then
	echo "$failed check(s) failed"
	exit 1
fi
echo "all editor pg_cron checks passed"
