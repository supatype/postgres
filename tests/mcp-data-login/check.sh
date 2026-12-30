#!/bin/sh
# Asserts what the app MCP's data login (supatype_mcp_data) is and is not allowed to become.
#
# The data pool runs project SQL after SET LOCAL ROLE authenticated, so whatever the login can
# switch to, that SQL can too. It must be able to become `authenticated` and nothing else: not
# service_role (which bypasses row security), not anon, not the owner or an admin. It must also not
# be a superuser or BYPASSRLS, and project SQL must not be able to grant it another role.
#
# Usage: check.sh <container> [database]
#   Needs POSTGRES_PASSWORD in the environment when the container's pg_hba asks for one over the
#   socket. The login logs in over 127.0.0.1, which asks for a password, so the check gives
#   supatype_mcp_data a throwaway one first, as the host that runs it would give it its own.
set -eu

container=$1
db=${2:-supatype_admin}
failed=0

as_admin() {
	docker exec -e PGPASSWORD="${POSTGRES_PASSWORD:-}" -e PGOPTIONS="-c client_min_messages=warning" \
		-i "$container" psql -v ON_ERROR_STOP=1 -U supatype_admin -d "$db" -tAq -c "$1"
}

# Loopback asks for a password, so supatype_mcp_data gets a throwaway one for this run.
login_pw="check-$$-$(date +%s)"
as_admin "ALTER ROLE supatype_mcp_data PASSWORD '$login_pw'" > /dev/null || true

as_mcp() {
	docker exec -e PGPASSWORD="$login_pw" -e PGOPTIONS="-c client_min_messages=warning" -i "$container" \
		psql -v ON_ERROR_STOP=1 -h 127.0.0.1 -U supatype_mcp_data -d "$db" -tAq -c "$1"
}

pass() { echo "ok      $1"; }
fail() { echo "FAIL    $1"; failed=$((failed + 1)); }

got=$(as_admin "SELECT rolcanlogin, rolsuper, rolbypassrls, rolinherit, rolcreaterole, rolcreatedb, rolreplication, rolconnlimit
                  FROM pg_roles WHERE rolname = 'supatype_mcp_data'" 2>&1) || true
if [ "$got" = "t|f|f|f|f|f|f|4" ]; then pass "login, not superuser, no bypassrls, noinherit, limit 4"; else fail "role attributes (got [$got])"; fi

got=$(as_admin "SELECT string_agg(g.rolname, ',' ORDER BY g.rolname)
                  FROM pg_auth_members m
                  JOIN pg_roles g ON g.oid = m.roleid
                  JOIN pg_roles r ON r.oid = m.member
                 WHERE r.rolname = 'supatype_mcp_data'" 2>&1) || true
if [ "$got" = "authenticated" ]; then pass "a member of authenticated and nothing else"; else fail "memberships (got [$got])"; fi

got=$(as_admin "SELECT count(*) FROM regexp_split_to_table(current_setting('shared_preload_libraries'), ',\s*') l WHERE l = 'pg_guard'" 2>&1) || true
if [ "$got" = "1" ]; then pass "pg_guard in shared_preload_libraries"; else fail "pg_guard in shared_preload_libraries (got [$got])"; fi

got=$(as_mcp "SELECT current_setting('pg_guard.log_skipped_evtrigs')" 2>&1) || true
if [ "$got" = "off" ]; then pass "pg_guard loaded for the login"; else fail "pg_guard loaded for the login (got [$got])"; fi

# The login can only connect when it has a password or the loopback is trusted; the image trusts it.
if got=$(as_mcp "BEGIN; SET LOCAL ROLE authenticated; SELECT current_user; COMMIT" 2>&1) && echo "$got" | grep -q authenticated; then
	pass "can SET ROLE authenticated"
else
	fail "can SET ROLE authenticated ([$got])"
fi

for target in service_role anon supatype_admin postgres supatype_sql_editor authenticator; do
	if got=$(as_mcp "BEGIN; SET LOCAL ROLE $target; COMMIT" 2>&1); then
		fail "cannot SET ROLE $target (was allowed)"
	else
		pass "cannot SET ROLE $target"
	fi
done

# Inside authenticated, the way back out and sideways is closed as well.
if got=$(as_mcp "BEGIN; SET LOCAL ROLE authenticated; SET LOCAL ROLE service_role; COMMIT" 2>&1); then
	fail "authenticated cannot switch on to service_role (was allowed)"
else
	pass "authenticated cannot switch on to service_role"
fi

# Project SQL cannot give the login another role: the grant is refused for a non-superuser, and
# pg_guard lists the role as reserved.
if got=$(as_mcp "GRANT service_role TO supatype_mcp_data" 2>&1); then
	fail "the login cannot grant itself service_role (was allowed)"
else
	pass "the login cannot grant itself service_role"
fi
if got=$(as_mcp "ALTER ROLE supatype_mcp_data BYPASSRLS" 2>&1); then
	fail "the login cannot alter itself (was allowed)"
else
	pass "the login cannot alter itself"
fi

if [ "$failed" -ne 0 ]; then
	echo "$failed check(s) failed"
	exit 1
fi
echo "all mcp data login checks passed"
