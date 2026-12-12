#!/bin/sh
# Asserts that the image creates the schema the server keeps its integration tables in, and that
# nothing but the owner and service_role can reach it.
#
# The server creates the tables itself, at start, and cannot create the schema: its login has no
# right to. So the image makes the schema, closed to PUBLIC, with USAGE for service_role only.
# anon and authenticated must not be able to use it, or create in it.
#
# Usage: check.sh <container> [database]
#   Runs against a running container of this image. Needs POSTGRES_PASSWORD in the environment
#   when the container's pg_hba asks for one over the socket.
set -eu

container=$1
db=${2:-supatype_admin}
failed=0

# query <sql>: the value of one SQL expression, as supatype_admin.
query() {
	docker exec -e PGPASSWORD="${POSTGRES_PASSWORD:-}" "$container" \
		psql -v ON_ERROR_STOP=1 -h 127.0.0.1 -U supatype_admin -d "$db" -tAq -c "SELECT $1"
}

# expect <label> <expression> <expected output>
expect() {
	if got=$(query "$2" 2>&1) && [ "$got" = "$3" ]; then
		echo "ok      $1"
	else
		echo "FAIL    $1 (expected '$3', got '$got')"
		failed=$((failed + 1))
	fi
}

expect "integrations exists" "to_regnamespace('integrations') IS NOT NULL" "t"
expect "integrations is owned by the image's admin role" "nspowner::regrole::text FROM pg_namespace WHERE nspname = 'integrations'" "supatype_admin"
expect "the owner can create in integrations" "has_schema_privilege('supatype_admin', 'integrations', 'CREATE')" "t"
expect "service_role has USAGE on integrations" "has_schema_privilege('service_role', 'integrations', 'USAGE')" "t"
expect "service_role has no CREATE on integrations" "has_schema_privilege('service_role', 'integrations', 'CREATE')" "f"

for role in anon authenticated; do
	expect "$role has no USAGE on integrations" "has_schema_privilege('$role', 'integrations', 'USAGE')" "f"
	expect "$role has no CREATE on integrations" "has_schema_privilege('$role', 'integrations', 'CREATE')" "f"
done

# PUBLIC holds nothing: no ACL entry for grantee 0.
expect "PUBLIC has no right on integrations" \
	"NOT EXISTS (SELECT 1 FROM pg_namespace n, aclexplode(n.nspacl) a WHERE n.nspname = 'integrations' AND a.grantee = 0)" "t"

if [ "$failed" -ne 0 ]; then
	echo "$failed check(s) failed"
	exit 1
fi
echo "all integrations schema checks passed"
