#!/bin/sh
# Asserts that an existing cluster gets supatype_mcp_data's password from SUPATYPE_MCP_DATA_PASSWORD on
# its next start, whatever runs the image (compose up, dev, an operator).
#
# The role is created by a migration with no password, and the bootstrap script that sets one runs only
# on a first boot. So the case that matters is a volume made BEFORE the variable was given: the role
# exists with no password, the image starts again with the variable set, and the login must work.
#
# Steps, on one named volume:
#   1. first boot without the variable: the role exists and has no password (red: it cannot log in);
#   2. start again on the same volume with the variable: the login works with that password (green),
#      and a wrong password does not;
#   3. the password is in no server log line.
#
# Usage: check.sh <image> [name-prefix]
#   Containers and the volume are named <prefix>-a, <prefix>-b and <prefix>-vol, and removed at the end.
#   The login is tried over the container's own non-loopback address, because the image's pg_hba trusts
#   the loopback and a password would not be checked there.
set -eu

image=$1
prefix=${2:-p3pg-pw}
vol="$prefix-vol"
secret="mcp-data-secret-$$"
failed=0

pass() { echo "ok      $1"; }
fail() { echo "FAIL    $1"; failed=$((failed + 1)); }

cleanup() {
	docker rm -f "$prefix-a" "$prefix-b" > /dev/null 2>&1 || true
	docker volume rm "$vol" > /dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

wait_ready() {
	for _ in $(seq 1 90); do
		docker exec "$1" pg_isready -h 127.0.0.1 -U supatype_admin -q 2> /dev/null && return 0
		sleep 2
	done
	return 1
}

# Tries to log in as the data login over the container's own address, with the given password.
login() {
	docker exec -e PGPASSWORD="$2" -e PGCONNECT_TIMEOUT=5 "$1" sh -c \
		'psql -h "$(hostname -i | cut -d" " -f1)" -U supatype_mcp_data -d supatype_admin -tAqc "SELECT current_user"' 2>&1
}

docker run -d --name "$prefix-a" -v "$vol":/var/lib/postgresql/data \
	-e POSTGRES_PASSWORD=testpassword -e SUPATYPE_SQL_EDITOR_PASSWORD=editorpassword "$image" > /dev/null
wait_ready "$prefix-a" || { echo "FAIL    first boot never became ready"; exit 1; }

has_password=$(docker exec -e PGPASSWORD=testpassword "$prefix-a" psql -U supatype_admin -d supatype_admin -tAc \
	"SELECT rolpassword IS NOT NULL FROM pg_authid WHERE rolname = 'supatype_mcp_data'")
if [ "$has_password" = "f" ]; then pass "before: the role exists with no password"; else fail "before: the role exists with no password (got [$has_password])"; fi
if got=$(login "$prefix-a" "$secret") && [ "$got" = "supatype_mcp_data" ]; then
	fail "before: the login must not work without a password (it did)"
else
	pass "before: the login does not work"
fi
docker stop "$prefix-a" > /dev/null

docker run -d --name "$prefix-b" -v "$vol":/var/lib/postgresql/data \
	-e SUPATYPE_MCP_DATA_PASSWORD="$secret" "$image" > /dev/null
wait_ready "$prefix-b" || { echo "FAIL    second start never became ready"; exit 1; }

if got=$(login "$prefix-b" "$secret") && [ "$got" = "supatype_mcp_data" ]; then
	pass "after: the login works with the password from the variable"
else
	fail "after: the login works with the password from the variable ([$got])"
fi
if got=$(login "$prefix-b" "not-the-password"); then
	fail "after: a wrong password must be refused (it was accepted)"
else
	pass "after: a wrong password is refused"
fi
if docker logs "$prefix-b" 2>&1 | grep -q "$secret"; then fail "the password is in the server log"; else pass "the password is in no log line"; fi

if [ "$failed" -ne 0 ]; then
	echo "$failed check(s) failed"
	exit 1
fi
echo "all mcp data password checks passed"
