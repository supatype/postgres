#!/bin/sh
# Asserts that a standby cut off from its primary stops its server when the primary answers again.
#
# While a standby is away the primary confirms commits alone. A failover manager that takes the standby
# back as soon as it answers can promote it before it has caught up, and those commits are lost. A
# manager checks a standby that starts, so pg_topics.standby_restart_after makes one that was away start
# again. Docker stands in for the manager here: the container ends, and nothing starts it.
#
# What it proves, on the image as built, with a real streaming standby:
#   - A short cut leaves the standby running, and it streams again.
#   - A primary that is gone leaves the standby running: it has to be there to be promoted.
#   - After a long cut the standby stops, and says why.
#   - Started again it catches up, and is promoted without stopping.
#
# Usage: check.sh <image> [container-name-prefix]
#   Starts and removes its own containers, volume and network, named <prefix>*. Publishes no port.
set -eu

image=$1
name=${2:-pgtopics-standby}
primary=$name-primary
standby=$name-standby
failed=0
# The setting under test, in seconds.
limit=10

cleanup() {
	docker rm -f -v "$standby" "$primary" > /dev/null 2>&1 || true
	docker volume rm "$name" > /dev/null 2>&1 || true
	docker network rm "$name" > /dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

ok() { echo "ok      $1"; }
fail() { echo "FAIL    $1"; failed=$((failed + 1)); }

# expect <label> <got> <wanted>
expect() {
	if [ "$2" = "$3" ]; then ok "$1 ($2)"; else fail "$1 (expected [$3], got [$2])"; fi
}

# sql <container> <query>, as the superuser.
sql() {
	docker exec -e PGPASSWORD=testpassword "$1" \
		psql -v ON_ERROR_STOP=1 -h 127.0.0.1 -U supatype_admin -d postgres -tAqc "$2"
}

# wait_for <seconds> <wanted> <command...>: until the command prints that. Fails when the time is up.
wait_for() {
	left=$1
	wanted=$2
	shift 2
	while [ "$left" -gt 0 ]; do
		[ "$("$@" 2> /dev/null)" = "$wanted" ] && return 0
		sleep 1
		left=$((left - 1))
	done
	return 1
}

running() { docker inspect -f '{{.State.Running}}' "$standby"; }
streams="SELECT count(*) FROM pg_stat_wal_receiver WHERE status = 'streaming'"
caught_up="SELECT count(*) FROM pg_stat_replication WHERE replay_lsn = pg_current_wal_flush_lsn()"

docker network create "$name" > /dev/null
docker run -d --name "$primary" --network "$name" -e POSTGRES_PASSWORD=testpassword "$image" > /dev/null
wait_for 180 "accepting" sh -c "docker exec $primary pg_isready -h 127.0.0.1 -q && echo accepting" ||
	fail "the primary never accepted TCP"
sql "$primary" "CREATE ROLE copier LOGIN REPLICATION PASSWORD 'testpassword'"
hba=$(sql "$primary" "SHOW hba_file")
docker exec -u root "$primary" sh -c "echo 'host replication copier all scram-sha-256' >> $hba"
sql "$primary" "SELECT pg_reload_conf()" > /dev/null

docker volume create "$name" > /dev/null
docker run --rm --network "$name" -v "$name:/copy" --entrypoint sh "$image" -c "
	chown postgres /copy && chmod 700 /copy &&
	PGPASSWORD=testpassword gosu postgres pg_basebackup -h $primary -U copier -D /copy -R -X stream"
docker run -d --name "$standby" --network "$name" -v "$name:/copy" --entrypoint gosu "$image" \
	postgres postgres -D /copy -c config_file=/etc/postgresql/postgresql.conf -c data_directory=/copy \
	-c pg_topics.standby_restart_after="$limit" -c wal_receiver_timeout=2s -c wal_retrieve_retry_interval=1s > /dev/null
if wait_for 60 1 sql "$standby" "$streams"; then ok "the standby streams"; else fail "the standby never streamed"; fi
sleep 3

docker network disconnect "$name" "$standby"
sleep 4
docker network connect "$name" "$standby"
if wait_for 30 1 sql "$standby" "$streams"; then ok "it streams again after a short cut"; else fail "it never streamed after a short cut"; fi
sleep 3
expect "a short cut does not stop it" "$(running)" true

docker stop "$primary" > /dev/null
sleep $((limit * 2))
expect "a primary that is gone does not stop it" "$(running)" true
docker start "$primary" > /dev/null
if wait_for 60 false running; then ok "it stops when the primary answers again"; else fail "it still runs after the primary came back"; fi
expect "the log says why" "$(docker logs "$standby" 2>&1 | grep -c 'the primary answers again')" 1

docker start "$standby" > /dev/null
wait_for 60 1 sql "$standby" "$streams" || fail "it never streamed after its restart"
sql "$primary" "CREATE TABLE after_restart AS SELECT 1 AS n"
if wait_for 30 1 sql "$primary" "$caught_up"; then ok "started again, it catches up"; else fail "it never caught up"; fi
expect "it has what the primary wrote" "$(sql "$standby" "SELECT n FROM after_restart")" 1

docker stop "$primary" > /dev/null
sql "$standby" "SELECT pg_promote()" > /dev/null
docker start "$primary" > /dev/null
sleep $((limit * 2))
expect "promoted, it keeps running" "$(running) $(sql "$standby" "SELECT pg_is_in_recovery()")" "true f"

if [ "$failed" -ne 0 ]; then
	echo "$failed check(s) failed"
	docker logs "$standby" 2>&1 | tail -20
	exit 1
fi
echo "all pg_topics standby restart checks passed"
