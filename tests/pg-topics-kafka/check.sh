#!/bin/sh
# Asserts that the image's Kafka listener, switched on from SUPATYPE_TOPICS_*, admits a stock Kafka
# client only over TLS and only with a Postgres role's own password.
#
# What it proves, on the image as built:
#   1. SUPATYPE_TOPICS_PORT with a certificate pair turns the listener on at that port. The key is
#      mounted root-owned and 0600, as a host bind mount often is, and the listener still reads it.
#   2. The Java Kafka client (the one the extension's client matrix tests) produces and consumes over
#      SASL_SSL as a role with its password, verifying the server against the CA that signed it.
#   3. The same client with a wrong password is refused, and nothing it sent reaches the topic.
#   4. A client that skips TLS gets nothing.
#   5. Loopback no longer trusts: a connection to 127.0.0.1 without a password is refused. The
#      listener logs in over 127.0.0.1 as the client's role and refuses a trust login, so with the
#      old trust line case 2 fails too.
#   6. A port with no certificate stops the container at start, saying why, rather than starting a
#      server whose listener can never open.
#
# Usage: check.sh <image> [container-name-prefix]
#   Starts and removes its own containers and volume, all named after the prefix. Publishes no port
#   on the host: the client runs in the server container's network namespace.
set -eu

image=$1
name=${2:-pgtopics-kafka-check}
nocert="$name-nocert"
tls="$name-tls"
db=topicsdb
port=9092
role=kafka_app
password='right-pass'
kafka=confluentinc/cp-kafka:7.7.1
failed=0

cleanup() {
	docker rm -f -v "$name" "$nocert" > /dev/null 2>&1 || true
	docker volume rm "$tls" > /dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

ok() { echo "ok      $1"; }
fail() { echo "FAIL    $1"; failed=$((failed + 1)); }

# expect <label> <got> <wanted>
expect() {
	if [ "$2" = "$3" ]; then ok "$1 ($2)"; else fail "$1 (expected [$3], got [$2])"; fi
}

sql() {
	docker exec -e PGPASSWORD=testpassword -i "$name" \
		psql -v ON_ERROR_STOP=1 -U supatype_admin -d "$db" -tAq -c "$1"
}

# A CA and a server certificate it signs for localhost, as the CLI makes for local dev, written to a
# volume with the key root-owned and 0600. Client configs for each case go beside them.
make_tls() {
	docker volume create "$tls" > /dev/null
	docker run --rm -v "$tls:/tls" --entrypoint bash \
		-e GOOD="$(client_props SASL_SSL "$password")" -e BAD="$(client_props SASL_SSL wrong-pass)" \
		-e PLAIN="$(client_props SASL_PLAINTEXT "$password")" "$image" -ec '
		cd /tls
		openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=ci-topics-ca \
			-keyout ca.key -out ca.crt 2> /dev/null
		openssl req -newkey rsa:2048 -nodes -subj /CN=localhost \
			-keyout server.key -out server.csr 2> /dev/null
		printf "subjectAltName=DNS:localhost,IP:127.0.0.1\n" > san.ext
		openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 2 \
			-extfile san.ext -out server.crt 2> /dev/null
		chown root:root server.key
		chmod 600 server.key
		rm ca.key server.csr san.ext
		printf "%s\n" "$GOOD" > good.properties
		printf "%s\n" "$BAD" > bad.properties
		printf "%s\n" "$PLAIN" > plain.properties'
}

# client_props <security protocol> <password>: a Kafka client config for $role.
client_props() {
	printf '%s\n' "security.protocol=$1" 'sasl.mechanism=PLAIN' \
		"sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username=\"$role\" password=\"$2\";" \
		'ssl.truststore.type=PEM' 'ssl.truststore.location=/tls/ca.crt'
}

# kafka <command> [args...]: a Kafka tool in the server's network namespace, so localhost:9092 is
# the listener and the advertised host localhost resolves to it. Bounded, because a client that is
# refused may retry until it is stopped.
kafka() {
	timeout 120 docker run --rm -i --network "container:$name" -v "$tls:/tls:ro" "$kafka" "$@"
}

wait_ready() {
	for _ in $(seq 1 90); do
		docker exec "$name" pg_isready -h 127.0.0.1 -U supatype_admin -d postgres -q 2> /dev/null && return 0
		sleep 2
	done
	return 1
}

wait_listening() {
	for _ in $(seq 1 30); do
		docker exec "$name" bash -c "exec 3<>/dev/tcp/127.0.0.1/$port" 2> /dev/null && return 0
		sleep 1
	done
	return 1
}

make_tls

docker run -d --name "$name" -v "$tls:/tls:ro" \
	-e POSTGRES_PASSWORD=testpassword -e POSTGRES_DB="$db" \
	-e SUPATYPE_TOPICS_PORT="$port" -e SUPATYPE_TOPICS_ADVERTISED_HOST=localhost \
	-e SUPATYPE_TOPICS_TLS_CERT_FILE=/tls/server.crt -e SUPATYPE_TOPICS_TLS_KEY_FILE=/tls/server.key \
	"$image" > /dev/null
if wait_ready; then ok "server accepts TCP"; else fail "server never accepted TCP"; fi

# 1. The listener is on.
expect "pg_topics.port is the one asked for" "$(sql "SHOW pg_topics.port" 2>&1)" "$port"
expect "pg_topics.advertised_host is the one asked for" "$(sql "SHOW pg_topics.advertised_host" 2>&1)" localhost
if wait_listening; then ok "the listener accepts TCP on $port"; else fail "nothing listens on $port"; fi

sql "CREATE EXTENSION IF NOT EXISTS pg_topics;
     CREATE ROLE $role LOGIN PASSWORD '$password';
     SELECT topic.create_topic('public.ci_q', band_count => 1);
     SELECT topic.grant_publish('public.ci_q', '$role');
     SELECT topic.grant_consume('public.ci_q', '$role');" > /dev/null

# 2. A role and its password, over TLS, produce and consume.
out=$(printf '%s\n' 'k1:{"n":1}' | kafka kafka-console-producer --bootstrap-server "localhost:$port" \
	--topic public.ci_q --producer.config /tls/good.properties \
	--property parse.key=true --property key.separator=: 2>&1) || true
published=$(sql "SELECT count(*) FROM public.ci_q WHERE value->>'n' = '1'" 2>&1)
expect "the role's password publishes over TLS" "$published" 1
[ "$published" = 1 ] || echo "$out" | tail -5

got=$(kafka kafka-console-consumer --bootstrap-server "localhost:$port" --topic public.ci_q \
	--consumer.config /tls/good.properties --group ci.kafka --from-beginning \
	--max-messages 1 --timeout-ms 60000 2> /dev/null) || true
expect "the role's password consumes over TLS" "$got" '{"n": 1}'

# 3. A wrong password is refused, and its record goes nowhere.
out=$(printf '%s\n' 'k2:{"n":2}' | kafka kafka-console-producer --bootstrap-server "localhost:$port" \
	--topic public.ci_q --producer.config /tls/bad.properties \
	--property parse.key=true --property key.separator=: 2>&1) || true
case "$out" in
	*SaslAuthenticationException*|*"Authentication failed"*) ok "a wrong password is refused" ;;
	*) fail "a wrong password is refused (no authentication error in: $(echo "$out" | tail -3))" ;;
esac
expect "the refused record never reached the topic" \
	"$(sql "SELECT count(*) FROM public.ci_q WHERE value->>'n' = '2'" 2>&1)" 0

# 4. Plain text gets no answer a Kafka client can use.
out=$(kafka kafka-topics --bootstrap-server "localhost:$port" --command-config /tls/plain.properties \
	--list < /dev/null 2>&1) && rc=0 || rc=$?
case "$out" in
	*public.ci_q*) fail "a client without TLS listed the topics" ;;
	*) if [ "$rc" -ne 0 ]; then ok "a client without TLS gets nothing (exit $rc)"; else fail "a client without TLS exited 0"; fi ;;
esac

# 5. Loopback asks for a password.
out=$(docker exec "$name" psql -h 127.0.0.1 -U "$role" -d "$db" --no-password -tAc 'SELECT 1' 2>&1) || true
case "$out" in
	*"no password supplied"*|*"password authentication failed"*) ok "127.0.0.1 asks for a password" ;;
	*) fail "127.0.0.1 asks for a password (got [$out])" ;;
esac
expect "the listener never saw a trust login" \
	"$(docker logs "$name" 2>&1 | grep -c 'did not use a password method' || true)" 0

# 6. A port with no certificate stops the container.
docker run -d --name "$nocert" -e POSTGRES_PASSWORD=testpassword -e SUPATYPE_TOPICS_PORT="$port" \
	"$image" > /dev/null
for _ in $(seq 1 30); do
	[ "$(docker inspect -f '{{.State.Running}}' "$nocert")" = false ] && break
	sleep 1
done
expect "a port with no certificate stops the container" \
	"$(docker inspect -f '{{.State.Running}} {{.State.ExitCode}}' "$nocert")" "false 1"
case "$(docker logs "$nocert" 2>&1)" in
	*SUPATYPE_TOPICS_TLS_CERT_FILE*) ok "and says which setting is missing" ;;
	*) fail "and says which setting is missing" ;;
esac

if [ "$failed" -ne 0 ]; then
	echo "$failed check(s) failed"
	docker logs "$name" 2>&1 | grep -i -E 'topics|listener|FATAL' | tail -20
	exit 1
fi
echo "all pg_topics Kafka listener checks passed"
