#!/bin/sh
# A throwaway single-node broker that only accepts SASL_PLAINTEXT on localhost:9093, with PLAIN,
# SCRAM-SHA-256, SCRAM-SHA-512 and OAUTHBEARER. Test users: admin/admin-secret (PLAIN) and
# alice/alice-secret (PLAIN and SCRAM). OAUTHBEARER takes Kafka's unsecured tokens (an unsigned JWT,
# alg none, with `sub` and `exp`) and ends each session after 10 s, so clients must re-authenticate
# (KIP-368). Usage: tools/sasl-broker.sh [podman|docker]
# KAFKA_IMAGE picks another apache/kafka image (default 3.9.0).
set -eu
engine=${1:-podman}
dir=$(mktemp -d)
# mktemp makes it 700: the broker runs as another user and has to read it.
chmod 755 "$dir"
cat > "$dir/jaas.conf" <<'JAAS'
KafkaServer {
  org.apache.kafka.common.security.plain.PlainLoginModule required
  username="admin" password="admin-secret"
  user_admin="admin-secret"
  user_alice="alice-secret";
  // Loading this module is what registers the broker's SCRAM SASL server.
  org.apache.kafka.common.security.scram.ScramLoginModule required;
};
JAAS
cat > "$dir/admin.properties" <<'PROPS'
security.protocol=SASL_PLAINTEXT
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="admin" password="admin-secret";
PROPS
"$engine" run -d --name kafka-sasl -p 9093:9093 -v "$dir":/sasl:ro \
  -e CLUSTER_ID=4L6g3nShT-eMCtK--X86sw \
  -e KAFKA_OPTS="-Djava.security.auth.login.config=/sasl/jaas.conf" -e KAFKA_HEAP_OPTS="-Xmx256m -Xms256m" \
  -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_LISTENERS=SASL_PLAINTEXT://:9093,CONTROLLER://:9094 \
  -e KAFKA_ADVERTISED_LISTENERS=SASL_PLAINTEXT://localhost:9093 \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,SASL_PLAINTEXT:SASL_PLAINTEXT \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9094 -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_INTER_BROKER_LISTENER_NAME=SASL_PLAINTEXT \
  -e KAFKA_SASL_ENABLED_MECHANISMS=PLAIN,SCRAM-SHA-256,SCRAM-SHA-512,OAUTHBEARER -e KAFKA_SASL_MECHANISM_INTER_BROKER_PROTOCOL=PLAIN \
  -e KAFKA_LISTENER_NAME_SASL__PLAINTEXT_OAUTHBEARER_SASL_JAAS_CONFIG="org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required unsecuredLoginStringClaim_sub=\"admin\";" \
  -e KAFKA_LISTENER_NAME_SASL__PLAINTEXT_OAUTHBEARER_CONNECTIONS_MAX_REAUTH_MS=10000 \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
  "${KAFKA_IMAGE:-docker.io/apache/kafka:3.9.0}"
# SCRAM credentials live in the cluster metadata, so add them once the broker answers
# (one mechanism per request: Kafka refuses two changes to one user at once).
add_scram() {
  "$engine" exec kafka-sasl /opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:9093 \
    --command-config /sasl/admin.properties --alter --entity-type users --entity-name alice \
    --add-config "$1=[password=alice-secret]" >/dev/null 2>&1
}
for _ in $(seq 1 30); do
  if add_scram SCRAM-SHA-256; then
    add_scram SCRAM-SHA-512
    exit 0
  fi
  sleep 2
done
echo "the broker did not come up to take the SCRAM users" >&2
exit 1
