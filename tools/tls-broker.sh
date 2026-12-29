#!/bin/sh
# A throwaway single-node broker with TLS listeners on localhost: SSL on 9094 and SASL_SSL (PLAIN,
# alice/alice-secret) on 9095. It creates a test CA and a P-256 server certificate for localhost
# in DIR; tests trust DIR/ca.pem. Usage: tools/tls-broker.sh DIR [podman|docker]
# KAFKA_IMAGE picks another apache/kafka image (default 3.9.0).
set -eu
dir=${1:?usage: tools/tls-broker.sh DIR [podman|docker]}
engine=${2:-podman}
mkdir -p "$dir"
cd "$dir"

openssl ecparam -name prime256v1 -genkey -noout -out ca-key.ec
openssl pkcs8 -topk8 -nocrypt -in ca-key.ec -out ca-key.pem
openssl req -x509 -new -key ca-key.pem -sha256 -days 30 -subj "/CN=blood-kafka test CA" \
  -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign" -out ca.pem

openssl ecparam -name prime256v1 -genkey -noout -out server-key.ec
openssl pkcs8 -topk8 -nocrypt -in server-key.ec -out server-key.pem
openssl req -new -key server-key.pem -subj "/CN=localhost" -out server.csr
printf 'subjectAltName=DNS:localhost\nbasicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\n' > server.ext
openssl x509 -req -in server.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial -days 30 -sha256 \
  -extfile server.ext -out server-cert.pem
# Kafka's PEM keystore: the private key followed by the certificate chain.
cat server-key.pem server-cert.pem ca.pem > keystore.pem

cat > jaas.conf <<'JAAS'
KafkaServer {
  org.apache.kafka.common.security.plain.PlainLoginModule required
  username="admin" password="admin-secret"
  user_admin="admin-secret"
  user_alice="alice-secret";
};
JAAS
chmod 644 ./*

cat > server.properties <<'PROPS'
node.id=1
process.roles=broker,controller
listeners=SSL://:9094,SASL_SSL://:9095,CONTROLLER://:9096
advertised.listeners=SSL://localhost:9094,SASL_SSL://localhost:9095
listener.security.protocol.map=CONTROLLER:PLAINTEXT,SSL:SSL,SASL_SSL:SASL_SSL
controller.quorum.voters=1@localhost:9096
controller.listener.names=CONTROLLER
inter.broker.listener.name=SSL
ssl.keystore.type=PEM
ssl.keystore.location=/certs/keystore.pem
ssl.truststore.type=PEM
ssl.truststore.location=/certs/ca.pem
sasl.enabled.mechanisms=PLAIN
log.dirs=/tmp/kraft-logs
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
PROPS

"$engine" run -d --name kafka-tls -p 9094:9094 -p 9095:9095 -v "$PWD":/certs:ro \
  -e KAFKA_OPTS="-Djava.security.auth.login.config=/certs/jaas.conf" -e KAFKA_HEAP_OPTS="-Xmx256m -Xms256m" \
  --entrypoint sh "${KAFKA_IMAGE:-docker.io/apache/kafka:3.9.0}" -c \
  "/opt/kafka/bin/kafka-storage.sh format --ignore-formatted -t 5L6g3nShT-eMCtK--X86sw -c /certs/server.properties && exec /opt/kafka/bin/kafka-server-start.sh /certs/server.properties"
