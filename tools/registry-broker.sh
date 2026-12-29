#!/bin/sh
# A throwaway broker on localhost:9092 and a Confluent Schema Registry on localhost:8081, in one pod
# so the registry reaches the broker as localhost. Usage: tools/registry-broker.sh
# Remove with: podman pod rm -f kafka-avro
set -eu
podman pod create --name kafka-avro -p 9092:9092 -p 8081:8081
podman run -d --pod kafka-avro --name kafka-avro-broker -e KAFKA_HEAP_OPTS="-Xmx256m -Xms256m" \
  docker.io/apache/kafka:3.9.0
podman run -d --pod kafka-avro --name kafka-avro-registry \
  -e SCHEMA_REGISTRY_HOST_NAME=localhost -e SCHEMA_REGISTRY_LISTENERS=http://0.0.0.0:8081 \
  -e SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS=PLAINTEXT://localhost:9092 \
  -e SCHEMA_REGISTRY_HEAP_OPTS="-Xmx160m -Xms160m" \
  docker.io/confluentinc/cp-schema-registry:7.7.1
until curl -sf localhost:8081/subjects >/dev/null; do sleep 2; done
echo "registry up on http://localhost:8081"
