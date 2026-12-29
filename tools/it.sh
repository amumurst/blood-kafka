#!/usr/bin/env bash
# Runs the integration tests against throwaway podman containers, one target at a time, and removes
# the containers when it finishes or is interrupted.
#
#   tools/it.sh [broker|java|sasl|tls|registry|acl|all] [--kafka VERSION]
#
# broker    a plain broker on localhost:9092: `blood test --tag broker`, after the Java transactional
#           producer (tools/java-reference/txn-producer.scala) wrote the read_committed topic.
# java      a plain broker and two Java consumer-group members (range, cooperative-sticky), and on 4.0 and later a
#           third with group.protocol=consumer (group-member-848.scala): `blood test --tag java`.
# sasl      tools/sasl-broker.sh (SASL_PLAINTEXT on 9093) and a mock OIDC token endpoint
#           (tools/oidc-token-endpoint.scala, localhost:8090 or KAFKA_IT_OIDC_PORT): `blood test --tag sasl`.
# tls       tools/tls-broker.sh (SSL on 9094, SASL_SSL on 9095): `blood test --tag tls`.
# registry  tools/registry-broker.sh (broker 9092, Schema Registry 8081): `blood test --tag registry`,
#           then Confluent's Java serializers (avro-write-java.scala) and `blood test --tag java-avro`.
# acl       a plain broker on localhost:9092 with Kafka's StandardAuthorizer, where the client (User:ANONYMOUS
#           on PLAINTEXT) is a super user: `blood test --tag acl`.
# all       every target above, in turn (the default). Exits non-zero if any failed.
#
# --kafka VERSION picks the broker (default 3.9.0). 3.7 and later use the apache/kafka image in KRaft
# mode, for every target. Older versions (2.1 to 3.6) use Confluent's cp-kafka image of that Kafka
# version with a small ZooKeeper next to it, for `broker` and `java` only. Those images are amd64: on
# Apple silicon podman emulates them, which is slow.
#
# Each run uses its own topic names (KAFKA_IT_RUN, a timestamp), so reruns against a broker that is
# still up don't see an earlier run's records. Brokers get a 256 MiB heap, so one fits a 1 GiB podman
# VM; never two at once.
#
# Needs podman, scala-cli as `scala`, and blood on PATH (or in ~/.blood/bin).
set -uo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root" || exit 2
command -v blood >/dev/null || PATH="$HOME/.blood/bin:$PATH"

usage() {
    echo "usage: tools/it.sh [broker|java|sasl|tls|registry|acl|all] [--kafka VERSION]" >&2
    exit 2
}

target=all
version=3.9.0
while [ $# -gt 0 ]; do
    case $1 in
        broker | java | sasl | tls | registry | acl | all) target=$1 ;;
        --kafka)
            [ $# -ge 2 ] || usage
            version=$2
            shift
            ;;
        -h | --help) usage ;;
        *) usage ;;
    esac
    shift
done

# Kafka VERSION as major.minor.patch, and which image runs it.
case $version in
    *.*.*) ;;
    *.*) version="$version.0" ;;
    *) usage ;;
esac
major=${version%%.*}
rest=${version#*.}
minor=${rest%%.*}
if [ "$major" -gt 3 ] || { [ "$major" -eq 3 ] && [ "$minor" -ge 7 ]; }; then
    flavour=kraft
    image="docker.io/apache/kafka:$version"
else
    # Confluent Platform release for each Kafka release before apache/kafka images existed.
    case "$major.$minor" in
        2.1) cp=5.1.0 ;; 2.2) cp=5.2.0 ;; 2.3) cp=5.3.0 ;; 2.4) cp=5.4.0 ;; 2.5) cp=5.5.0 ;;
        2.6) cp=6.0.0 ;; 2.7) cp=6.1.0 ;; 2.8) cp=6.2.0 ;;
        3.0) cp=7.0.0 ;; 3.1) cp=7.1.0 ;; 3.2) cp=7.2.0 ;; 3.3) cp=7.3.0 ;; 3.4) cp=7.4.0 ;;
        3.5) cp=7.5.0 ;; 3.6) cp=7.6.0 ;;
        *)
            echo "no broker image for Kafka $version (2.1 and later)" >&2
            exit 2
            ;;
    esac
    flavour=zookeeper
    image="docker.io/confluentinc/cp-kafka:$cp"
fi

run=$(date +%s)
heap="-Xmx256m -Xms256m"

# What to remove when a target ends: containers, pods, background processes, directories.
containers=()
pods=()
pids=()
dirs=()

teardown() {
    local x
    # scala-cli runs the JVM as a child: stop it too.
    for x in ${pids[@]+"${pids[@]}"}; do
        pkill -P "$x" 2>/dev/null
        kill "$x" 2>/dev/null
    done
    for x in ${containers[@]+"${containers[@]}"}; do podman rm -f "$x" >/dev/null 2>&1; done
    for x in ${pods[@]+"${pods[@]}"}; do podman pod rm -f "$x" >/dev/null 2>&1; done
    for x in ${dirs[@]+"${dirs[@]}"}; do rm -rf "$x"; done
    containers=()
    pods=()
    pids=()
    dirs=()
}
trap teardown EXIT
trap 'exit 130' INT TERM

# Refuses to start if a container or pod of that name exists: it may be someone else's.
free_name() {
    if podman container exists "$1" 2>/dev/null || podman pod exists "$1" 2>/dev/null; then
        echo "a container or pod named $1 already exists; remove it first (podman rm -f $1)" >&2
        return 1
    fi
}

# wait_for WHAT TRIES CMD...: runs CMD every 2 s until it succeeds, at most TRIES times.
wait_for() {
    local what=$1 tries=$2
    shift 2
    for _ in $(seq 1 "$tries"); do
        if "$@" >/dev/null 2>&1; then
            echo "  $what is ready"
            return 0
        fi
        sleep 2
    done
    echo "  $what did not become ready in $((tries * 2)) s" >&2
    return 1
}

# The plain broker on localhost:9092: container kafka-it (KRaft) or pod kafka-it (ZooKeeper).
broker_container=kafka-it

kafka_cli() {
    local tool=$1
    shift
    if [ "$flavour" = kraft ]; then
        podman exec "$broker_container" "/opt/kafka/bin/$tool.sh" "$@"
    else
        podman exec "$broker_container" "$tool" "$@"
    fi
}

broker_answers() {
    kafka_cli kafka-broker-api-versions --bootstrap-server localhost:9092
}

create_topic() {
    local topic=$1 partitions=$2
    if [ "$flavour" = zookeeper ] && [ "$major" -eq 2 ]; then
        kafka_cli kafka-topics --zookeeper localhost:2181 --create --topic "$topic" --partitions "$partitions" --replication-factor 1
    else
        kafka_cli kafka-topics --bootstrap-server localhost:9092 --create --topic "$topic" --partitions "$partitions" --replication-factor 1
    fi
}

start_broker() {
    echo "starting Kafka $version ($image)"
    if [ "$flavour" = kraft ]; then
        free_name kafka-it || return 1
        broker_container=kafka-it
        containers+=(kafka-it)
        podman run -d --name kafka-it -p 9092:9092 -e KAFKA_HEAP_OPTS="$heap" "$image" >/dev/null || return 1
    else
        free_name kafka-it || return 1
        free_name kafka-it-zookeeper || return 1
        free_name kafka-it-broker || return 1
        broker_container=kafka-it-broker
        pods+=(kafka-it)
        podman pod create --name kafka-it -p 9092:9092 >/dev/null || return 1
        podman run -d --pod kafka-it --name kafka-it-zookeeper \
            -e ZOOKEEPER_CLIENT_PORT=2181 -e KAFKA_HEAP_OPTS="-Xmx64m -Xms64m" \
            "docker.io/confluentinc/cp-zookeeper:$cp" >/dev/null || return 1
        podman run -d --pod kafka-it --name kafka-it-broker \
            -e KAFKA_HEAP_OPTS="$heap" -e KAFKA_BROKER_ID=1 -e KAFKA_ZOOKEEPER_CONNECT=localhost:2181 \
            -e KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:9092 -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 \
            -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
            -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
            "$image" >/dev/null || return 1
    fi
    # KAFKA_IT_WAIT (seconds, default 180): emulated amd64 images can take several minutes to start.
    if ! wait_for "the broker on localhost:9092" $(( ${KAFKA_IT_WAIT:-180} / 2 )) broker_answers; then
        podman logs --tail 40 "$broker_container" >&2
        return 1
    fi
}

# Kafka 3.7+ only: sasl, tls, registry and acl start apache/kafka with KRaft settings.
kraft_only() {
    if [ "$flavour" != kraft ]; then
        echo "$1 needs Kafka 3.7 or later (apache/kafka image), not $version" >&2
        return 1
    fi
}

target_broker() {
    start_broker || return 1
    local txn_topic="it-txn-$run"
    create_topic "$txn_topic" 1 >/dev/null || return 1
    echo "writing $txn_topic with the Java transactional producer"
    scala tools/java-reference/txn-producer.scala -- localhost:9092 "$txn_topic" || return 1
    env KAFKA_IT_BOOTSTRAP=localhost:9092 KAFKA_IT_RUN="$run" KAFKA_IT_VERSION="$version" KAFKA_IT_TXN_TOPIC="$txn_topic" \
        blood test --tag broker
}

target_java() {
    start_broker || return 1
    local topic="it-produce-$run" group="mixed-$run" coop_group="mixed-coop-$run" seconds=20
    local topic848="it-kip848-mixed-$run" group848="mixed848-$run"
    local log coop_log log848
    log=$(mktemp)
    coop_log=$(mktemp)
    log848=$(mktemp)
    dirs+=("$log" "$coop_log" "$log848")
    create_topic "$topic" 3 >/dev/null || return 1
    # The Java members outlive the Blood ones (the tests run one after the other); teardown stops them.
    echo "starting the Java group members in $group (range) and $coop_group (cooperative-sticky)"
    scala tools/java-reference/group-member.scala -- localhost:9092 "$group" "$topic" $((seconds * 3 + 120)) range >"$log" 2>&1 &
    pids+=($!)
    scala tools/java-reference/group-member.scala -- localhost:9092 "$coop_group" "$topic" $((seconds * 3 + 120)) cooperative-sticky >"$coop_log" 2>&1 &
    pids+=($!)
    if ! wait_for "the Java members" 150 sh -c 'grep -q "java assigned" "$1" && grep -q "java assigned" "$2"' sh "$log" "$coop_log"; then
        tail -20 "$log" "$coop_log" >&2
        return 1
    fi
    if [ "$major" -ge 4 ]; then
        # A consumer group protocol (KIP-848) member, in a group of its own.
        create_topic "$topic848" 4 >/dev/null || return 1
        echo "starting the Java consumer-protocol member in $group848"
        scala tools/java-reference/group-member-848.scala -- localhost:9092 "$group848" "$topic848" $((seconds * 3 + 180)) >"$log848" 2>&1 &
        pids+=($!)
        if ! wait_for "the Java consumer-protocol member" 150 grep -q "java assigned" "$log848"; then
            tail -20 "$log848" >&2
            return 1
        fi
    fi
    env KAFKA_IT_BOOTSTRAP=localhost:9092 KAFKA_IT_RUN="$run" KAFKA_IT_VERSION="$version" \
        KAFKA_IT_MIXED_GROUP="$group" KAFKA_IT_MIXED_COOP_GROUP="$coop_group" KAFKA_IT_MIXED_SECONDS="$seconds" \
        KAFKA_IT_MIXED_848_GROUP="$group848" KAFKA_IT_MIXED_848_TOPIC="$topic848" \
        blood test --tag java
    local status=$?
    echo "  The range Java member's view:"
    sed 's/^/    /' "$log"
    echo "  The cooperative-sticky Java member's view:"
    sed 's/^/    /' "$coop_log"
    # Cooperative: until it closes, the Java member gives up only what moves, never all three partitions to rejoin.
    if sed '/^java closing/q' "$coop_log" | grep -q -e "java revoked 0,1,2" -e "java lost"; then
        echo "  the cooperative-sticky Java member gave up all its partitions" >&2
        status=1
    fi
    if [ "$major" -ge 4 ]; then
        echo "  The consumer-protocol Java member's view:"
        sed 's/^/    /' "$log848"
    fi
    return $status
}

target_sasl() {
    kraft_only sasl || return 1
    free_name kafka-sasl || return 1
    containers+=(kafka-sasl)
    # The mock OIDC token endpoint for TokenSource.Oidc, on the host (the broker never calls it).
    local oidc_port=${KAFKA_IT_OIDC_PORT:-8090} oidc_log
    oidc_log=$(mktemp)
    dirs+=("$oidc_log")
    echo "starting the mock token endpoint on 127.0.0.1:$oidc_port"
    scala tools/oidc-token-endpoint.scala -- "$oidc_port" >"$oidc_log" 2>&1 &
    pids+=($!)
    echo "starting the SASL broker"
    KAFKA_IMAGE="$image" tools/sasl-broker.sh podman || return 1
    if ! wait_for "the mock token endpoint" 60 curl -fs "http://127.0.0.1:$oidc_port/health"; then
        cat "$oidc_log" >&2
        return 1
    fi
    env KAFKA_IT_SASL_BOOTSTRAP=localhost:9093 KAFKA_IT_OIDC_ENDPOINT="http://127.0.0.1:$oidc_port/token" \
        blood test --tag sasl
    local status=$?
    echo "  The mock token endpoint's log:"
    grep '^token' "$oidc_log" | sed 's/^/    /'
    return $status
}

tls_started() {
    podman logs kafka-tls 2>&1 | grep -q "Kafka Server started"
}

target_tls() {
    kraft_only tls || return 1
    free_name kafka-tls || return 1
    # Under the home directory: the podman VM on macOS doesn't share /tmp.
    local dir
    dir=$(mktemp -d "$HOME/.blood-kafka-tls.XXXXXX") || return 1
    # mktemp makes it 700: the broker runs as another user and has to read it (on Linux, without the VM).
    chmod 755 "$dir"
    dirs+=("$dir")
    containers+=(kafka-tls)
    echo "starting the TLS broker"
    KAFKA_IMAGE="$image" tools/tls-broker.sh "$dir" podman >/dev/null || return 1
    if ! wait_for "the TLS broker" 90 tls_started; then
        podman logs --tail 40 kafka-tls >&2
        return 1
    fi
    env KAFKA_IT_TLS_BOOTSTRAP=localhost:9094 KAFKA_IT_TLS_CA="$dir/ca.pem" blood test --tag tls
}

target_registry() {
    kraft_only registry || return 1
    free_name kafka-avro || return 1
    pods+=(kafka-avro)
    echo "starting the broker and Schema Registry"
    KAFKA_IMAGE="$image" tools/registry-broker.sh >/dev/null || return 1
    local status=0
    env KAFKA_IT_REGISTRY=http://localhost:8081 KAFKA_IT_BOOTSTRAP=localhost:9092 blood test --tag registry || status=1
    local prefix="java-$run"
    echo "writing $prefix-* with Confluent's Java serializers"
    if scala tools/java-reference/avro-write-java.scala -- "$prefix" localhost:9092 http://localhost:8081; then
        env KAFKA_IT_REGISTRY=http://localhost:8081 KAFKA_IT_BOOTSTRAP=localhost:9092 KAFKA_IT_JAVA_AVRO="$prefix" \
            blood test --tag java-avro || status=1
    else
        status=1
    fi
    return $status
}

acl_answers() {
    podman exec kafka-acl /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092
}

# A KRaft broker with the StandardAuthorizer. PLAINTEXT clients (the tests, and the controller listener)
# are User:ANONYMOUS, made a super user so that the tests may do anything.
target_acl() {
    kraft_only acl || return 1
    free_name kafka-acl || return 1
    containers+=(kafka-acl)
    echo "starting the broker with an authorizer"
    podman run -d --name kafka-acl -p 9092:9092 -e KAFKA_HEAP_OPTS="$heap" \
        -e CLUSTER_ID=4L6g3nShT-eMCtK--X86sw -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
        -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 \
        -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
        -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
        -e KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT \
        -e KAFKA_AUTHORIZER_CLASS_NAME=org.apache.kafka.metadata.authorizer.StandardAuthorizer \
        -e KAFKA_SUPER_USERS=User:ANONYMOUS \
        -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
        -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
        "$image" >/dev/null || return 1
    if ! wait_for "the broker on localhost:9092" $(( ${KAFKA_IT_WAIT:-180} / 2 )) acl_answers; then
        podman logs --tail 40 kafka-acl >&2
        return 1
    fi
    env KAFKA_IT_ACL_BOOTSTRAP=localhost:9092 KAFKA_IT_RUN="$run" blood test --tag acl
}

case $target in
    all)
        if [ "$flavour" = kraft ]; then
            targets=(broker java sasl tls registry acl)
        else
            echo "Kafka $version: sasl, tls, registry and acl need 3.7 or later; running broker and java"
            targets=(broker java)
        fi
        ;;
    *) targets=("$target") ;;
esac

failed=()
for t in "${targets[@]}"; do
    echo "== $t (Kafka $version, run $run)"
    if "target_$t"; then
        echo "== $t passed"
    else
        echo "== $t FAILED"
        failed+=("$t")
    fi
    teardown
done

if [ ${#failed[@]} -gt 0 ]; then
    echo "failed: ${failed[*]}"
    exit 1
fi
echo "all passed: ${targets[*]}"
