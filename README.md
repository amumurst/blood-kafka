# blood-kafka

> [!WARNING]
> **This is a proof of concept and a personal experiment. It is not meant for anyone to use.** There are no releases, no
> stability guarantees and no support. Blood itself is pre-alpha, and its TLS is unaudited.

An Apache Kafka® client for [Blood](https://github.com/anomalyco/blood), written from the protocol spec.

## Scope

- Kafka **2.8 or newer**. Each API is pinned to one flexible protocol version (see `kafka/protocol/header.blood`).
- Producer: Java-compatible partitioning (`murmur2`), one Produce request per leader, retries with metadata refresh,
  acks 0/1/all, all five codecs (none, gzip, snappy with xerial framing, lz4, zstd).
  `Producer` is idempotent by default (producer id and per-partition sequences), so retries never duplicate records.
  `TransactionalProducer` writes to several partitions and commits consumer offsets atomically (fencing,
  abort, consume-transform-produce with `send_group_offsets`).
- Consumer with manual assignment: earliest/latest/offset start, offset reset, leader changes, and `read_committed`
  (aborted transactions are filtered out).
- Consumer groups, classic protocol: join/sync/heartbeat/leave, range assignment identical to the Java client's,
  committed offsets. Works in the same group as Java consumers.
- TLS 1.3 (`SSL` and `SASL_SSL`), checking the broker certificate against system roots or a PEM CA bundle.
- SASL/PLAIN and SASL/SCRAM-SHA-256 or -512 (the broker's signature is checked too).
- Admin: create and delete topics.
- Non-blocking sockets with deadlines: a silent broker fails the request with a timeout instead of hanging.

Not yet: TLS 1.2, mutual TLS, background heartbeats (heartbeats are
sent from `poll`).

## Layout

| Path | What |
|------|------|
| `kafka/wire/` | Protocol primitive types (classic and compact encodings, varints, tagged fields) |
| `kafka/records/` | Record batches (message format v2), CRC32C, compression |
| `kafka/protocol/` | Request/response messages, API versions, error codes |
| `kafka/conn/` | A connection to one broker: plain TCP or TLS, size-prefixed frames, timeouts |
| `kafka/client/` | `Client` (metadata, connection pool, SASL), producers (plain, idempotent, transactional), `Consumer`, `GroupConsumer`, range assignor, admin |
| `kafka/partition.blood` | Key to partition mapping |

## Tests

```sh
blood test
```

Integration tests run only against a broker you point them at:

```sh
podman run -d --name kafka -p 9092:9092 -e KAFKA_HEAP_OPTS="-Xmx256m -Xms256m" docker.io/apache/kafka:3.9.0
for t in it-produce:3 it-offsets:1 it-txn:1; do
  podman exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic ${t%:*} --partitions ${t#*:}
done
scala tools/java-reference/txn-producer.scala -- localhost:9092   # transactions for the read_committed test
KAFKA_IT_BOOTSTRAP=localhost:9092 blood test -k "broker:"
```

The transactional producer tests create their own topic (`it-txn-blood`). To see what a Java read_committed
consumer makes of them: `scala tools/java-reference/read-committed.scala -- it-txn-blood localhost:9092`.

A group shared with a Java consumer (run the Java member first, then the test):

```sh
scala tools/java-reference/group-member.scala -- localhost:9092 mixed-group it-produce 40 &
KAFKA_IT_BOOTSTRAP=localhost:9092 KAFKA_IT_MIXED_GROUP=mixed-group blood test -k "Java consumer"
```

SASL needs a broker with a SASL_PLAINTEXT listener that accepts PLAIN and SCRAM for alice/alice-secret;
see `tools/sasl-broker.sh`. Then `KAFKA_IT_SASL_BOOTSTRAP=localhost:9093 blood test -k "sasl broker:"`.

TLS: `tools/tls-broker.sh DIR` makes a test CA and a certificate for `localhost` in `DIR` and starts a broker with
`SSL` on 9094 and `SASL_SSL` on 9095:

```sh
tools/tls-broker.sh /tmp/kafka-tls
KAFKA_IT_TLS_CA=/tmp/kafka-tls/ca.pem KAFKA_IT_TLS_BOOTSTRAP=localhost:9094 blood test -k "tls broker:"
```

The brokers use a 256 MiB heap so that they fit in a small podman VM; run them one at a time if it has 1 GiB.

### Reference vectors

Byte-level test vectors come from the official Java client (`org.apache.kafka:kafka-clients`), so compatibility is
checked against what Java actually writes. The scripts in `tools/java-reference/` regenerate them with
[scala-cli](https://scala-cli.virtuslab.org/):

```sh
scala tools/java-reference/records.scala    # murmur2 and record batches for every codec
scala tools/java-reference/messages.scala   # protocol requests and responses
```

`read-ours.scala` goes the other way: it decodes batches this library wrote (`ours.txt`, one `BATCH <codec> <hex>` per
line) with the Java client.

---

Apache Kafka is a registered trademark of the Apache Software Foundation. This project is not affiliated with it.
