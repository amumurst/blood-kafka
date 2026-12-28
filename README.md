# blood-kafka

> [!WARNING]
> **This is a proof of concept and a personal experiment. It is not meant for anyone to use.** There are no releases, no
> stability guarantees and no support. Blood itself is pre-alpha, and its TLS is unaudited.

An Apache Kafka® client for [Blood](https://github.com/anomalyco/blood), written from the protocol spec.

## Scope

- Kafka **2.8 or newer**. Each API is pinned to one flexible protocol version (see `kafka/protocol/header.blood`).
- Producer: Java-compatible partitioning (`murmur2`), one Produce request per leader, retries with metadata refresh,
  acks 0/1/all, all five codecs (none, gzip, snappy with xerial framing, lz4, zstd).
- Consumer with manual assignment: earliest/latest/offset start, offset reset, leader changes, and `read_committed`
  (aborted transactions are filtered out).
- Consumer groups, classic protocol: join/sync/heartbeat/leave, range assignment identical to the Java client's,
  committed offsets. Works in the same group as Java consumers.
- SASL/PLAIN.

Not yet: TLS, SCRAM, idempotent/transactional producing, background heartbeats (heartbeats are sent from `poll`), admin APIs.

## Layout

| Path | What |
|------|------|
| `kafka/wire/` | Protocol primitive types (classic and compact encodings, varints, tagged fields) |
| `kafka/records/` | Record batches (message format v2), CRC32C, compression |
| `kafka/protocol/` | Request/response messages, API versions, error codes |
| `kafka/conn/` | A connection to one broker |
| `kafka/client/` | `Client` (metadata, connection pool, SASL), producer, `Consumer`, `GroupConsumer`, range assignor |
| `kafka/partition.blood` | Key to partition mapping |

## Tests

```sh
blood test
```

Integration tests run only against a broker you point them at:

```sh
podman run -d --name kafka -p 9092:9092 docker.io/apache/kafka:3.9.0
for t in it-produce:3 it-offsets:1 it-txn:1; do
  podman exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic ${t%:*} --partitions ${t#*:}
done
scala tools/java-reference/txn-producer.scala -- localhost:9092   # transactions for the read_committed test
KAFKA_IT_BOOTSTRAP=localhost:9092 blood test -k "broker:"
```

A group shared with a Java consumer (run the Java member first, then the test):

```sh
scala tools/java-reference/group-member.scala -- localhost:9092 mixed-group it-produce 40 &
KAFKA_IT_BOOTSTRAP=localhost:9092 KAFKA_IT_MIXED_GROUP=mixed-group blood test -k "Java consumer"
```

SASL/PLAIN needs a broker with a SASL_PLAINTEXT listener and a JAAS file defining `user_alice="alice-secret"`;
see `tools/sasl-broker.sh`. Then `KAFKA_IT_SASL_BOOTSTRAP=localhost:9093 blood test -k "sasl broker:"`.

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
