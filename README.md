# blood-kafka

> [!WARNING]
> **This is a proof of concept and a personal experiment. It is not meant for anyone to use.** There are no releases, no
> stability guarantees and no support. Blood itself is pre-alpha, and its TLS is unaudited.

An Apache Kafka® client for [Blood](https://github.com/anomalyco/blood), written from the protocol spec.

## Scope

- Kafka **2.8 or newer**. Each API is pinned to one flexible protocol version (see `kafka/protocol/header.blood`).
- Producer, consumer groups (the classic protocol), manual partition assignment.
- All five compression codecs: none, gzip, snappy (xerial framing), lz4, zstd.
- Default partitioning byte-compatible with the Java client (`murmur2`).

## Layout

| Path | What |
|------|------|
| `kafka/wire/` | Protocol primitive types (classic and compact encodings, varints, tagged fields) |
| `kafka/records/` | Record batches (message format v2), CRC32C, compression |
| `kafka/protocol/` | Request/response messages, API versions, error codes |
| `kafka/conn/` | A connection to one broker |
| `kafka/partition.blood` | Key to partition mapping |

## Tests

```sh
blood test
```

Integration tests run only against a broker you point them at:

```sh
podman run -d --name kafka -p 9092:9092 docker.io/apache/kafka:3.9.0
KAFKA_IT_BOOTSTRAP=localhost:9092 blood test -k "broker:"
```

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
