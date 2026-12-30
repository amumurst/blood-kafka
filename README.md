# blood-kafka

> [!WARNING]
> **This is a proof of concept and a personal experiment. It is not meant for anyone to use.** There are no releases, no
> stability guarantees and no support. Blood itself is pre-alpha, and its TLS is unaudited.

An Apache Kafka® client for [Blood](https://github.com/anomalyco/blood), written from the protocol spec, with Avro and a
Confluent-compatible schema registry.

What makes it Blood-native is that misuse fails to compile. `GroupConsumer.poll` lends records out as a linear `Lease`,
so forgetting to commit or release them, or polling again while holding them, is a compile error, and only records you
marked done can be committed. A transaction's `Txn` token, and the `Processed` progress it commits, are linear too.
`Producer.send` takes the records by value and hands back exactly the ones it didn't write, so a retry can't duplicate
anything. The protocol version of every request is a type (`Version<FetchApi>`) that only the connection handshake can
make. Every broker error code, and every way a transaction ends, is a variant of a closed enum, matched without a
wildcard. The connection itself is a service, `kafka.Kafka`, provided by a layer that closes it on every path.

## Using it

There are no releases. Depend on the repository from your `package.blood`, with the capabilities the client uses
(`.Env` only for `ClientConfig.from_env`), the grants for its TLS and HTTP dependencies, and `http` itself, for the
`http.Client` layer that `TokenSource.Oidc` (OAUTHBEARER tokens from an OIDC provider) runs on:

<!-- from: docs/app/package.blood#manifest -->
```blood
Package {
    name: "app"
    entry: "app.main"
    deps: [
        Dep { name: "kafka", source: .Git { url: "https://github.com/amumurst/blood-kafka", branch: "main", path: "kafka" }, caps: [.Clock, .Env, .Fs, .Net, .Process, .Random, .Scheduler] }
        Dep { name: "avro", source: .Git { url: "https://github.com/amumurst/blood-kafka", branch: "main", path: "avro" } }
        Dep { name: "http", source: .Blood, caps: [.Clock, .Fs, .Net, .Process, .Random, .Scheduler] }
        Dep { name: "tls", source: .Blood, caps: [.Fs] }
        Dep { name: "tls.awslc", source: .Blood, allow_ffi: true, caps: [.Fs, .Random] }
    ]
    grants: [
        Grant { via: ["kafka", "tls.io"], source: .Blood, caps: [.Fs, .Net] }
        Grant { via: ["http", "schedule"], source: .Blood, caps: [.Clock] }
    ]
}
```

Then `blood pkg lock`. Inside this workspace, the members depend on each other by path; see
[`examples/package.blood`](examples/package.blood) and [`workspace.blood`](workspace.blood). `kafka.avro` and
`avro.avsc` can't be Git dependencies yet: their manifests name `kafka` and `avro` by path, which Blood refuses for an
external package.

## Quickstart

This creates a topic, writes three records and reads them back. It's [`examples/hello.blood`](examples/hello.blood):

<!-- from: examples/hello.blood#hello -->
```blood
/// Creates `topic` if it is missing, writes three records to it, and reads them back from the start.
/// Returns the values read, in offset order.
pub fn hello(topic: str) -> Vec<str> needs { kafka.Kafka } fails { kafka.ClientError, kafka.SendError } {
    let new_topic = kafka.NewTopic { name: topic.clone(), partitions: .Count(1), replication: .Factor(1) }
    kafka.create_topics([new_topic], std.time.seconds(30), .CreateIfMissing)?

    let p = kafka.Producer.new(kafka.ProducerConfig {})?          // idempotent by default
    let records: Vec<kafka.ProducerRecord> = []
    for i in 0..3 {
        records.push(kafka.ProducerRecord { topic: topic.clone(), key: .Some(std.bytes.of_str("k$i")), value: .Some(std.bytes.of_str("hello $i")) })
    }
    let written = p.send(records)?                                 // where each landed, in order
    let first = written[0].offset

    let c = kafka.Consumer.new(kafka.ConsumerConfig {})
    c.assign(topic, .Some([0]), .Offset { offset: first })?
    let seen: Vec<str> = []
    for _ in 0..100 {                                              // each poll waits up to max_wait
        if seen.len() >= 3 { break }
        for r in c.poll()? {
            seen.push(std.text.from_utf8_lossy(r.value ?? []))
        }
    }
    seen
}
```

Its test runs the same function against the memory broker, an in-process Kafka under the real client, so it needs no
broker, container or socket:

<!-- from: examples/hello.blood#hello-test -->
```blood
test "hello: three records go in and come back" {
    provide { std.sys.Clock.Test, kafka.Network.Memory, kafka.Kafka.Live(kafka.ClientConfig { bootstrap: kafka.memory_bootstrap() }) } {
        let got = hello("greetings")?
        let want: Vec<str> = ["hello 0", "hello 1", "hello 2"]
        assert got == want
    }
}
```

```sh
blood test examples/ -k hello                                   # the memory broker
blood run examples.hello.main -- localhost:9092                 # a real broker
```

`main` provides the services a real program uses: `std.sys.Host` for sockets and the clock, `tls.awslc.Sys` and
`tls.awslc.Live` for TLS (AWS-LC), `kafka.Network.Live` for TCP and TLS, and `kafka.Kafka.Live(config)` for the cluster.

## Features

- Kafka **2.1 or newer**, up to 4.x. Each connection negotiates, per API, the newest version both sides speak.
- `Producer`: idempotent by default, Java-compatible partitioning, batches and requests cut by size, retries with
  backoff until a delivery deadline, all five codecs, and a `SendError` that says what became of every record.
- `Consumer` with manual assignment, and `GroupConsumer` that commits only processed records and works in the same
  group as Java consumers: the classic group protocol (range, round robin, sticky and cooperative sticky assignors,
  eager or cooperative rebalancing, subscription by topic pattern), or the consumer group protocol of Kafka 4.0
  (KIP-848: the broker assigns, partitions move one at a time, subscription by a broker-side regular expression);
  static membership with both. `read_committed`, offsets by time, and rack-aware fetching from a follower (KIP-392).
- Requests to several brokers overlap without threads (sends, fetches, offset lookups), and an idempotent producer keeps
  up to five batches per partition in flight.
- Transactions: consume-transform-produce exactly once with `transaction_with`, or the owned `open` API, where a
  fenced producer is gone.
- Typed topics, `Topic<K, V>`, with string, number, byte and JSON formats laid out like the Java serializers; records
  that don't decode come back as values, ready for a dead-letter topic.
- Avro with a schema registry: schemas derived from Blood types, schema evolution on read, register, look-up and
  latest modes, subject naming strategies, references, and the bytes Confluent's serializers write. `.avsc` files
  both ways.
- Admin: create, validate, list and delete topics, and add partitions; typed topic and broker configs, described
  with their sources and changed incrementally; list, describe and delete consumer groups, and reset or delete their
  offsets; ACLs; beginning, end and time offsets; group lag.
- TLS 1.3, SASL/PLAIN, SASL/SCRAM-SHA-256 or -512, and SASL/OAUTHBEARER with tokens from a `kafka.TokenSource` layer
  (built in: a fixed token, or an OIDC client credentials grant that caches and renews it), SASL extensions, and
  re-authentication before the broker's session ends. Deadlines on every socket wait.
- Typed client events (`kafka.Events`) for metrics and logs, at no cost when nothing observes them.
- A memory broker with scripted faults, version profiles of real Kafka releases, and model tests.

Not yet: TLS 1.2, mutual TLS, SASL/GSSAPI (Kerberos), partition reassignment and quotas, and `kafka.avro` as a Git
dependency (see above).

## Documentation

| | |
|---|---|
| [Concepts](docs/concepts.md) | Why leases, `Processed` and `Txn` are linear, `Delivery`, and what each mistake does |
| [Connecting](docs/connecting.md) | The `Kafka` service, several clusters, configuration, metadata, reconnects, throttling |
| [Producing](docs/producing.md) | `Producer`, `SendError`, retries, batches and requests |
| [Consuming](docs/consuming.md) | `GroupConsumer`, leases, commits, rebalances, `Consumer`, rack-aware fetching |
| [Typed topics](docs/topics.md) | `Topic<K, V>`, formats, `Undecodable` and dead letters |
| [Transactions](docs/transactions.md) | `transaction_with`, `TxnOutcome`, the owned API |
| [Admin](docs/admin.md) | Topics, configs, partitions, consumer groups, ACLs, offsets, times and lag |
| [Avro](docs/avro.md) | `kafka.avro`: the registry, modes, naming, references, evolution, keys |
| [`.avsc` files](docs/avsc.md) | `avro.avsc` and the `avsc` command line |
| [Events](docs/events.md) | `kafka.Events`, `Kafka.Observed`, counting, logging |
| [Testing](docs/testing.md) | The memory broker, faults, version profiles, `Registry.Memory` |
| [Errors](docs/errors.md) | Troubleshooting: every `ClientError`, broker error classes, TLS, SASL, the registry |
| [From Java](docs/from-java.md) | Java client settings and their typed fields here |
| [Architecture](docs/architecture.md) | Layout, protocol versions, the `Network` seam, the direct Avro path, events |
| [Contributing](CONTRIBUTING.md) | Running the tests, integration tests, reference vectors, conventions |

## Examples

Each file in [`examples/`](examples/) has a `main` for a real cluster (the bootstrap from the first argument or
`KAFKA_BOOTSTRAP_SERVERS`, the registry from the second or `SCHEMA_REGISTRY_URL`) and a test that runs the same code
against the memory broker. `blood test` runs them all.

| Example | What it shows |
|---|---|
| [`hello`](examples/hello.blood) | Create a topic, produce with `Producer`, read back with a manually assigned `Consumer` |
| [`group_consumer`](examples/group_consumer.blood) | A `GroupConsumer` loop: `done`, `done_through`, `release`, rebalances, `keep_alive`, `close` |
| [`typed_topic_dlt`](examples/typed_topic_dlt.blood) | `Topic<str, Json<Order>>`, and a bad record sent to `orders.dlt` |
| [`exactly_once`](examples/exactly_once.blood) | Consume-transform-produce with `transaction_with` and `TxnOutcome` |
| [`owned_txn`](examples/owned_txn.blood) | The owned `open`/commit loop that ends when fenced |
| [`avro_registry`](examples/avro_registry.blood) | `@derive(avro.Avro)`, `kafka.avro.writer` and `decode`, `Registry.Live` and `Registry.Memory` |
| [`testing_with_memory_broker`](examples/testing_with_memory_broker.blood) | Tests with `MemoryControl` faults, version profiles and `std.sys.Clock.Test` |
| [`config`](examples/config.blood) | `ClientConfig.from_env`, TLS, SASL/SCRAM, SASL/OAUTHBEARER, producer, group and transaction settings |
| [`events`](examples/events.blood) | `Events.Counting` with `Kafka.Observed`, and a layer of your own |

## Licence

Apache License 2.0, see [LICENSE](LICENSE).

---

Apache Kafka is a registered trademark of the Apache Software Foundation. This project is not affiliated with it.
