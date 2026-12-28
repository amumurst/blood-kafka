# blood-kafka

> [!WARNING]
> **This is a proof of concept and a personal experiment. It is not meant for anyone to use.** There are no releases, no
> stability guarantees and no support. Blood itself is pre-alpha, and its TLS is unaudited.

An Apache Kafka® client for [Blood](https://github.com/anomalyco/blood), written from the protocol spec.

## Scope

- Kafka **2.8 or newer**. Each API is pinned to one flexible protocol version (see `kafka/protocol/header.blood`).
- Producer: Java-compatible partitioning (`murmur2`), one Produce request per leader, retries with metadata refresh,
  a `Delivery` choice (fire and forget, leader, all replicas, idempotent), all five codecs (none, gzip, snappy with xerial framing, lz4, zstd).
  `Producer` is idempotent by default (producer id and per-partition sequences), so retries never duplicate records.
  `TransactionalProducer` writes to several partitions and commits consumer offsets atomically (fencing,
  abort, consume-transform-produce with `send_group_offsets`), with the transaction as a linear token (see below).
- Consumer with manual assignment: earliest/latest/offset start, offset reset, leader changes, and `read_committed`
  (aborted transactions are filtered out).
- Consumer groups, classic protocol: join/sync/heartbeat/leave, range assignment identical to the Java client's,
  commits of processed offsets only (see below), pause/resume/seek. Works in the same group as Java consumers.
- TLS 1.3 (`SSL` and `SASL_SSL`), checking the broker certificate against system roots or a PEM CA bundle.
- SASL/PLAIN and SASL/SCRAM-SHA-256 or -512 (the broker's signature is checked too).
- Typed keys and values: `Topic<K, V>` with string, integer, float, byte and JSON formats laid out like the Java
  serializers; records that don't decode come back as values, ready for a dead-letter topic (see below).
- Admin: create and delete topics.
- Non-blocking sockets with deadlines: a silent broker fails the request with a timeout instead of hanging.

Not yet: TLS 1.2, mutual TLS, the KIP-848 group protocol, cooperative rebalancing, Avro and Schema Registry.

## Consuming in a group

`GroupConsumer.poll` doesn't return a list. It lends the records out as a linear `Lease`, borrowed from the
consumer's buffer without copying, and the compiler checks how you use it:

```blood
let g = GroupConsumer.new(GroupConfig { group_id: "orders" }, ConsumerConfig {}, ["orders"])
defer g.close(mut c)                        // GroupConsumer is linear too: leave the group or it won't compile
loop {
    let lease = g.poll(mut c)?
    if lease.rebalance is .Some(r) { log_assignment(r.assigned) }   // rebalances are values, not callbacks
    let failed_at = for i in 0..lease.len() {
        if (try handle(lease.records[i])).is_err() { break Option<u64>.Some(i) }
    } else { .None }
    let done = match failed_at {
        .None => lease.done()
        .Some(0) => lease.release()                // nothing processed: all of it comes back
        .Some(i) => lease.done_through(i - 1)      // commit what worked; the rest comes back
    }
    match g.commit(mut c, done)? {
        .Committed => {}
        .Stale | .Rebalancing => {}                // refused: someone else owns these records now
    }
}
```

| Mistake | What happens |
|---|---|
| Forgetting to commit or release a lease | Compile error (`linear_not_consumed`) |
| Bailing out with `?` while holding a lease | Compile error: decide what happens to the records first |
| Calling `poll` or `seek` while holding a lease | Compile error (`live_view`). `poll` is where rebalances happen, so none can land mid-batch |
| Committing records you fetched but didn't process | Not expressible: only `done`/`done_through` produce something to commit |
| Committing progress from an older lease or generation | Refused at runtime with `.Stale` or `.Rebalancing` |

Other things to know:
- **Batching commits:** `accept` records progress without committing. Commit it later with `commit_accepted`.
  `retry` hands progress back as undone, and its records are fetched again. For transactions, see below.
- **Long-running batches:** call `lease.keep_alive(mut c)` to heartbeat while processing. It returns `.Rebalancing`
  once the group starts moving: finish up and commit before `rebalance_timeout_ms`.
- **Between polls:** `tick` heartbeats; `pause`, `resume`, `seek` and `max_poll_records` behave as in the Java
  client.

## Typed keys and values

A `Topic<K, V>` is a topic name with types. `record` only takes a `K` and a `V`, so writing an order to the payments
topic is a compile error, and the result is an ordinary `ProducerRecord` for any producer or transaction:

```blood
@derive(std.Json)
struct Order { id: i64, item: str }

let orders: Topic<str, kafka.format.Json<Order>> = Topic { name: "orders" }
p.send(mut c, [orders.record("o-1", kafka.format.Json { value: Order { id: 1, item: "lamp" } })])?
```

A type gets a format by implementing `kafka.format.Format` (`encode` and `decode`). Built in, byte-compatible with
the Java serializers: `str` (UTF-8), `i32`, `i64`, `f64` (big-endian), `Vec<u8>` (as is), and `Json<T>` for any
`@derive(std.Json)` type. For another encoding of the same type, wrap it the way `Json<T>` does.

Decoding is per record and never fails the poll. A record that isn't a `K` and a `V` comes back as `Undecodable`,
with the raw record and the part that failed. `dead_letter` addresses it to another topic with headers saying where
it came from, so it can be parked and the lease marked done:

```blood
for i in 0..lease.len() {
    match orders.decode(lease.records[i]) {
        .Ok(r) => handle(r.key, r.value)
        .Err(bad) => dead.push(bad.dead_letter("orders.dlt"))   // error.topic/partition/offset/part/reason
    }
}
```

## Transactions

A transaction is a linear `Txn` token. `send` and `send_offsets` require it, and only `commit` or `abort` take
it back. The usual form is the scope, which commits when the body returns and aborts when it fails:

```blood
let p = TransactionalProducer.init(mut c, TxnConfig { transactional_id: "orders-enricher" })?
defer p.close(mut c)
let lease = g.poll(mut c)?
let enriched = enrich(lease.records.view_of())
let done = lease.done()                         // linear: no `?` until it's handed back
let r = try p.transaction(mut c) { p, c, t =>
    let _ = p.send(mut c, t, enriched)?
    p.send_progress(mut c, t, g, done)?         // the consumer's offsets, committed atomically with the records
}
let _ = if r.is_ok() { g.accept(done) } else { g.retry(done) }   // aborted: the input comes back
```

| Mistake | What happens |
|---|---|
| Sending before `init`, or outside a transaction | Compile error: `send` needs a `Txn`, and only an initialised producer hands one out |
| Leaving a transaction open, including through `?` | Compile error (`linear_not_consumed`) |
| Committing or aborting twice | Compile error (`use_after_move`) |
| Ending the transaction inside the scope's body | Compile error: the body only gets a view of the `Txn` |
| Forgetting `close` | Compile error; `close` aborts a failed transaction |
| `?` between finishing a lease and the transaction's outcome | Compile error: `accept` the progress after a commit, `retry` it after an abort |
| A token from another producer or transaction | Refused at runtime |

After a failed transaction the next `begin` aborts what's left of it, by bumping the epoch. If another instance
fences the producer, every later `begin` fails.

### Owning the producer

The token API above leaves the producer in scope after it's fenced; using it again fails only at runtime.
The second API moves the producer into the transaction and hands it back through the outcome. A fenced
producer just isn't there any more:

```blood
loop (p: TransactionalProducer = producer) {
    let t = match move p.open(mut c) {
        .Open { txn } => txn
        .NotOpened { producer, error } => { report(error); continue(producer) }
        .Fenced { error } => break                     // no producer to misuse
    }
    let sent = try t.send(mut c, records)
    match move (if sent.is_ok() { t.commit(mut c) } else { t.abort(mut c) }) {
        .Committed { producer } | .Aborted { producer, .. } | .Unfinished { producer, .. } => continue(producer)
        .Fenced { .. } => break
    }
}
```

Why both exist:
- **Token API.** The producer stays a local guarded by `defer p.close(mut c)`, so `?` works around transactions.
  Fencing is a runtime refusal. Use it when transactions are one part of a larger program.
- **Owned API.** Fencing is a type-level fact, and every way a transaction ends must be matched. The cost: while a
  transaction is open the producer lives inside it, so `defer` can't guard it, and every fallible step in between
  must be handled rather than `?`-ed. Use it for a dedicated loop where being fenced must end this instance's work.

Both share one implementation, and a producer can switch between them between transactions.

## Testing without a broker

The client reaches brokers only through the `Network` service. `Network.Live` is TCP/TLS; an application
provides it next to the host services: `provide { std.sys.Host, Network.Live } { ... }`. Tests can provide
`Network.Memory` instead, an in-process single-node broker. With it and the std test clock, client code runs
without sockets or containers, deterministically:

```blood
test "a rebalance during a lease is seen, and the commit still lands" {
    provide { std.sys.Net.Live, std.sys.Poll.Live, std.sys.Random.Live, std.sys.Clock.Test, Network.Memory } {
        MemoryControl.create_topic("t", 3)
        let c = memory_client()?
        // ... join, produce, poll a lease ...
        MemoryControl.add_member("g", "zz-ghost", ["t"])          // another member joins mid-batch
        std.sys.Clock.Test.advance(std.time.millis(3_001))        // a heartbeat is due
        assert (try lease.keep_alive(mut c)) is .Ok(Membership.Rebalancing)
        ...
    }
}
```

`MemoryControl` scripts what's hard to provoke on a real cluster:
- `drop_next(api)` drops the connection on the next request for that API.
- `error_next(api, code)` answers the next one with an error code.
- `add_member` adds another member; `rebalance` starts a rebalance; `expire_members` times out the session.
- `expire_transaction` does what the coordinator does to a transaction left open past its timeout: aborts it
  and fences the producer.

It can also tell you what happened: `committed`, `generation`, `requests`, `transaction_open`. The memory broker
speaks exactly the API versions this client pins. It covers producing, fetching, offsets, consumer groups and
transactions (fencing, commit and abort markers, offsets committed with the transaction, read_committed fetches),
but not admin requests or sequence-number checks. See `kafka/memory/broker_tests.blood`.

The transaction scenarios in `kafka/client/txn_it_tests.blood` are functions of a `Client`, run twice: against
the memory broker in the unit run, and against a real broker under `--tag broker`. That keeps the memory broker
honest. They use `check(ok, what)` rather than `assert`, because a failing `assert` outside a test block skips
the `defer` that closes the producer. (`std.sys.Net` and `std.sys.Poll` are provided only so
the layer can close a live link if one is ever handed to it; it opens no sockets.)

## Layout

| Path | What |
|------|------|
| `kafka/wire/` | Protocol primitive types (classic and compact encodings, varints, tagged fields) |
| `kafka/records/` | Record batches (message format v2), CRC32C, compression |
| `kafka/protocol/` | Request/response messages, API versions, error codes |
| `kafka/conn/` | A connection to one broker: plain TCP or TLS, size-prefixed frames, timeouts; the `Network` service (`Network.Live`) |
| `kafka/client/` | `Client` (metadata, connection pool, SASL), producers (plain, idempotent, transactional), `Consumer`, `GroupConsumer`, range assignor, admin, typed `Topic<K, V>` |
| `kafka/format/` | `Format`: how keys and values become bytes (string, integers, float, bytes, JSON) |
| `kafka/partition.blood` | Key to partition mapping |
| `kafka/memory/` | `Network.Memory`, an in-process broker for tests, and `MemoryControl` |

## Tests

```sh
blood test --skip-tag it
```

This includes the client tests against the memory broker (`memory:`).

Integration tests are tagged `it` plus `broker`, `java`, `sasl` or `tls`, and need a broker you point them at.
Without one they fail (naming the missing variable) instead of passing without checking anything:

```sh
podman run -d --name kafka -p 9092:9092 -e KAFKA_HEAP_OPTS="-Xmx256m -Xms256m" docker.io/apache/kafka:3.9.0
for t in it-produce:3 it-offsets:1 it-txn:1; do
  podman exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic ${t%:*} --partitions ${t#*:}
done
scala tools/java-reference/txn-producer.scala -- localhost:9092   # transactions for the read_committed test
KAFKA_IT_BOOTSTRAP=localhost:9092 blood test --tag broker
```

The transactional producer tests create their own topic (`it-txn-blood`). To see what a Java read_committed
consumer makes of them: `scala tools/java-reference/read-committed.scala -- it-txn-blood localhost:9092`.

A group shared with a Java consumer (run the Java member first, then the test):

```sh
scala tools/java-reference/group-member.scala -- localhost:9092 mixed-group it-produce 40 &
KAFKA_IT_BOOTSTRAP=localhost:9092 KAFKA_IT_MIXED_GROUP=mixed-group blood test --tag java
```

SASL needs a broker with a SASL_PLAINTEXT listener that accepts PLAIN and SCRAM for alice/alice-secret;
see `tools/sasl-broker.sh`. Then `KAFKA_IT_SASL_BOOTSTRAP=localhost:9093 blood test --tag sasl`.

TLS: `tools/tls-broker.sh DIR` makes a test CA and a certificate for `localhost` in `DIR` and starts a broker with
`SSL` on 9094 and `SASL_SSL` on 9095:

```sh
tools/tls-broker.sh ~/kafka-tls
KAFKA_IT_TLS_CA=~/kafka-tls/ca.pem KAFKA_IT_TLS_BOOTSTRAP=localhost:9094 blood test --tag tls
```

On macOS, keep `DIR` under your home directory: the podman VM doesn't share `/tmp`.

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
