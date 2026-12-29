# blood-kafka

> [!WARNING]
> **This is a proof of concept and a personal experiment. It is not meant for anyone to use.** There are no releases, no
> stability guarantees and no support. Blood itself is pre-alpha, and its TLS is unaudited.

An Apache Kafka® client for [Blood](https://github.com/anomalyco/blood), written from the protocol spec.

## Scope

- Kafka **2.1 or newer**, up to 4.x. Each connection negotiates, per API, the newest protocol version both sides
  speak (see "Protocol versions" below).
- Producer: Java-compatible partitioning (`murmur2`), batches of up to `batch_size` in requests of up to
  `max_request_size` (a batch the broker refuses as too large is split and resent), retries with metadata
  refresh and exponential backoff until a delivery deadline, a `Delivery` choice (fire and forget, leader, all
  replicas, idempotent), all five codecs (none, gzip, snappy with xerial framing, lz4, zstd). `Producer` is idempotent by
  default (producer id and per-partition sequences), so its retries never duplicate records, and a send that gives
  up hands back exactly the records it didn't write (see below).
  `TransactionalProducer` writes to several partitions and commits consumer offsets atomically (fencing,
  abort, consume-transform-produce with `transaction_with`), with the outcome as a value (see below).
- Consumer with manual assignment: earliest/latest/offset/time start, offset reset, leader changes, and `read_committed`
  (aborted transactions are filtered out).
- Consumer groups, classic protocol: join/sync/heartbeat/leave, range assignment identical to the Java client's,
  commits of processed offsets only (see below), pause/resume/seek. Works in the same group as Java consumers.
- Rack-aware fetching (KIP-392): a consumer with a `rack` fetches from the follower its leader names in that rack.
- TLS 1.3 (`SSL` and `SASL_SSL`), checking the broker certificate against system roots or a PEM CA bundle.
- SASL/PLAIN and SASL/SCRAM-SHA-256 or -512 (the broker's signature is checked too).
- Typed keys and values: `Topic<K, V>` with string, integer, float, byte and JSON formats laid out like the Java
  serializers; records that don't decode come back as values, ready for a dead-letter topic (see below).
- Avro values with a Confluent-compatible schema registry: schemas derived from Blood types, schema evolution on
  read, the same bytes as Confluent's serializers (see below).
- Admin: create, validate, delete and list topics.
- The connection to a cluster is a service, `kafka.Kafka`, provided by a layer that owns the connections, so
  no connection handle is passed around or left open (see "Connecting").
- Non-blocking sockets with deadlines: a silent broker fails the request with a timeout instead of hanging.
- Typed client events (requests, retries, throttles, connections, rebalances, epochs, transactions) for metrics
  and logs, through the `kafka.Events` service, at no cost when nothing observes them (see "Events and metrics").

Not yet: TLS 1.2, mutual TLS, the KIP-848 group protocol, cooperative rebalancing.

## Connecting

The connection to a cluster is a service, `kafka.Kafka`, and `kafka.Kafka.Live(config)` is the layer that
provides it. The layer bootstraps, keeps the metadata cache and one connection per broker, and closes every
connection when its `provide` block ends, on every path. Producers, consumers and admin calls say
`needs { kafka.Kafka }` and take no connection argument:

```blood
@derive(std.Json)
struct Order { id: i64, item: str }

fn main() fails { kafka.ClientError } {
    provide { std.sys.Host, kafka.Network.Live, kafka.Kafka.Live(kafka.ClientConfig { bootstrap: "localhost:9092" }) } {
        publish(Order { id: 1, item: "lamp" })?
    }
}

/// Library code names the service, never a connection.
fn publish(order: Order) needs { kafka.Kafka } fails { kafka.ClientError } {
    let p = kafka.Producer.new(kafka.ProducerConfig {})?
    let sent = try p.send([kafka.ProducerRecord { topic: "orders", value: .Some(std.bytes.of_str(std.json.encode(order))) }])
    if sent is .Err(e) { fail e.cause }
}
```

`Kafka.Live` connects when the `provide` is entered: a bootstrap list that doesn't parse, or one where no server
answers, fails the `provide` with `ClientError`. It needs `kafka.Network` (`Network.Live` for TCP and TLS,
`Network.Memory` for tests, see "Testing without a broker") and `std.sys.Clock`. Every deadline, heartbeat and
backoff in the client is measured on the clock the layer was given, so code that uses the client needs only
`kafka.Kafka`, not the clock. Producers, consumers and transactions are still values with state of their own
(idempotence, group membership, the open transaction), and stay linear where that state has to be ended: a
`GroupConsumer` must leave its group, a `TransactionalProducer` must abort what it left open.

### Several clusters

A `provide` of another `Kafka.Live` inside the first one talks to the other cluster for the length of its
block, and the outer one again after it. That's how one program uses two clusters, here a mirror:

```blood
fn mirror(move source: kafka.ClientConfig, target: kafka.ClientConfig, running: || -> bool) needs { kafka.Network, std.sys.Clock } fails { kafka.ClientError } {
    provide { kafka.Kafka.Live(source) } {
        let g = kafka.GroupConsumer.new(kafka.GroupConfig { group_id: "mirror", topics: ["orders"] })?
        defer g.close()
        while running() {
            let lease = g.poll()?
            let copies: Vec<kafka.ProducerRecord> = []
            for i in 0..lease.len() {
                let r = lease.records[i]
                copies.push(kafka.ProducerRecord { topic: r.topic.clone(), key: r.key.clone(), value: r.value.clone(), headers: r.headers.clone() })
            }
            let done = lease.done()
            let sent = try { provide { kafka.Kafka.Live(target.clone()) } { copy_over(copies)? } }   // reconnects for each batch
            match sent {
                .Ok(_) => { let _ = g.commit(done)? }
                .Err(_) => { let _ = g.retry(done) }   // not copied: its records come back
            }
        }
    }
}

fn copy_over(move records: Vec<kafka.ProducerRecord>) needs { kafka.Kafka } fails { kafka.ClientError } {
    let p = kafka.Producer.new(kafka.ProducerConfig {})?
    let sent = try p.send(records)
    if sent is .Err(e) { fail e.cause }
}
```

The limits, in Blood 0.0.19:
- Only one cluster is in scope at a time. Each inner `provide` connects when entered and closes when left, so a
  mirror that switches for every batch reconnects for every batch.
- A producer, consumer or transaction belongs to the cluster it was first used with. Using one under another
  cluster's `provide` is refused by that cluster at runtime (an unknown producer id or member id), as it was with
  a client handle.
- Two clusters in scope at once, by name, can't be written: a service can't be provided twice in one scope, and
  service operations can't be generic, so there is no `Kafka<Source>` and `Kafka<Target>`. A cluster key on every
  operation would do it, at the cost of an argument on every call; the mirror case didn't seem worth that.

## Configuration

Every setting is a typed field that names its Java equivalent in its doc comment. Durations are
`std.time.Duration` (`std.time.seconds(30)`, not `30_000`), counts that must be positive are refined types
(`max_poll_records: 0` doesn't compile), and choices are enums instead of sentinels (`Partitions.BrokerDefault`
instead of `-1`, `Isolation.ReadCommitted` instead of `1`, `GroupMembership.Static { instance_id }` instead of an
optional string). SASL passwords are `std.Redacted<str>`, so showing a configuration never prints them.

```blood
fn from_env() needs { kafka.Network, std.sys.Clock, std.sys.Env, std.sys.Fs, std.sys.TlsRoots } fails { kafka.ClientError } {
    // kafka.ClientConfig { bootstrap: "h1:9092,h2:9092", client_id: "orders" }, or from KAFKA_BOOTSTRAP_SERVERS,
    // KAFKA_SECURITY_PROTOCOL, KAFKA_SASL_USERNAME, ...:
    let config = try { kafka.ClientConfig.from_env("KAFKA")? } catch { e => fail kafka.ClientError.Config { error: e } }
    provide { kafka.Kafka.Live(config) } {
        let _ = kafka.Kafka.broker_ids()
    }
}
```

`Kafka.Live` parses the bootstrap list, and a bad one fails with `ClientError.Config`. Settings that contradict each
other fail when the object is made, with a sentence saying why: a producer whose `ack_timeout` isn't shorter than
the client's `request_timeout`, a group whose `heartbeat_interval` isn't shorter than its `session_timeout`, an
empty `group_id`, `transactional_id` or static `instance_id`.

`ConsumerConfig.reset` defaults to `.Earliest`, unlike Java's `latest`: a new group then reads what was written
before it started instead of silently skipping it. Set `.Latest` for Java's behaviour.

### Metadata and reconnects

The layer caches metadata (brokers, controller, topics and their leaders) and loads it again when an error says
it is stale, and also once it is older than `metadata_max_age`, so new partitions and moved leaders show up
even when nothing fails. A broker whose connection failed or broke isn't dialled again at once: the next
attempt waits `reconnect_backoff`, doubled for each failure in a row up to `reconnect_backoff_max` and moved up
or down by as much as a fifth at random, and a connection that works starts it over. A request that may go to
any broker (metadata, a coordinator lookup) tries the brokers in backoff last. All of it runs on the layer's
clock, so `std.sys.Clock.Test` drives it in tests.

| Setting | Default | Java |
|---|---|---|
| `ClientConfig.metadata_max_age` | 5 min | `metadata.max.age.ms` |
| `ClientConfig.reconnect_backoff` | 50 ms | `reconnect.backoff.ms` |
| `ClientConfig.reconnect_backoff_max` | 1 s | `reconnect.backoff.max.ms` |

`kafka.list_topics()` loads metadata for every topic in the cluster (a Metadata request without a topic list,
which `Kafka.refresh_metadata` never sends) and returns them sorted by name with their partitions, leaving out
`__consumer_offsets` and `__transaction_state`, as Java's `Admin.listTopics` does.

## Producing

`Producer.send` takes the records by value and returns where each landed, in order. When it can't write them all,
the `SendError` hands back the ones it didn't write, so retrying them can't write anything twice:

```blood
fn produce(move records: Vec<kafka.ProducerRecord>) needs { kafka.Kafka } fails { kafka.ClientError } {
    let p = kafka.Producer.new(kafka.ProducerConfig {})?    // idempotent by default
    let sent = try p.send(records)
    match move sent {
        .Ok(metadata) => log_offsets(metadata)
        .Err(e) => {
            let _ = e.written                          // one per record: where it landed, or .None
            retry_later(e.unsent)                      // refused or never sent: safe to send again
            let _ = e.in_doubt                         // a response was lost: resending may duplicate, dropping may lose
        }
    }
}
```

Retriable failures (leader moves, timeouts, lost connections) are retried after a metadata refresh, waiting
`retry_backoff`, doubled after each retry up to `retry_backoff_max` and moved up or down by as much as a fifth at
random, as the Java client does. A batch is given up on once `delivery_timeout` has passed since the send began.
A partition without a leader (an election) is waited for the same way, and a topic the cluster doesn't list yet
for up to `max_block`. Records for other partitions go out meanwhile.

| After a send gives up on a batch | The records | The producer |
|---|---|---|
| The broker refused it, or it never went out | in `unsent` | keeps its id, epoch and sequences: the next batch reuses the sequence, so there is no gap |
| It may have been written (no answer, or `REQUEST_TIMED_OUT` from the leader) | in `in_doubt` | moves to the next epoch of the same id and starts its sequences over, as the Java client does |
| Other batches of the same send were written | only in `written`, never handed back | |
| A batch of the same partition ahead of it was given up on | in `unsent` | as for that batch: writing these alone would leave a gap |

| Setting | Default | Java |
|---|---|---|
| `ProducerConfig.delivery_timeout` | 120 s | `delivery.timeout.ms` |
| `ProducerConfig.max_block` | 60 s | `max.block.ms` (the wait for metadata) |
| `ProducerConfig.ack_timeout` | 25 s | the Produce request's timeout (Java uses `request.timeout.ms`); must be shorter than `ClientConfig.request_timeout` |
| `ProducerConfig.batch_size` | 16 KiB | `batch.size` (measured before compression; Java estimates the compressed size) |
| `ProducerConfig.max_request_size` | 1 MiB | `max.request.size` |
| `ClientConfig.retry_backoff` | 100 ms | `retry.backoff.ms` |
| `ClientConfig.retry_backoff_max` | 1 s | `retry.backoff.max.ms` |

`TxnConfig` has the same `delivery_timeout`, `max_block`, `batch_size` and `max_request_size`. Producing doesn't
count retries, so `ClientConfig.retries` doesn't apply to it. `Producer` is the only way to produce outside a
transaction: `delivery: .FireAndForget`, `.Leader` or `.AllReplicas` gives acks=0, 1 or all without idempotence, where a retry
after a lost response can write a batch twice, and `SendError.in_doubt` says which records that may have happened
to. In a transaction a failed `send` fails the transaction, and the abort hides whatever part of it was written
from read_committed consumers.

### Batches and requests

A send cuts each partition's records into batches of at most `batch_size` bytes, measured as the records are
encoded before compression (a record bigger than that gets a batch of its own), and puts each leader's batches into
Produce requests of at most `max_request_size` bytes. A partition's batches go out one after another, one per
request, as the broker requires, so their order holds and the idempotent sequences number them in order.

- A broker that refuses a batch as too large (`MESSAGE_TOO_LARGE`, its `message.max.bytes` or the topic's
  `max.message.bytes`, or `RECORD_LIST_TOO_LARGE`) gets it again in two halves, at once, until the halves fit.
  The halves keep the batch's sequence range, so nothing moves the producer to another epoch. Java's `Sender` splits
  on `MESSAGE_TOO_LARGE` only, into batches of `batch.size`; halving also gets under a broker limit smaller than
  `batch_size`.
- A single record the broker still refuses fails with the broker's error, in `unsent`.
- A record that is bigger than `max_request_size` as a batch of one is never sent: it comes back in `unsent` with
  `ClientError.RecordTooLarge { size, limit }` (`a record of 1048700 bytes (as a batch of one) is larger than the
  producer's max_request_size of 1048576 bytes`), as Java's `RecordTooLargeException`. The other records go out.

```blood
fn produce_big(move records: Vec<kafka.ProducerRecord>) needs { kafka.Kafka } fails { kafka.ClientError, kafka.SendError } {
    let p = kafka.Producer.new(kafka.ProducerConfig { batch_size: 65_536, max_request_size: 4_194_304 })?
    let _ = p.send(records)?
}
```

## Consuming in a group

`GroupConsumer.poll` doesn't return a list. It lends the records out as a linear `Lease`, borrowed from the
consumer's buffer without copying, and the compiler checks how you use it:

```blood
fn consume(running: || -> bool) needs { kafka.Kafka } fails { kafka.ClientError } {
    let g = kafka.GroupConsumer.new(kafka.GroupConfig { group_id: "orders", topics: ["orders"] })?
    defer g.close()                               // linear too: commits accepted progress and leaves, or it won't compile
    while running() {
        let lease = g.poll()?
        if lease.rebalance is .Some(r) { log_assignment(r.assigned) }   // rebalances are values, not callbacks
        let failed_at = for i in 0..lease.len() {
            if (try handle(lease.records[i])).is_err() { break Option<u64>.Some(i) }
        } else { .None }
        let done = match failed_at {
            .None => lease.done()
            .Some(0) => lease.release()                // nothing processed: all of it comes back
            .Some(i) => lease.done_through(i - 1)      // commit what worked; the rest comes back
        }
        match g.commit(done)? {
            .Committed => {}
            .Stale | .Rebalancing => {}                // refused: someone else owns these records now
        }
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
- **Batching commits:** `accept` records progress without committing. Commit it later with `commit_accepted`;
  `close` also commits whatever was accepted and not yet committed before it leaves the group, so `defer
  g.close()` doesn't lose finished work.
  `retry` hands progress back as undone, and its records are fetched again. For transactions, see below.
- **Long-running batches:** call `lease.keep_alive()` to heartbeat while processing. It returns `.Rebalancing`
  once the group starts moving: finish up and commit before `rebalance_timeout`.
- **Between polls:** `tick` heartbeats; `pause`, `resume`, `seek` and `max_poll_records` behave as in the Java
  client. `seek_to(topic, partition, start)` moves to the log start, the end, an offset or a time (see below).

### Fetching from the nearest replica

A consumer that says which rack (or zone) it runs in, `ConsumerConfig.rack` (Java's `client.rack`), sends it with
every fetch (KIP-392, Fetch version 11, Kafka 2.4 or newer). A cluster that sets `broker.rack` and a
`replica.selector.class` (Kafka's `RackAwareReplicaSelector`) then has the leader name a follower in that rack, and
the consumer fetches the partition from that follower, which saves cross-zone traffic. Without the selector, or
without a rack, the leader serves, as before:

```blood
fn consume_nearby(zone: str) needs { kafka.Kafka } fails { kafka.ClientError } {
    let consumer = kafka.ConsumerConfig { rack: zone.clone() }
    let g = kafka.GroupConsumer.new(kafka.GroupConfig { group_id: "orders", topics: ["orders"], consumer })?
    defer g.close()
    let lease = g.poll()?
    let _ = g.commit(lease.done())?
}
```

As in the Java client, the follower is used for `ClientConfig.metadata_max_age` (5 minutes), and then the leader is
asked again. A follower that fails (a broken connection, an error for the partition) is dropped at once, and the
next poll goes to the leader. An `OFFSET_OUT_OF_RANGE` from a follower means it lags behind, not that the position
is gone, so it doesn't reset the position. `ConsumerConfig` holds text now, so it no longer copies: `.clone()` one
to use it twice.

## Offsets, times and lag

A `StartFrom` says where a consumer starts: `.Earliest`, `.Latest`, `.Offset { offset }`, or `.Timestamp(at)`,
the first record whose timestamp is `at` or later (Java's `offsetsForTimes` followed by `seek`). A time with no
record that late yet starts at the end of the log. `Consumer.assign` takes one, and `Consumer.seek_to` and
`GroupConsumer.seek_to` move an assigned partition to one; the offset is looked up on the next poll.

Three queries answer without consuming, each for a list of partitions and in the order asked, and one
compares a group's commits with them:

```blood
fn report(group_id: str) -> Vec<str> needs { kafka.Kafka } fails { kafka.ClientError } {
    let parts: Vec<kafka.TopicPartition> = [kafka.TopicPartition { topic: "orders", partition: 0 }]
    let start = kafka.beginning_offsets(parts)?[0].offset
    let end = kafka.end_offsets(parts)?[0].offset                      // or end_offsets(parts, .ReadCommitted)
    let december = std.time.Timestamp { ns: 1_796_083_200_000_000_000 }
    let since = match kafka.offsets_for_time(parts, december)?[0] {
        .Some(o) => "${end - o.offset} records since December"
        .None => "nothing since December"                              // no record that late yet
    }
    let lines: Vec<str> = ["orders-0 holds offsets $start to $end", since]
    for l in kafka.group_lag(group_id, ["orders"])? {
        lines.push(match l.lag() {                                     // end - committed
            .Some(n) => "${l.topic}-${l.partition}: $n behind"
            .None => "${l.topic}-${l.partition}: nothing committed"
        })
    }
    lines
}
```

| Call | Java |
|---|---|
| `beginning_offsets(partitions)` | `Consumer.beginningOffsets` |
| `end_offsets(partitions, isolation)` | `Consumer.endOffsets`: with `.ReadCommitted` the last stable offset, before any open transaction |
| `offsets_for_time(partitions, at)` | `Consumer.offsetsForTimes` (`.None` where Java returns `null`) |
| `group_lag(group_id, topics)` | `kafka-consumer-groups.sh --describe`: `PartitionLag { topic, partition, committed, end }` per partition of `topics`, and `lag()` |

They ask each leader once, and ask again after a metadata refresh when a leader moved, up to
`ClientConfig.retries` times.

## Typed keys and values

A `Topic<K, V>` is a topic name with types. Each part picks its format by its type, and the same flow works for every
format: set up a `Writer<K, V>` once, build records with it, and decode what a consumer gets with the topic.

```blood
@derive(std.Json)
struct Order { id: i64, item: str }

fn typed() needs { kafka.Kafka } fails { kafka.ClientError, kafka.SendError, kafka.format.Error } {
    let orders: kafka.Topic<str, kafka.format.Json<Order>> = kafka.Topic { name: "orders" }
    let w = orders.writer()                                   // plain formats: nothing to set up
    let p = kafka.Producer.new(kafka.ProducerConfig {})?
    let records: Vec<kafka.ProducerRecord> = [
        w.record("o-1", kafka.format.Json { value: Order { id: 1, item: "lamp" } })?,
        w.unkeyed(kafka.format.Json { value: Order { id: 2, item: "desk" } })?,
        w.tombstone("o-3")?,                                  // a key and no value: deletes o-3 on a compacted topic
    ]
    let _ = p.send(records)?
}
```

A writer only takes a `K` and a `V`, so writing an order to the payments topic is a compile error, and what it builds
is an ordinary `ProducerRecord` for any producer or transaction. `record`, `unkeyed` and `tombstone` fail only for a
value a schema format can't write in its schema (a hand-written `avro.Avro` that doesn't fit its own); with plain
formats they can't.

A type gets a format by implementing `kafka.format.Format` (`encode` and `decode`), and `kafka.format.Wire` (`write`,
which `kafka.format.write_plain` implements for any `Format`) so writers can write it. Built in, byte-compatible with
the Java serializers: `str` (UTF-8), `i32`, `i64`, `f64` (big-endian), `Vec<u8>` (as is), and `Json<T>` for any
`@derive(std.Json)` type. For another encoding of the same type, wrap it the way `Json<T>` does. Avro with a schema
registry is `kafka.avro.Avro<T>`, below.

Decoding is per record and never fails the poll. A record that isn't a `K` and a `V` comes back as `Undecodable`,
with the raw record, the part that failed and a `kafka.format.Error` saying why (`Width`, `NotUtf8`, `Json`, and for
schema formats `ShortFrame`, `NotFramed`, `Unregistered`, `Refused`, `Schema`; `show()` says it in a sentence).
`dead_letter` addresses it to another topic with headers saying where it came from, so it can be parked and the lease
marked done:

```blood
/// Handles the orders in `lease`; returns the records that aren't orders, addressed to a dead-letter topic.
fn sort_out(orders: kafka.Topic<str, kafka.format.Json<Order>>, lease: kafka.Lease) -> Vec<kafka.ProducerRecord> {
    let dead: Vec<kafka.ProducerRecord> = []
    for i in 0..lease.len() {
        match orders.decode(lease.records[i]) {
            .Ok(r) => handle(r.key, r.value)                        // Option<str>, Option<kafka.format.Json<Order>>
            .Err(bad) => dead.push(bad.dead_letter("orders.dlt"))   // error.topic/partition/offset/part/reason
        }
    }
    dead
}
```

Decoding another topic's record with `orders` is a bug in the caller, not in the record, so it traps
(`requires r.topic == t.name`) instead of coming back as `Undecodable`.

## Avro and a schema registry

Two packages: `avro` is Avro itself and knows nothing about Kafka; `kafka.avro` adds the schema registry and
`kafka.avro.Avro<T>`, the format of a topic part written as registry-framed Avro. `@derive(avro.Avro)` makes a struct a record and a payload-free enum an Avro enum. The schema is built
from the type at compile time, so the schema you register can't drift from the code that writes it:

```blood
@derive(avro.Avro)
@avro.Avro(name: "shop.Order")        // the schema's full name; by default the Blood path
struct Order {
    id: i64
    item: str
    @avro.Avro(name: "status_code")   // a field's name in the schema
    status: Option<Status>            // ["null", ...] with default null
}

fn produce() needs { kafka.Kafka, kafka.avro.Registry } fails { kafka.ClientError, kafka.SendError, kafka.avro.RegistryError, kafka.format.Error } {
    let orders: kafka.Topic<str, kafka.avro.Avro<Order>> = kafka.Topic { name: "orders" }
    let w = kafka.avro.writer(orders)?                // registers "orders-value"
    let p = kafka.Producer.new(kafka.ProducerConfig {})?
    let _ = p.send([w.record("o-1", kafka.avro.Avro { value: Order { id: 1, item: "lamp", status: .None } })?])?
}

fn consume() needs { kafka.Kafka, kafka.avro.Registry } fails { kafka.ClientError, kafka.SendError, kafka.avro.RegistryError } {
    let orders: kafka.Topic<str, kafka.avro.Avro<Order>> = kafka.Topic { name: "orders" }
    let p = kafka.Producer.new(kafka.ProducerConfig {})?
    let g = kafka.GroupConsumer.new(kafka.GroupConfig { group_id: "shop", topics: ["orders"] })?
    defer g.close()
    let lease = g.poll()?
    let decoded = try sort_out(orders, lease)                 // no `?` while the lease is out
    let dead = match move decoded {
        .Ok(d) => d
        .Err(e) => {
            let _ = g.retry(lease.release())                  // the registry is down: try them again later
            fail e
        }
    }
    let parked = try p.send(dead)
    match parked {
        .Ok(_) => { let _ = g.commit(lease.done())? }
        .Err(_) => { let _ = g.retry(lease.release()) }
    }
}

/// Handles the orders in `lease`; returns the records that aren't orders, addressed to the dead-letter topic.
fn sort_out(orders: kafka.Topic<str, kafka.avro.Avro<Order>>, lease: kafka.Lease) -> Vec<kafka.ProducerRecord> needs { kafka.avro.Registry } fails { kafka.avro.RegistryError } {
    let dead: Vec<kafka.ProducerRecord> = []
    for i in 0..lease.len() {
        match kafka.avro.decode(orders, lease.records[i])? {
            .Ok(r) => if r.value is .Some(o) { handle(o.value) }  // o: kafka.avro.Avro<Order>
            .Err(bad) => dead.push(bad.dead_letter("orders.dlt"))
        }
    }
    dead
}
```

Wiring both services is one `provide`: `provide { std.sys.Host, kafka.Network.Live, kafka.Kafka.Live(config),
http.DnsLookup, http.ClientFetch(http.ClientFetchConfig {}), kafka.avro.Registry.Live(url) } { consume()? }`.

It's the same `kafka.Topic`, `kafka.Writer`, `TypedRecord` and `Undecodable` as with plain formats. Only setting up
the writer and decoding are spelled `kafka.avro.writer(topic)` and `kafka.avro.decode(topic, record)`, because they
need the `Registry` service and a plain topic's `writer()` and `decode` don't (see "Why two spellings" below).

What the types and services enforce:
- **Producing:** an Avro part needs a writer from `kafka.avro.writer`, which settles each Avro part's schema with the
  registry: register it, look it up, or take the subject's latest version (see below). `Topic.writer()` doesn't take a
  topic with an Avro part (`Avro<T>` isn't a `kafka.format.Format`), so no record can carry a schema id the registry
  doesn't know. A schema the registry rejects as incompatible fails at `kafka.avro.writer`, at startup, not in the
  middle of producing.
- **Consuming:** decoding looks up the writer's schema by the id in the record (cached) and resolves it against your
  type. Data written with an older or newer compatible version still reads: fields are matched by name or alias,
  unknown ones are skipped, missing fields read as their defaults (`Option` fields: `.None`), and numbers widen (`int`
  to `long`, and so on). See "Evolving a schema" below.
- **Failures:** a record that isn't framed, has an id the registry doesn't know, or doesn't read as your type comes back
  as `Undecodable`, for a dead-letter topic. A registry that can't be reached fails the call instead, because that's
  not the record's fault: retry, don't park it.
- **Wiring:** `Registry.Live(url)` needs `http.Client`, so TLS, auth headers (`http.Client.Bearer`,
  `http.Client.DefaultHeader` for basic auth, see "Registry auth" below) and retries come from HTTP layers. `Registry.Memory` is an in-memory
  registry for tests. Like a real one, it shares ids across subjects and refuses a version that isn't backward
  compatible with the subject's latest.

### Registering, looking up, or the latest version

`kafka.avro.writer` registers the type's schema, which needs write access to the registry. Producers that may only read it
pick another `RegisterMode`, as Confluent's serializer settings do:

```blood
let w = kafka.avro.writer_with(orders, kafka.avro.WriterConfig { mode: .LookUp })?      // or .Latest, .Register
let w = kafka.avro.writer_with(orders, kafka.avro.WriterConfig { mode: .LookUp, normalize: true })?
```

| `RegisterMode` | Confluent | What happens at `writer_with` |
|---|---|---|
| `Register` (the default) | `auto.register.schemas=true` | `POST /subjects/{s}/versions`: the type's schema becomes the subject's next version if it isn't one yet |
| `LookUp` | `auto.register.schemas=false` | `POST /subjects/{s}`: the id of the type's schema under the subject. Nothing is registered: a subject without versions (40401) or without this schema (40403) fails with `NotFound`, naming which |
| `Latest` | `use.latest.version=true` | `GET /subjects/{s}/versions/latest`, then `avro.check_reads(latest, type's schema)`, as `latest.compatibility.strict` does. Records carry the latest version's id and are written in its shape (a field the type lacks gets its default). If the latest can't read what the type writes, it fails with `Unusable`. Writing in the latest's shape goes through `avro.Value` and parses that version's JSON per record, so it is the slow path |

`normalize: true` adds `?normalize=true` to registering and looking up (`normalize.schemas`), so the registry treats
schemas that differ only in layout, key order or how names are spelled as one. Confluent refuses `use.latest.version`
together with `auto.register.schemas`; here that's one enum, so there's nothing to refuse.

The same operations are on the `Registry` service: `Registry.register(subject, schema, options)`,
`Registry.lookup(subject, schema, options)` and `Registry.latest(subject)` (a `SubjectVersion` with `subject`,
`version`, `id` and the parsed `schema`). `Registry.Memory` answers like Confluent: versions count from 1 per
subject, ids are shared across subjects, and a lookup or `latest` tells a missing subject from a missing schema.

### Registry auth

Credentials go on the HTTP client, as layers under `Registry.Live`. Basic auth, Confluent's
`basic.auth.credentials.source=USER_INFO` with `basic.auth.user.info=user:password`:

```blood
provide { std.sys.Host } {
    let user = std.sys.Env.var("REGISTRY_USER") ?? ""
    let password = std.sys.Env.var("REGISTRY_PASSWORD") ?? ""
    provide {
        http.DnsLookup,
        http.ClientFetch(http.ClientFetchConfig {}),     // HTTPS to public addresses only, by default
        http.Client.DefaultHeader("Authorization", kafka.avro.basic_auth(user, password)),
        kafka.avro.Registry.Live("https://registry.example.com"),
    } {
        let w = kafka.avro.writer_with(orders, kafka.avro.WriterConfig { mode: .LookUp })?
        // ...
    }
}
```

A bearer token (`bearer.auth.credentials.source=STATIC_TOKEN`) is `http.Client.Bearer(token)` in place of the
`DefaultHeader` line. `http.Client.Live` works in place of `http.ClientFetch(..)` too, with `std.tasks.Tasks` provided.

`kafka.avro.basic_auth(user, password)` builds the header value, `Basic ` and base64 of `user:password`, and wipes
the `user:password` text it makes on the way. The layers take the value over and wipe it when they're dropped.
Nothing in `kafka.avro` logs requests, and `RegistryError` messages hold the registry's answer, never request headers.
Don't put credentials in the URL: the HTTP client refuses `https://user:password@host` and its error would repeat
the URL, so `Registry.Live` refuses such a URL itself, without repeating it.

### Subject names

A topic's schemas go under `<topic>-value` and `<topic>-key` by default (Confluent's `TopicNameStrategy`). A
`SubjectNaming` in the `WriterConfig` picks one of the others, as Java's `key.subject.name.strategy` and
`value.subject.name.strategy` do on the serializer:

```blood
let events: kafka.Topic<str, kafka.avro.Avro<Order>> = kafka.Topic { name: "events" }
let w = kafka.avro.writer_with(events, kafka.avro.WriterConfig { value_naming: .TopicRecordName })?   // events-shop.Order
let invoices: kafka.Topic<kafka.avro.Avro<InvoiceKey>, kafka.avro.Avro<Invoice>> = kafka.Topic { name: "invoices" }
let iw = kafka.avro.writer_with(invoices, kafka.avro.WriterConfig { key_naming: .RecordName })?      // shop.InvoiceKey
```

| `SubjectNaming` | Confluent | Subject |
|---|---|---|
| `TopicName` (the default) | `TopicNameStrategy` | `<topic>-value`, `<topic>-key` |
| `RecordName` | `RecordNameStrategy` | the record's full name, `shop.Order`, shared by every topic that carries it |
| `TopicRecordName` | `TopicRecordNameStrategy` | `<topic>-<full name>`, `events-shop.Order` |

The last two let one topic carry several record types, each with its own versions. As in Java, they need a record: a
schema of another kind fails with `Unusable`. `kafka.avro.value_subject(topic, config)` and `key_subject` give a
topic's subjects, and `kafka.avro.subject_name(naming, topic, .Value, schema)` the subject for any schema, for calling
`Registry` directly. Decoding doesn't care how a schema was named: the record
carries its id.

### Schema references

A Confluent schema may take named types from other subjects instead of defining them: its `references` list each
type's `name` (for Avro, the full name), `subject` and `version`. Reading follows them. `Registry.schema(id)` and
`Registry.latest` fetch each referenced version (`GET /subjects/{subject}/versions/{version}`), its own references
first, parse them, and parse the schema with their types (`avro.Schema.parse_with`). Every version fetched is cached,
so a type shared by many schemas is fetched once, and references that go round in a circle fail with `Unusable`
instead of looping. So records whose schemas Java producers registered with references decode like any others.

Writing with references is possible, but writers don't do it on their own. A derived schema always contains its named
types, and the registry takes it as it is. To share a type through a subject, register it there, then register the
schemas that use it with a reference:

```blood
let _ = kafka.avro.Registry.register("shop.Money", Money.avro_schema(), kafka.avro.SchemaOptions {})?
let refs: Vec<kafka.avro.SchemaReference> = [kafka.avro.SchemaReference { name: "shop.Money", subject: "shop.Money", version: 1 }]
let id = kafka.avro.Registry.register("purchases-value", Purchase.avro_schema(), kafka.avro.SchemaOptions { references: refs })?
```

What's sent refers to `shop.Money` by name (`avro.Schema.json_referring`), with the reference alongside. A reference
to a type the schema doesn't have fails before anything is sent. A writer then finds that version with
`RegisterMode.LookUp` or `Latest`. Like a real registry, `Registry.Memory` refuses a reference to a version that
doesn't exist, or that doesn't define the type (422, 42201).

### Types

| Blood | Avro |
|---|---|
| `bool`, `i32`, `i64`, `f32`, `f64`, `str` | `boolean`, `int`, `long`, `float`, `double`, `string` |
| `avro.Bytes` | `bytes` (a `Vec<u8>` is an `array`, like any other `Vec`) |
| `Option<T>` | `["null", T]`, default `null` |
| `Vec<T>` | `array` |
| `std.Map<str, V>` | `map` (entries in the map's order) |
| a struct or payload-free enum with `@derive(avro.Avro)` | `record`, `enum` |
| `std.time.Date` | `date` |
| `std.time.Timestamp` | `timestamp-millis`; `@avro.Avro(unit: "micros")` or `"nanos"` for others |
| `std.time.DateTime` | `local-timestamp-millis` (no time zone); `unit` as above |
| `std.time.TimeOfDay` | `time-millis`; `unit: "micros"` for `time-micros` |
| `std.Uuid` | `uuid` on a `string` (a `fixed` of 16 reads too) |
| `avro.Decimal` | `decimal` on `bytes` (a `fixed` reads too); the field must say `@avro.Avro(precision: 10, scale: 2)` |

The derive checks the attributes at compile time: a decimal field without a precision, a `unit` on a field that
isn't a time, or an unknown unit is a compile error.

Unlike plain Avro, units are converted when reading. Data written as `timestamp-micros` and read by a
`timestamp-millis` field gives the right instant, not a time 1000 times too far away. A decimal written at
another scale keeps its value, and writing rescales to the schema's scale but refuses to round. A plain `long` and a
timestamp don't read as each other, and `check_reads` says so. `avro.Decimal` holds an `i64` unscaled value, so 18
digits at most.

### Evolving a schema: aliases and defaults

A field added in a new version needs a default, so data written before it still reads. `Option` fields default to
`null` by themselves; others say it as JSON, in the form the Avro spec gives for the field's type. Renaming a field or
a type keeps the old name as an alias, so data written under it still reads. An enum can name a fallback variant,
which a symbol it doesn't know (added by a newer writer) reads as:

```blood
@derive(avro.Avro)
@avro.Avro(name: "shop.Purchase", aliases: "Order")  // was shop.Order; comma-separated, short names in the namespace
struct Purchase {
    id: i64
    @avro.Avro(aliases: "customer_id")             // the field's old name
    customer: str
    @avro.Avro(default: "1")                        // JSON: a number
    quantity: i32
    @avro.Avro(default: "\"pcs\"")                  // a string, quoted
    unit: str
    @avro.Avro(default: "{\"sku\":\"x\",\"quantity\":1}")
    line: Line                                      // a record as an object; its own defaults fill the gaps
    @avro.Avro(default: "\"s\"")
    pick: Option<str>                               // ["string", "null"]: the default's branch goes first
    @avro.Avro(precision: 9, scale: 2, default: "\"\\u0001\\u00e2\"")
    price: avro.Decimal                             // bytes as a string, one character per byte: 4.82
}

@derive(avro.Avro)
enum State {
    @avro.Avro(fallback: true)                      // the enum's Avro "default"
    Placed
    Shipped
}
```

Blood attributes take a string, a number, a bool, a function or a variant, not a list, so `aliases` is one
comma-separated string. A logical type's default is written as its base: a `date` as days, a timestamp as a number in
its unit, a decimal as its bytes.

The derive checks a default while compiling. When the field's type is one this package maps itself (numbers,
strings, `Option`, `Vec`, the logical types), a default that isn't JSON or doesn't fit is a compile error naming the
field:

```
rejected derive_attr: n: the default `"x"` doesn't fit the field: expected a long, got "x"
```

For a field of another derived type or a hand-written impl, the deriver can't see the schema, so the derive also emits a constant, `<T>_AVRO_DEFAULTS_FIT`,
that checks every default against the real schema when the code is built: a bad one stops the build (`blood test`,
`blood build`; not `blood check`, which doesn't evaluate constants) with `invalid_const_expression:
assertion_failed (...Purchase_AVRO_DEFAULTS_FIT)`, pointing at the `@derive`.

Resolution follows the spec, checked against Apache Avro 1.12 (`avro/resolve_tests.blood`):
- Fields match by name, then by the reader's aliases. Named types (records, enums, fixed) match by name without
  namespace or by an alias that is the writer's full name, as Java's `SchemaCompatibility` does. A record renamed
  without an alias doesn't read, and `check_reads` says so.
- A symbol the reader's enum lacks reads as its default, and fails without one.
- A union default may fit any branch, as in Avro 1.12; the first it fits is used.
- `Schema.parse` checks defaults as Java's parser does, so it takes any schema a registry holds. Java doesn't check an
  enum default's symbol or a fixed default's size there; those fail when a reader needs the default, saying why.

### Avro keys

A key is Avro when its type is `kafka.avro.Avro<K>`, registered under `<topic>-key`:

```blood
let invoices: kafka.Topic<kafka.avro.Avro<InvoiceKey>, kafka.avro.Avro<Invoice>> = kafka.Topic { name: "invoices" }
let w = kafka.avro.writer(invoices)?              // registers invoices-key and invoices-value
let r = w.record(kafka.avro.Avro { value: InvoiceKey { country: "no", number: 42 } }, kafka.avro.Avro { value: invoice })?
let gone = w.tombstone(kafka.avro.Avro { value: InvoiceKey { country: "no", number: 42 } })?
// w.key_schema_id() and w.value_schema_id() are the ids the records carry
```

A framed key holds its schema id, and Kafka partitions and compacts by the key's bytes. So a new version of the key
schema sends the same key to another partition, and compaction no longer sees old and new records as the same key.
Change a key schema only together with a new topic. Plain keys (`str` and the other `kafka.format` types) beside an
Avro value are just `kafka.Topic<str, kafka.avro.Avro<V>>`.

### Which key type

The key's bytes decide it. A registry-framed key starts with a zero byte and a 4-byte schema id. `V` below is
`kafka.avro.Avro<T>` for any Avro `T`.

| Producer (Java terms) | Blood |
|---|---|
| `StringSerializer` key, Avro value | `kafka.Topic<str, V>` |
| `IntegerSerializer` / `LongSerializer` / `DoubleSerializer` key (no key schema) | `kafka.Topic<i32, V>` / `<i64, V>` / `<f64, V>` |
| `ByteArraySerializer` or JSON key | `kafka.Topic<Vec<u8>, V>`, `kafka.Topic<kafka.format.Json<T>, V>` |
| `KafkaAvroSerializer` key of schema `"int"`, `"long"`, `"string"` | `kafka.Topic<kafka.avro.Avro<i32>, V>`, `Avro<i64>`, `Avro<str>` |
| `KafkaAvroSerializer` record key | `kafka.Topic<kafka.avro.Avro<K>, V>` with `K` deriving `avro.Avro` |

The value can be any Avro type: a record, an enum, a primitive (`kafka.avro.Avro<i64>`) or an array. With an
`Avro<Option<T>>` value, a framed null and a tombstone are different things: the first decodes as
`.Some(Avro { value: .None })`, the second as `.None`. Picking the wrong layout doesn't misread keys: the record comes
back `Undecodable` with part `key` (`an i32 is 4 bytes, not 6`, `4 bytes are too short for a schema registry frame`).
The heuristic has one limit: 8 bytes of a small `long` (`LongSerializer`) start with a zero byte, so read as Avro keys
they pass for a frame of schema id 0 and fail as `the schema registry has no schema with id 0` (or misread, if the
registry has a schema with id 0). Avro keys widen like values, so
`kafka.Topic<kafka.avro.Avro<i64>, V>` reads `"int"` keys too. `kafka_avro/permutations_tests.blood` covers each row.

A plain format of your own beside an Avro part implements `kafka.avro.Part` too (`framed` false, `part_schema`
`.None`, and its `decode` in `read_part`); the built-in plain formats already do.

### Why two spellings

Blood traits are strictly pure: a trait method can't declare `needs { .. }` (the compiler refuses it), and there is
no effect polymorphism or associated types. So a format can't carry the registry into `Topic.writer()` or
`Topic.decode`, as zio-kafka's `Serde[R, A]` or fs2-kafka's effectful `Serializer[F, A]` do. What needs the registry
is a function that says so: `kafka.avro.writer` and `kafka.avro.decode` take any `kafka.Topic` whose parts are
`kafka.avro.Part`s and declare `needs { Registry }`; `Topic.writer()` and `Topic.decode` take plain formats and need nothing.
Everything after setting up the writer is shared: the `Writer` frames each part as its registry settled it
(`kafka.format.Framing`), and the pure `kafka.format.Wire` trait writes it.

### On its own

`avro` also works without Kafka: `avro.encode`/`avro.decode` for plain Avro binary, `Schema.parse` and
`Schema.canonical` (Parsing Canonical Form), `avro.check_reads(reader, writer)` for compatibility, `avro.Value`
for data without a Blood type, and `avro.read_as(reader, writer, bytes)` to resolve such data against another schema.

Everything fails with `avro.Error`, a closed enum, so a caller can act on the kind: `Truncated { what }` (the bytes
were cut short), `Mismatch { want, got }`, `MissingField { name }`, `NoValue { name }`, `UnknownSymbol { symbol }`,
`Incompatible` (the writer's schema doesn't read as the reader's), `BadSchema`, `BadDefault`, `OutOfRange`,
`Malformed`, and `At { path, error }` for any of them inside a field, item or map value. `show()` gives the sentence
(`lines: [0]: sku: expected string, got int`), and `innermost()` the error without its paths:

```blood
let r = try avro.decode<Order>(writer, bytes)
match r {
    .Ok(order) => handle(order)
    .Err(e) => match e.innermost() {
        avro.Error.Truncated { .. } => wait_for_more()
        avro.Error.Incompatible { .. } | avro.Error.MissingField { .. } => park(e.show())
        _ => reject(e.show())
    }
}
```

### Speed: the direct path

`encode` writes a derived type's bytes straight into the output (`Avro.write_avro`), and `decode` reads them
straight into the type (`Avro.read_avro`) when the writer's schema is the type's own: the same types, names, fields
and symbols in the same order (`avro.same_shape`; defaults and aliases don't count). Only data written with another
schema goes through `avro.Value` and resolution. A derived type's schema is built once, while compiling, into a
constant `<T>_AVRO_SCHEMA`, so `T.avro_schema()` costs nothing. A `kafka.Writer` writes an `Avro<T>` part straight
into the record's buffer after the registry frame, and `kafka.avro.decode` reads it directly whenever the schema behind
the record's id is the reader's own.

`blood bench -k avro` (`avro/bench_tests.blood`), on an `Order` with three lines, median per call (two runs on
one laptop, so roughly):

| | direct | through `avro.Value` |
|---|---|---|
| encode | 65 ns | 810 ns |
| read the bytes into the type | 60 ns | 790 ns (`read` + `from_avro`) |
| `decode` with the type's own schema as the writer's (compares the schemas first) | 170 ns | 1.7 µs (resolving) |

Before, `encode` also built the schema on every call: about 2.3 µs. `avro/direct_tests.blood` checks on random
values that both paths write the same bytes and read the same values, and the Java vectors run through the direct
path.

`write_avro` and `read_avro` are required: a trait default body trips a compiler fault in Blood 0.0.19
(`inconsistent check input`). A hand-written impl that has no faster way can go through `to_avro` and `from_avro`:

```blood
fn write_avro(x: Money, opts: avro.FieldOpts, mut out: std.bytes.Bytes) fails { avro.Error } { avro.write_via_value(x, opts, mut out)? }
fn read_avro(opts: avro.FieldOpts, bytes: [u8], mut at: u64) -> Money fails { avro.Error } { avro.read_via_value(opts, bytes, mut at)? }
```

### `.avsc` files

Two more packages, both in Blood: `avro.avsc` is the library, `avsc` its command line.

**Out, from types to `.avsc`.** `avro.avsc.write(dir, schemas)` writes each schema to `<dir>/<full name>.avsc`,
laid out byte for byte as Java's `Schema.toString(true)` does (`avro.avsc.pretty`). `avro.avsc.check(dir, schemas)`
fails when the directory doesn't hold exactly those files: one missing, one that differs, or an extra `.avsc` file
nothing writes (the directory belongs to these schemas). Each difference says whether the canonical form changed
(other bytes on the wire) or only defaults, logical types or layout, and shows the first line that differs. Put the
check in a test, so CI fails when a committed `.avsc` drifts from its Blood type:

```blood
test "schemas/ matches the Avro types" {
    provide { std.sys.SystemFs, std.sys.SystemEnv } {
        avro.avsc.assert_synced("schemas", [Order.avro_schema(), Invoice.avro_schema()])
    }
}
```

```sh
blood test -k schemas/                       # check: fails, naming each file that drifted
AVRO_AVSC_WRITE=1 blood test -k schemas/     # write the files again
```

`assert_synced` is `avro.avsc.sync` as a test assertion: it checks, or writes when `AVRO_AVSC_WRITE` is set. Test
paths are relative to the workspace root. The library fails with `avro.avsc.Error`: `OutOfDate { dir, problems }`
(one line per drifted file), `Clash`, `Unnamed`, `Io`, `BadDefault`, `Unparsed`, and for `generate`, `Invalid` input or
`Unsupported` schemas. The package depends on `avro.avsc` (a test dependency is enough).

**In, from `.avsc` to Blood.** From the workspace root:

```sh
blood run avsc.main -- gen --namespace shop.schema --out shop/schema.blood schemas/shop.Order.avsc schemas/shop.Invoice.avsc
blood run avsc.main -- check --namespace shop.schema --out shop/schema.blood schemas/shop.Order.avsc schemas/shop.Invoice.avsc
blood run avsc.main -- pretty some.avsc      # print a schema in the layout `write` uses
```

`gen` writes the Blood source (to stdout without `--out`), and `check` exits 1 when the file isn't what `gen` would
write, for CI. The arguments are parsed by Blood's `cli` package (`@derive(cli.Command)`), so `--help` (also after a
command), `--version` and usage errors (exit 2, with the usage line) come from there. Each record becomes a `@derive(avro.Avro)` struct and each enum a payload-free enum, both with
`@avro.Avro(name: "<full name>")`. Types come in the order the schemas first define them, and a named type shared
by several files must be the same in each. A file may refer by name to a type another of the files defines, in any
order: each is parsed once the files it refers to are (`avro.Schema.parse_with(json, known)`). The output depends
only on the arguments, so it can be checked in.

| Avro | Blood |
|---|---|
| `boolean`, `int`, `long`, `float`, `double`, `string` | `bool`, `i32`, `i64`, `f32`, `f64`, `str` |
| `bytes` | `avro.Bytes` |
| `["null", T]`, or `[T, "null"]` with a default other than null | `Option<T>` |
| `array`, `map` | `Vec<T>`, `std.Map<str, T>` |
| `record`, `enum` | a struct, an enum, named by the Avro name without its namespace |
| `date`, `uuid` (on a `string`) | `std.time.Date`, `std.Uuid` |
| `timestamp-*`, `local-timestamp-*` | `std.time.Timestamp`, `std.time.DateTime`, with `unit` unless millis |
| `time-millis`, `time-micros` | `std.time.TimeOfDay`, with `unit: "micros"` for micros |
| `decimal` (on `bytes`) | `avro.Decimal` with `precision` and `scale` |

Names: a type becomes PascalCase (`order_line` gives `OrderLine`), a field snake_case (`customerId` gives
`customer_id`) and an enum symbol PascalCase (`IN_TRANSIT` gives `InTransit`), with `@avro.Avro(name: ..)` keeping the
Avro name wherever it differs. A field named like a Blood keyword is written `r#type`. Namespaces are dropped from
Blood type names, so two types with the same short name (`a.Address`, `b.Address`) fail instead of clashing.

Field defaults become `@avro.Avro(default: "<json>")`, type and field aliases `@avro.Avro(aliases: "a,b")`, and an
enum's default `@avro.Avro(fallback: true)` on its variant (see "Evolving a schema" above). A `doc` becomes a doc
comment; a type without one gets `/// The Avro record ...`. Docs aren't part of a derived schema, so they don't
come back out.

The generated types' schemas have the input's canonical form, and the same JSON, defaults and aliases included,
when the input is in the form the derive writes. `Schema.parse` keeps a default without the whitespace between its
tokens, so the layout of the input doesn't matter. `avsc/testdata/shop.Order.avsc` covers every row, defaults of
every kind, aliases and an enum default, and `avsc/testdata/refs/billing.Invoice.avsc` refers to its types and
carries docs. Both generate `avsc/fixture/shop.blood`, and the types there write `shop.Order.avsc` back byte for byte
(`avsc/main_tests.blood`). What the derive can't express fails, naming the field: other unions, including
`[T, "null"]` without a default other than null and `["null", T]` with one (the derive writes those the other way
round, which reads other bytes), a `fixed` (also as a uuid or a decimal), a decimal above precision 38, and a record
that contains itself. An `Option` field without a default gets `null`, so an input `["null", T]` without one gets it
too.

## Transactions

`transaction` runs a body in a transaction and returns how it ended. Inside the body, a `Txn` token proves the
transaction is open: `send` needs it. `transaction_with` also commits a group consumer's progress in the
transaction, so the input's offsets and the output commit together or not at all, and afterwards hands that
progress back to the group itself: accepted after a commit, retried after an abort, so the input comes back.
This is consume-transform-produce, exactly once:

```blood
/// Reads orders, writes them enriched, and commits both exactly once.
fn enrich_orders(running: || -> bool) needs { kafka.Kafka } fails { kafka.ClientError } {
    let g = kafka.GroupConsumer.new(kafka.GroupConfig {
        group_id: "orders-enricher",
        topics: ["orders"],
        consumer: kafka.ConsumerConfig { isolation: .ReadCommitted },
    })?
    defer g.close()
    let p = kafka.TransactionalProducer.init(kafka.TxnConfig { transactional_id: "orders-enricher" })?
    defer p.close()
    while running() {
        let lease = g.poll()?
        let enriched = enrich(lease)
        let done = lease.done()                         // linear: hand it straight to the transaction
        let outcome = p.transaction_with(mut g, done) { p, t => try {
            let _ = p.send(t, enriched)?
        } }
        match outcome {
            .Committed => {}
            .Aborted { reason } => log_abort(reason)   // rolled back; the input comes back on the next poll
            .Fenced { error } => fail error            // another instance took over this transactional id
            .InDoubt { error } => fail error           // the commit may or may not have happened: restart
        }
    }
}

fn enrich(lease: kafka.Lease) -> Vec<kafka.ProducerRecord> {
    let out: Vec<kafka.ProducerRecord> = []
    for i in 0..lease.len() {
        out.push(kafka.ProducerRecord { topic: "orders.enriched", key: lease.records[i].key.clone(), value: lease.records[i].value.clone() })
    }
    out
}

fn log_abort(reason: kafka.ClientError) { let _ = reason }
```

Without a consumer, `p.transaction { p, t => try { ... } }` does the same for records alone. The body returns
`Result<(), ClientError>`: `.Ok` commits, `.Err(reason)` aborts with that reason. Nothing fails out of either
scope; every way a transaction ends is a `TxnOutcome` (`Committed`, `Aborted { reason }`, `Fenced { error }`,
`InDoubt { error }`).

| Mistake | What happens |
|---|---|
| Sending before `init`, or outside a transaction | Compile error: `send` needs a `Txn`, and only a running transaction hands one out |
| Leaving a transaction open, or ending it twice | Can't be written: the scope starts and ends it, and there is no `begin`, `commit` or `abort` to call |
| Committing offsets without the progress they stand for | Can't be written: offsets go in only as a lease's `Processed`, with `transaction_with` |
| Forgetting to accept or retry the progress after the transaction | Can't happen: `transaction_with` does it |
| `?` between finishing a lease and the transaction | Compile error: `Processed` is linear, so hand it straight to `transaction_with` |
| Forgetting `close` | Compile error; `close` aborts a failed transaction |
| Progress a later poll superseded | `Aborted`: its records may already be another member's |
| A token from another producer, or a transaction inside another's body | Refused at runtime: `send` fails, or the inner transaction ends `Aborted` |
| Going on after being fenced | Runtime: every later transaction ends `Fenced` (the owned API below makes this a compile error) |
| Going on after a commit in doubt | Runtime: the group consumer's `poll` fails (the owned API gives no producer back) |

After a failed transaction whose abort didn't get through, the next transaction aborts what's left of it first, by
bumping the epoch.

A commit whose EndTxn reply is lost is never reported `Aborted`, which would have `transaction_with` hand the
input back to be processed and written a second time:
1. EndTxn(commit) is retried with the same producer id and epoch until `delivery_timeout`, as the Java client
   does. A coordinator that already committed answers the retry with success, one still completing the commit
   with `CONCURRENT_TRANSACTIONS`, which is retried.
2. If the result is still unknown (a retry was refused, the producer was fenced meanwhile, or the deadline
   passed), `transaction_with` settles it by the group's committed offsets, which were part of the transaction.
   First it makes the transaction final at the coordinator: a fence already did; otherwise InitProducerId with the
   current epoch waits out a commit being completed and aborts one that never arrived. Then if the offsets moved,
   it committed (`Committed`, the progress is accepted); if they didn't, it aborted (`Aborted`, or `Fenced` if
   the producer was fenced; the progress is retried).
3. If nothing settles it (a plain `transaction`, which has no offsets to read, or a step of the settling that
   fails), the outcome is `InDoubt { error }`: it may have committed or not. `transaction_with` then neither
   accepts nor retries the progress, nothing accepted is committed any more (not even by `close`), and the group
   consumer's `poll` fails from then on. Treat it like `Fenced`: stop, close both, and start the instance again.
   The new producer's `init` finishes the transaction, so the group's committed offsets, read when the new
   consumer first polls (after `init`, as above), say where to resume.

### Owning the producer

The scoped API above leaves the producer in scope after it's fenced; using it again fails only at runtime.
The second API moves the producer into the transaction and hands it back through how it `Ended`. A fenced
producer just isn't there any more:

```blood
/// Sends each batch in its own transaction until the producer is fenced (or a commit is in doubt), and gives
/// it back otherwise.
fn send_batches(move producer: kafka.TransactionalProducer, batches: [Vec<kafka.ProducerRecord>]) -> Option<kafka.TransactionalProducer> needs { kafka.Kafka } {
    loop (p: kafka.TransactionalProducer = producer, i: u64 = 0) {
        if i == batches.len() { break .Some(p) }
        let t = match move p.open() {
            .Open { txn } => txn
            .NotOpened { producer, .. } => continue(producer, i)     // try again
            .Fenced { .. } => break .None                            // no producer to misuse
        }
        let sent = try t.send(batches[i])
        match move (if sent.is_ok() { t.commit() } else { t.abort() }) {
            .Committed { producer } => continue(producer, i + 1)
            .Aborted { producer, .. } => continue(producer, i)
            .Fenced { .. } | .InDoubt { .. } => break .None
        }
    }
}
```

With a consumer, `t.commit_with(mut g, done)` commits the progress in the transaction and hands it back like
`transaction_with`; to abort instead, `g.retry(done)` and `t.abort()`. `Ended.InDoubt { error }` mirrors
`TxnOutcome.InDoubt`: the producer is gone, as after a fence.

Why both exist:
- **Scoped API.** The producer stays a local guarded by `defer p.close()`, so `?` works around transactions.
  Fencing is a runtime outcome. Use it when transactions are one part of a larger program.
- **Owned API.** Fencing is a type-level fact, and every way a transaction ends must be matched. The cost: while a
  transaction is open the producer lives inside it, so `defer` can't guard it, and every fallible step in between
  must be handled rather than `?`-ed. Use it for a dedicated loop where being fenced must end this instance's work.

Both run on one implementation (starting, the group's offsets, ending, the progress bookkeeping), and a producer
can switch between them between transactions.

## Broker errors

Every error code of Kafka 3.9 is a variant of `kafka.protocol.ErrorCode`, and `ErrorCode.reaction` puts each one
in exactly one class. The match has no wildcard, so a code added without a class doesn't compile. A broker's
refusal reaches you as `ClientError.Broker { error: ErrorCode, .. }`, so you can match on the variant
(`.Broker { error: .TopicAuthorizationFailed, .. }`) instead of comparing numbers. The classes follow the Java
client's exceptions:

| Reaction | What the client does | Examples |
|---|---|---|
| `Retry` | sends the request again after a backoff | `REQUEST_TIMED_OUT`, `COORDINATOR_LOAD_IN_PROGRESS`, `NOT_ENOUGH_REPLICAS`, `CONCURRENT_TRANSACTIONS` |
| `RefreshMetadata` | reloads metadata (leaders, topics, controller), then retries | `NOT_LEADER_OR_FOLLOWER`, `UNKNOWN_TOPIC_OR_PARTITION`, `NOT_CONTROLLER` |
| `RefreshCoordinator` | looks up the group or transaction coordinator again, then retries | `NOT_COORDINATOR`, `COORDINATOR_NOT_AVAILABLE` |
| `Rejoin` | the group member rejoins; a commit is refused with `.Rebalancing` | `REBALANCE_IN_PROGRESS`, `ILLEGAL_GENERATION`, `UNKNOWN_MEMBER_ID` |
| `Fence` | the transactional producer is fenced for good | `PRODUCER_FENCED`, `INVALID_PRODUCER_EPOCH` |
| `Abort` | the transaction must be aborted; the producer goes on | `TRANSACTION_ABORTABLE`, `OUT_OF_ORDER_SEQUENCE_NUMBER` |
| `Fail` | the error goes to the caller | authorization errors, `FENCED_INSTANCE_ID`, `MESSAGE_TOO_LARGE`, unknown codes |

Retries stop after `ClientConfig.retries`, except for producing, which retries until `delivery_timeout` (see
"Producing"). A few requests handle a code their own way first: a fetch resets an
`OFFSET_OUT_OF_RANGE` position (per `OffsetReset`) and fails on `CORRUPT_MESSAGE` (fetching again returns the
same bytes), an idempotent produce takes `DUPLICATE_SEQUENCE_NUMBER` as already written, a produce splits a batch refused
with `MESSAGE_TOO_LARGE` or `RECORD_LIST_TOO_LARGE`, a join retries
`MEMBER_ID_REQUIRED` with the id it was given, and `create_topics(.., .CreateIfMissing)` accepts `TOPIC_ALREADY_EXISTS`.

## Quotas and throttling

A broker over a client quota answers at once and asks the client, with the response's `throttle_time_ms`, to
send nothing more on that connection for a while (KIP-219). The client honours it as the Java client does,
which mutes the connection: the next request to that broker waits until the time is up, on the layer's clock.
Requests to other brokers don't wait. In every version this client speaks, every response but ApiVersions and
the SASL ones carries the field, so a throttle from any of them holds the broker (a `Produce` with acks=0 gets no
response, so it can't be throttled this way).

## Events and metrics

What the client does is reported as typed events, `kafka.Event`, to a service, `kafka.Events`: every request
(API key, broker, latency, connection error), each retry and how long it waited, broker throttles, connections
opened and closed (and whether they broke), partitions a group consumer was assigned or gave up, producer epoch
bumps, and how each transaction ended. A layer on top of `Kafka.Live`, `kafka.Kafka.Observed`, sends them there;
the layer chosen for `Events` decides what happens to them:

| Layer | What it does |
|-------|--------------|
| `Events.Silent` | Drops them (the default of a `main` that names `kafka.Events` without providing it) |
| `Events.Counting` | Adds them up in `kafka.EventCounts`, read with `kafka.EventMetrics.counts()` |
| `Events.Logging` | Writes each one to `std.Log` under the target `kafka`: requests and retries at debug, failures, throttles and broken connections at warn, the rest at info |

```blood
fn main() needs { std.Log } fails { kafka.ClientError } {
    provide { std.sys.Host, kafka.Network.Live, kafka.Kafka.Live(kafka.ClientConfig { bootstrap: "localhost:9092" }), kafka.Events.Logging, kafka.Kafka.Observed } {
        let p = kafka.Producer.new(kafka.ProducerConfig {})?
        let sent = try p.send([kafka.ProducerRecord { topic: "orders", value: .Some(std.bytes.of_str("o-1")) }])
        if sent is .Err(e) { fail e.cause }
    }
}
```

Code that uses the client doesn't change: it still says `needs { kafka.Kafka }`, and `Kafka.Observed` provides
`kafka.Kafka` itself, wrapping the `Kafka.Live` below it. Without it, `Kafka.Live` makes no events at all, so
a client that isn't observed pays nothing for them: no event is built, kept or sent. `Kafka.Observed` reports
what happens from when it starts, so the bootstrap connection `Kafka.Live` opened before isn't among them.
To feed metrics elsewhere, write a layer of your own, with a service of your own to read it:

```blood
service SlowCount {
    fn slow_requests() -> u64;
}

/// Counts the requests that took a second or more.
layer kafka.Events.SlowRequests: kafka.Events, SlowCount {
    let slow: std.sync.Shared<std.sync.Mutex<u64>> = std.sync.Shared.new_mutex(0u64)

    fn emit(e: kafka.Event) {
        if e is .Request { latency, .. } && latency >= std.time.seconds(1) {
            slow.with_mutex { n => n += 1 }
        }
    }
    fn slow_requests() -> u64 {
        slow.with_mutex { n => n }
    }
}
```

In tests, `Events.Counting` checks what the client did against the memory broker:

```blood
test "a throttled send is counted" {
    provide { std.sys.Clock.Test, kafka.Network.Memory } {
        kafka.MemoryControl.create_topic("orders", 1)
        provide { kafka.Kafka.Live(kafka.ClientConfig { bootstrap: kafka.memory_bootstrap() }), kafka.Events.Counting, kafka.Kafka.Observed } {
            kafka.MemoryControl.throttle_next(kafka.protocol.PRODUCE.key, std.time.seconds(1))
            let p = kafka.Producer.new(kafka.ProducerConfig {})?
            let sent = try p.send([kafka.ProducerRecord { topic: "orders", value: .Some(std.bytes.of_str("o-1")) }])
            assert sent.is_ok()
            let counts = kafka.EventMetrics.counts()
            assert counts.throttles == 1 && counts.failed_requests == 0
        }
    }
}
```

The Java client's counterparts are its metrics (`request-latency-avg`, `record-retry-total`,
`produce-throttle-time-avg`, `connection-creation-total`, ...), its `ConsumerRebalanceListener` and its interceptors.
Here they are one typed stream, provided like any other service rather than registered at runtime.

## Protocol versions

Each connection starts with ApiVersions. Then, for every API, the client uses the newest version that both it and
the broker speak. The client's ranges live in `kafka/protocol/header.blood`, and every encoder and decoder handles
every version in its range. Old brokers get the classic encodings (plain strings and arrays, request header v1,
response header v0). Newer ones get the flexible encodings (compact types, tagged fields).

The types make it impossible to send a version the broker didn't agree to:
- `Version<A>` is a version of one API (`A` is a marker type such as `FetchApi`). Only `kafka.protocol` can create
  one: from the ranges agreed on a connection (`Versions.get<A>()`) or, on the serving side, from a request header
  checked against the offered range. A `Version<FetchApi>` can't be handed to the Produce encoder.
- Encoders take a `Header<A>`, and decoders take the `Version<A>` the request went out in. The client hands the
  header to the encoder through a closure, so library code never picks a version itself. Inside the package
  every request goes through one private `call`, which asks the `Kafka` layer for the versions agreed with that
  broker, encodes, and hands the frame back to the layer to send:

  ```blood
  let reply = call(node, default_options()) { h => kafka.protocol.encode_fetch_request(h, req) }?
  let resp = kafka.protocol.decode_fetch_response(mut kafka.wire.Decoder.new(reply.body), reply.version)?
  ```
- A connection's `Versions` is empty until the handshake has filled it, so before that nothing but ApiVersions
  can be encoded.

If the broker answers the first ApiVersions (v3) with UNSUPPORTED_VERSION, which brokers older than 2.4 do, the
client asks again in the broker's newest version. If there's no common version of Metadata, Produce, Fetch or
ListOffsets, the connect fails. For any other API, the call that first needs it fails, before anything is sent.
The error names the API and both ranges, e.g. `no common version of Fetch: this client speaks Fetch versions 10 to
12, the broker offers 4 to 9 (Kafka 2.1 or newer is required)`.

Some features need a newer version than the minimum. These calls raise the floor for that one request
(`CallOptions.feature` on that `call`) and say what needs it, e.g. `static membership (a group instance id) needs JoinGroup versions 5
to 6, but the broker offers 0 to 4`.

### The ranges

Each minimum is the newest version Kafka 2.1 speaks. That makes Kafka 2.1 the oldest supported broker, the first
one with zstd and the fetch and produce versions this client relies on. Every minimum is also at or above the
versions Kafka 4.0 still accepts (KIP-896 removed the older ones), so the same ranges work against 2.1 through 4.x.
A maximum is the newest version worth its cost: the first flexible version, plus anything cheap that adds
something.

| API | Versions | Flexible from | Above the minimum |
|-----|----------|---------------|-------------------|
| Produce | 7 to 9 | 9 | v8: per-record errors and an error message |
| Fetch | 10 to 12 | 12 | v11: rack id, preferred read replica; v12: last fetched epoch |
| ListOffsets | 4 to 6 | 6 | |
| Metadata | 7 to 9 | 9 | v8: authorized operations |
| OffsetCommit | 6 to 8 | 8 | v7: group instance id |
| OffsetFetch | 5 to 6 | 6 | |
| FindCoordinator | 2 to 3 | 3 | |
| JoinGroup | 3 to 6 | 6 | v5: group instance id |
| Heartbeat | 2 to 4 | 4 | v3: group instance id |
| LeaveGroup | 2 to 5 | 4 | v3: a members list; v5: a reason the broker logs |
| SyncGroup | 2 to 5 | 4 | v3: group instance id; v5: protocol type and name, which the broker checks |
| SaslHandshake | 1 | never | |
| ApiVersions | 0 to 3 | 3 | v1: throttle time; v3: client software name and version |
| CreateTopics | 3 to 7 | 5 | v4: broker default partitions and replication factor; v5: the result config; v7: topic id |
| DeleteTopics | 3 to 6 | 4 | v5: error message; v6: topics by name or id |
| InitProducerId | 1 to 4 | 2 | v3: bump the epoch of a known producer id |
| AddPartitionsToTxn | 1 to 3 | 3 | |
| AddOffsetsToTxn | 1 to 3 | 3 | |
| EndTxn | 1 to 3 | 3 | |
| TxnOffsetCommit | 2 to 3 | 3 | v3: generation, member id and group instance id (fencing of zombie group members) |
| SaslAuthenticate | 0 to 2 | 2 | v1: session lifetime |

Left out on purpose:
- Fetch 13+ and Metadata 10+ identify topics by id. That's a different shape everywhere, for nothing this client
  uses.
- Produce 10+, AddPartitionsToTxn 4+, EndTxn 4+ and the other KIP-890 versions (transaction verification on the
  broker) only pay off on the newest brokers, and change how a transaction is driven.
- OffsetFetch 7 (`require_stable`) and 8+ (many groups per request), JoinGroup 7+ and ApiVersions 4 add nothing
  for this client yet.

On older brokers, some features are missing:
- Static membership (`GroupConfig.membership: .Static { instance_id }`) needs Kafka 2.3. Older brokers get a clear error, not a
  silent dynamic member.
- CreateTopics with -1 partitions or replication factor needs Kafka 2.4.
- Before Kafka 2.5, TxnOffsetCommit carries no generation, so a zombie group member's transactional commit is
  fenced by the transaction alone.
- Before Kafka 2.5, InitProducerId can't bump the epoch of a known producer id. A producer that has to recover
  starts again with a new id.

## Sealed state

Fields that hold a guarantee are `priv`: other packages can read them but can't write or borrow them mutably.
So `p.config.delivery = .FireAndForget` on a `TransactionalProducer` (transactional records with acks=0),
`g.consumer.seek(..)` on a `GroupConsumer` (around the group's lease and offset bookkeeping), or changing a
`Producer`'s delivery or a `Consumer`'s positions doesn't compile (`sealed_field_write`). The `Kafka` service's
raw operations (sending a frame, forgetting the controller) are private operations of the service, which only
`kafka` itself can call, and the cluster state behind `Kafka.Live` is a private type. Starting, committing or
aborting a transaction, and sending offsets into one, are `priv` methods of `TransactionalProducer`, so only the
scopes and `OwnedTxn` do them (`dot_call` from outside). Everything else that isn't user API is `priv` too: the
helpers behind producing, fetching, the group protocol and the memory broker, so other packages see only what this
README documents. Blood keeps a `priv` method in its own file, so internals shared between files are `priv` free
functions (`poll_into(mut consumer, ..)`), which the package's own files can call. `tools/compile-fail/check.sh`
checks that each of these is refused, and CI runs it.

## Testing without a broker

`Kafka.Live` reaches brokers only through the `Network` service. `Network.Live` is TCP/TLS; an application
provides it next to the host services: `provide { std.sys.Host, kafka.Network.Live, kafka.Kafka.Live(config) }`.
Tests provide `Network.Memory` instead, an in-process broker (one node unless a test adds more), under the same
`Kafka.Live`, pointed at `kafka.memory_bootstrap()`. With it and the std test clock, code that needs
`kafka.Kafka` runs without sockets or containers, deterministically. `Network.Memory` needs only the clock: a
`Link` holds no socket, just an id the layer that opened it knows its connection by, so the memory layer never
handles a live connection. Randomness comes through `Network.entropy` too (SCRAM nonces, the jitter of retry
backoffs):

```blood
test "an order is published" {
    provide { std.sys.Clock.Test, kafka.Network.Memory, kafka.Kafka.Live(kafka.ClientConfig { bootstrap: kafka.memory_bootstrap() }) } {
        kafka.MemoryControl.create_topic("orders", 1)
        publish(Order { id: 1, item: "lamp" })?                           // from "Connecting"
        assert kafka.MemoryControl.end_offset("orders", 0) == 1
    }
}

test "a rebalance during a lease is seen, and the commit still lands" {
    provide { std.sys.Clock.Test, kafka.Network.Memory } {
        kafka.MemoryControl.create_topic("t", 3)
        provide { kafka.Kafka.Live(kafka.ClientConfig { bootstrap: kafka.memory_bootstrap() }) } {
            let g = kafka.GroupConsumer.new(kafka.GroupConfig { group_id: "g", topics: ["t"] })?
            defer g.close()
            let first = g.poll()?                                         // joins
            let _ = g.accept(first.release())
            copy_over([kafka.ProducerRecord { topic: "t", partition: .Some(0), value: .Some(std.bytes.of_str("a")) }])?
            let lease = g.poll()?
            kafka.MemoryControl.add_member("g", "zz-ghost", ["t"])        // another member joins mid-batch
            std.sys.Clock.Test.advance(std.time.millis(3_001))           // a heartbeat is due
            let seen = try lease.keep_alive()
            let committed = g.commit(lease.done())?
            assert seen is .Ok(kafka.Membership.Rebalancing)
            assert committed == .Committed
            assert kafka.MemoryControl.committed("g", "t", 0) == 1
        }
    }
}
```

`Kafka.Live` connects when its `provide` is entered, so a test that scripts the broker first (offering other
versions, adding nodes) nests it inside the `provide` of `Network.Memory`, as the second test does.

`MemoryControl` scripts what's hard to provoke on a real cluster:
- `drop_next(api)` drops the connection on the next request for that API, before it is applied.
- `drop_reply_next(api)` applies the next one, then drops the connection: the write happened but the reply was
  lost, the case idempotence exists for.
- `error_next(api, code)` answers the next one with an error code. Some codes do what a broker that sends them
  would: `MEMBER_ID_REQUIRED` on JoinGroup hands out a member id to join again with, and `UNKNOWN_MEMBER_ID` or
  `ILLEGAL_GENERATION` on SyncGroup or Heartbeat makes the coordinator forget the member.
- `delay_next(api, by)` applies and answers the next one, but the reply takes `by` of `std.sys.Clock` time.
  Under `std.sys.Clock.Test` the wait is instant and moves the test clock; past the client's request timeout
  the client sees a timeout (and the write still happened).
- `throttle_next(api, by)` applies and answers the next one with `throttle_time_ms` set to `by`, and holds the
  connection that long, as a broker over a quota does. `early_requests()` counts requests that arrived on a
  held connection, which a client honouring the throttle never sends.
- `fault_after(api, skip, fault)` hits a later request: `skip` requests for that API pass untouched first.
  `fault` is a `MemoryFault` (`.Drop`, `.DropReply`, `.Error { code }`, `.Delay { ms }`, `.Throttle { ms }`). Faults for one API
  queue up in the order scripted and each fires once; `pending_faults()` counts those not fired yet.
- `add_node()` adds a node (node `n` listens on `memory_port(n)`); `move_leader(topic, partition, node)` and
  `move_coordinator(group_or_transactional_id, node)` move work to it. Metadata and FindCoordinator show the
  moves, and the old node answers `NOT_LEADER_OR_FOLLOWER` or `NOT_COORDINATOR`, as a real cluster does.
- `stop_node(node)` breaks a node's connections and refuses new ones until `start_node(node)`;
  `connection_attempts(node)` counts the dials, refused ones included.
- `set_rack(node, rack)` puts a node in a rack, and `add_follower(topic, partition, node)` makes it a follower that
  answers fetches from the leader's log. A leader asked by a consumer in another rack, with a follower in that
  rack that is up, names the follower as the preferred read replica, as `RackAwareReplicaSelector` does;
  `fetches_from(node)` counts the fetches each node answered.
- `add_member` adds another member; `rebalance` starts a rebalance; `expire_members` times out the session.
  `remove_member` takes a member out again, `commit_as` commits as a member (a ghost committing its own
  partitions), and `assignment_of` says what the last SyncGroup gave a member.
- Several real `GroupConsumer`s can share a group: a join counts the others in, they rejoin the new
  generation on their next heartbeat, followers get their share once the leader has synced, and a
  member silent past its session timeout is removed when another one is heard from.
- `expire_transaction` does what the coordinator does to a transaction left open past its timeout: aborts it
  and fences the producer.
- `max_message_bytes(bytes)` sets the broker's `message.max.bytes` (1048588 by default, as on Kafka): a bigger
  batch is refused with `MESSAGE_TOO_LARGE`.

It can also tell you what happened: `committed`, `generation`, `requests`, `transaction_open`, `batch_count`,
`end_offset`, `leader_of`, `coordinator_of`, and `version_used` (the version of an API's last request). The memory broker negotiates like a real one. By default
it offers every version this client speaks (`memory_versions()`). `offer_versions(ranges)` narrows that. To act
like a real release, pass its profile: `kafka_2_1_versions()`, `kafka_2_8_versions()`, `kafka_3_9_versions()`
or `kafka_4_0_versions()` hold the ranges each release's broker offers (4.0's raised minimums from KIP-896
included), generated from its kafka-clients `ApiKeys` into `kafka/memory/kafka_versions.blood`.
`oldest_versions()` offers the oldest version of each API this client speaks, which a test checks is exactly
where Kafka 2.1 tops out. `kafka/memory/versions_tests.blood` runs produce, a group, a transaction and admin
against each profile and checks every API went out in the newest version both sides speak. It covers
producing, fetching, offsets, consumer groups and transactions (fencing, commit and abort markers, offsets
committed with the transaction, read_committed fetches, and a retried EndTxn answered as Kafka's coordinator
answers it: success for the result the transaction already ended with, `INVALID_TXN_STATE` for the other one or
with nothing to end), idempotent sequence numbers (a retried batch with the
same producer id, epoch and sequence is answered with its first offset and not written again; a gap, or a new
epoch not starting at 0, is `OUT_OF_ORDER_SEQUENCE_NUMBER`), and CreateTopics and DeleteTopics. See
`kafka/memory/broker_tests.blood` and `kafka/memory/faults_tests.blood`.

Admin requests get real answers, so `create_topics` (also with `.Validate`) and `delete_topics` work in tests:
`TOPIC_ALREADY_EXISTS`, `INVALID_PARTITIONS`, `INVALID_REPLICATION_FACTOR` (one replica per node at
most), `INVALID_TOPIC_EXCEPTION` for bad names, and `-1` for the defaults (one partition, one replica).
Validating checks the same without creating anything. Deleting drops the records and the groups' committed
offsets, and metadata no longer lists the topic. See `kafka/client/admin_tests.blood`.

The transaction scenarios in `kafka/client/txn_it_tests.blood`, and the producer, consumer and group scenarios in
`kafka/client/client_it_tests.blood`, are functions that need `Kafka`, run twice: under a `Kafka.Live` over
the memory broker in the unit run, and over a real broker under `--tag broker`. That keeps the memory broker
honest. They use `check(ok, what)` rather than `assert`, because a failing `assert` outside a test block skips
the `defer` that closes the producer.

## Layout

| Path | What |
|------|------|
| `kafka/wire/` | Protocol primitive types (classic and compact encodings, varints, tagged fields) |
| `kafka/records/` | Record batches (message format v2), CRC32C, compression |
| `kafka/protocol/` | Request/response messages in every supported version, version negotiation (`Version<A>`, `Versions`), error codes |
| `kafka/conn/` | A connection to one broker: plain TCP or TLS, size-prefixed frames, timeouts; the `Network` service (`Network.Live`) |
| `kafka/client/` | The `Kafka` service and `Kafka.Live` (metadata, connection pool, SASL), producers (plain, idempotent, transactional), `Consumer`, `GroupConsumer`, range assignor, admin, typed `Topic<K, V>`, client events (`Events`, `Kafka.Observed`) |
| `kafka/format/` | `Format`: how keys and values become bytes (string, integers, float, bytes, JSON) |
| `kafka/partition.blood` | Key to partition mapping |
| `kafka/memory/` | `Network.Memory`, an in-process broker for tests, and `MemoryControl` |
| `avro/` | Package `avro`: schemas (parse, canonical form, compatibility), binary encoding, `@derive(avro.Avro)` |
| `avro_avsc/` | Package `avro.avsc`: `.avsc` files both ways: the Java pretty layout, writing and drift checks, Blood source from schemas |
| `avsc/` | Package `avsc`: the command line for `avro.avsc` (`blood run avsc.main -- gen`), and its generated fixture |
| `kafka_avro/` | Package `kafka.avro`: the `Registry` service (`Live` over HTTP, `Memory`), register/look-up/latest modes, Confluent framing, the `Avro<T>` part format, `writer`/`decode` for topics with Avro parts |

## Tests

```sh
blood test --skip-tag it
```

This includes the client tests against the memory broker (`memory:`), the model tests below, and property
and fuzz tests that run a fixed number of trials per seed (seeds 0 to 7):
- `kafka/fuzz_tests.blood`: random bytes into every decoder, and corrupted record batches behind a valid CRC.
- `kafka/protocol/corpus_fuzz_tests.blood`: the Java vectors (below) as a mutation corpus, per API and version.
  What decodes must round-trip through the server-side encoders (and the client's request encoders where they
  take the decoded struct).
- `kafka/wire/wire_property_tests.blood` and `kafka/records/records_property_tests.blood`: varints, strings and
  bytes, and record batches with random records, headers, nulls and codecs, round-trip.

For a longer campaign, sweep more seeds or let the coverage-guided search run (it needs the VM, which the
`fuzz target` tests use; record batches call native codecs, so they sweep seeds instead):

```sh
blood test --seeds 0:2000 -k "corpus fuzz:"          # 2000 seeds x 1500 trials
blood test --seeds 0:500 -k "records: random"
blood test --fuzz 600s -k "fuzz target"              # coverage-guided, 10 minutes per target
```

A failure prints a `bt1_` token: `blood test --replay <token>` repeats it.

### Model tests

Four tests in `kafka/client/` run random action sequences against the real client on the memory broker
(`verify.check` over a `std.Tape`), check invariants after every step, and end with a drain that must
deliver everything:

| Test (`-k`) | Actions | Invariants |
|---|---|---|
| `model: group` (`group_model_tests.blood`) | one `GroupConsumer`: polls ended by `done`, `done_through` or `release` and handed back by `commit`, `accept`, `retry` or after a superseding poll; `commit_accepted`, `tick`, `keep_alive`; a ghost member joining, leaving and committing its own partitions; expired sessions; drops and error codes on JoinGroup, SyncGroup, Heartbeat, OffsetCommit, OffsetFetch and Fetch; clock moves | committed offsets never go down nor pass what was processed; `Committed` means the broker holds it; stale progress is refused; every record is delivered at least once and committed |
| `model: exactly` (`txn_model_tests.blood`) | consume-transform-produce through `transaction_with`: bodies that abort, fences by `expire_transaction` or a second producer with the same transactional id, lost AddPartitionsToTxn, AddOffsetsToTxn, TxnOffsetCommit, EndTxn and Produce requests or replies (EndTxn faults queue up, so a commit's retries fail too), error codes, superseded progress; a restart after a fence or an outcome in doubt | the group's offsets move exactly when the transaction commits (in doubt: either way, as the restarted instance finds them); a read_committed read of the output holds each input once |
| `model: idempotent` (`idempotent_model_tests.blood`) | sends to two partitions after lost replies, dropped requests, replies after the request timeout or the delivery deadline, retriable and fatal codes; resending what came back `unsent` | each record at most once; every record reported written is there at its offset; nothing `unsent` is there; send order kept; `in_doubt` may be either |
| `model: two members` (`two_members_tests.blood`) | two real `GroupConsumer`s interleaved: polls, commits, heartbeats, 50 s clock moves (a session expires), a member leaving and a new one joining | no partition has two owners in the current generation; offsets as above; the drain splits the partitions and commits everything |

A failure prints the violated invariant and the shrunk sequence of steps that led to it (verify shrinks the
tape), with a replay token. Each test runs a fixed number of trials per seed (the `*_TRIALS` constant at the
top of its file); together they add a few seconds. For a longer campaign, sweep more seeds:

```sh
blood test --seeds 0:500 -k "model:"                 # every model, 500 seeds
blood test --seeds 1000:2000 -k "model: exactly"     # one model, other seeds
```

Bugs a model finds are pinned in `kafka/client/model_regressions_tests.blood` as the smallest sequence that
shows them. While a bug is open its test is tagged `known-bug` and fails (`blood test --tag known-bug` runs
it; add `--skip-tag known-bug` to the default run meanwhile); once fixed, the tag goes and the test runs with
the rest. None is open now: the pinned ones are a dropped SyncGroup that made the consumer forget its member
id, and an EndTxn commit with a lost reply that was reported `Aborted`, so its input was written twice.

Helpers shared by several test files live in one `testkit_tests.blood` per namespace: `kafka/` (memory
broker clients, records, `check`, `it_env`, deadlines), `kafka/protocol/` (`hex`, `ver`, `hdr`) and
`kafka/records/`.

Integration tests are tagged `it` plus `broker`, `java`, `sasl`, `tls`, `registry`, `java-avro` or `java-avro-refs`, and need a broker you point them at.
Without one they fail (naming the missing variable) instead of passing without checking anything.

`tools/it.sh` does it all with podman: it starts one throwaway container (or pod) per target, waits until it
answers, writes what the Java side has to write first, runs `blood test --tag <target>` with the variables set,
and removes the containers when the target ends or the script is interrupted:

```sh
tools/it.sh                       # broker, java, sasl, tls and registry in turn
tools/it.sh broker                # one target
tools/it.sh broker --kafka 2.8    # another broker version
```

`--kafka` takes 2.1 and later. 3.7 and later run the `apache/kafka` image for every target; older versions run
Confluent's `cp-kafka` image of that Kafka release with a small ZooKeeper, for `broker` and `java` only (the
images are amd64, so podman emulates them on Apple silicon). Emulated, they start slowly: set `KAFKA_IT_WAIT`
(seconds, default 180) higher. In a 1 GiB podman VM on Apple silicon, Kafka 2.8 with ZooKeeper didn't start
even in 600 s, so there the memory broker's version profiles stand in for old brokers. Each run suffixes its topics with `KAFKA_IT_RUN`
(a timestamp), so a rerun against a broker that is still up starts from empty topics. The brokers use a 256 MiB
heap so that one fits a 1 GiB podman VM; the script never runs two at once.

By hand, against a broker you started yourself:

```sh
podman run -d --name kafka -p 9092:9092 -e KAFKA_HEAP_OPTS="-Xmx256m -Xms256m" docker.io/apache/kafka:3.9.0
podman exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic it-txn-1 --partitions 1
scala tools/java-reference/txn-producer.scala -- localhost:9092 it-txn-1   # transactions for the read_committed test
KAFKA_IT_BOOTSTRAP=localhost:9092 KAFKA_IT_RUN=1 KAFKA_IT_TXN_TOPIC=it-txn-1 blood test --tag broker
```

| Variable | Used by | Meaning |
|---|---|---|
| `KAFKA_IT_BOOTSTRAP` | broker, java, registry, java-avro | the plain broker, `host:port` |
| `KAFKA_IT_RUN` | broker, java | suffix for `it-produce` and `it-offsets` (unset: the plain names) |
| `KAFKA_IT_TXN_TOPIC` | broker | the topic txn-producer.scala wrote (default `it-txn`) |
| `KAFKA_IT_MIXED_GROUP`, `KAFKA_IT_MIXED_SECONDS` | java | the group the Java member is in; how long to poll (default 20) |
| `KAFKA_IT_SASL_BOOTSTRAP` | sasl | `localhost:9093` from `tools/sasl-broker.sh` |
| `KAFKA_IT_TLS_BOOTSTRAP`, `KAFKA_IT_TLS_CA` | tls | `localhost:9094` and `DIR/ca.pem` from `tools/tls-broker.sh DIR` |
| `KAFKA_IT_REGISTRY` | registry, java-avro | `http://localhost:8081` from `tools/registry-broker.sh` |
| `KAFKA_IT_JAVA_AVRO` | java-avro | the prefix avro-write-java.scala wrote under |
| `KAFKA_IT_JAVA_AVRO_REFS` | java-avro-refs | the prefix avro-write-java-refs.scala wrote under (new each run) |

The tests create the other topics they use (`it-produce`, `it-offsets`, `it-txn-blood`) with `create_topics`.
Polling loops give up at a deadline (30 s; 90 s for log compaction), not after a fixed number of polls. The
"newest version of every API" check expects the lower of the client's and the broker's maximum, so it holds for
every version `--kafka` starts. To see what a Java read_committed consumer makes of the transactional topic:
`scala tools/java-reference/read-committed.scala -- it-txn-blood localhost:9092`.

The other targets by hand:

```sh
# java: the Java member first, on the run's topic (create it with 3 partitions), then the test.
scala tools/java-reference/group-member.scala -- localhost:9092 mixed-group it-produce-1 140 &
KAFKA_IT_BOOTSTRAP=localhost:9092 KAFKA_IT_RUN=1 KAFKA_IT_MIXED_GROUP=mixed-group blood test --tag java

# sasl: SASL_PLAINTEXT on 9093, PLAIN and SCRAM for alice/alice-secret.
tools/sasl-broker.sh
KAFKA_IT_SASL_BOOTSTRAP=localhost:9093 blood test --tag sasl

# tls: a test CA and a certificate for localhost in DIR; SSL on 9094, SASL_SSL on 9095. On macOS keep DIR
# under your home directory: the podman VM doesn't share /tmp.
tools/tls-broker.sh ~/kafka-tls
KAFKA_IT_TLS_CA=~/kafka-tls/ca.pem KAFKA_IT_TLS_BOOTSTRAP=localhost:9094 blood test --tag tls

# registry: a broker and a Confluent Schema Registry in one pod (both use 9092 with the plain broker).
tools/registry-broker.sh
KAFKA_IT_REGISTRY=http://localhost:8081 KAFKA_IT_BOOTSTRAP=localhost:9092 blood test --tag registry
# java-avro: topics written by Confluent's serializers, read by Blood. The same prefix in both commands.
scala tools/java-reference/avro-write-java.scala -- java-1 localhost:9092 http://localhost:8081
KAFKA_IT_REGISTRY=http://localhost:8081 KAFKA_IT_BOOTSTRAP=localhost:9092 KAFKA_IT_JAVA_AVRO=java-1 blood test --tag java-avro
```

A schema with a reference, registered and produced by Confluent's Java client and serializer, read by Blood (use a
new prefix each time):

```sh
scala tools/java-reference/avro-write-java-refs.scala -- refs-1 localhost:9092 http://localhost:8081
KAFKA_IT_REGISTRY=http://localhost:8081 KAFKA_IT_BOOTSTRAP=localhost:9092 KAFKA_IT_JAVA_AVRO_REFS=refs-1 blood test --tag java-avro-refs
```

The broker scripts take `KAFKA_IMAGE` to run another `apache/kafka` image. To check what the registry test wrote
with Confluent's own Java deserializer, pass its topic (`curl localhost:8081/subjects` lists it as
`it-avro-<n>-value`): `scala tools/java-reference/avro-read-ours.scala -- it-avro-<n> localhost:9092 http://localhost:8081`.

### Reference vectors

Byte-level test vectors come from the official Java client (`org.apache.kafka:kafka-clients`), so compatibility is
checked against what Java actually writes. The scripts in `tools/java-reference/` regenerate them with
[scala-cli](https://scala-cli.virtuslab.org/). They run offline (no broker); scala-cli fetches the libraries.

Some write their target file:

```sh
scala tools/java-reference/versions.scala -- kafka/protocol/java_vectors_tests.blood   # every message in every supported version
scala tools/java-reference/records.scala -- kafka/records/java_vectors_tests.blood     # murmur2, and record batches for every codec
scala tools/java-reference/avsc-pretty.scala -- avro_avsc/testdata/java/layout.json > avro_avsc/testdata/java/layout.txt
tools/java-reference/api-ranges.sh kafka/memory/kafka_versions.blood   # ApiVersions ranges of Kafka 2.1, 2.8, 3.9, 4.0
```

The others print `name value` lines, and a changed value is pasted by hand into the test that uses it:

```sh
scala tools/java-reference/messages.scala --main-class msgs   # also messages2, messages3, admin, producerId, txn
scala tools/java-reference/avro.scala           # Avro binary and canonical form (Apache Avro 1.12): avro/*_tests.blood
scala tools/java-reference/avro-logical.scala   # logical types: dates, timestamps, times, uuid, decimal
scala tools/java-reference/avro-resolve.scala   # schema resolution: avro/resolve_tests.blood
```

`tools/check-vectors.sh` runs all of them into a temporary directory and fails if anything in the repo is stale:
a written file that differs, or a printed hex value that no test contains any more. When an API's version range
in `kafka/protocol/header.blood` changes, a test in `kafka/protocol/versions_tests.blood` fails until
`versions.scala` (which must list the new versions too) has been run again.

`read-ours.scala` goes the other way: it decodes batches this library wrote (`ours.txt`, one `BATCH <codec> <hex>` per
line) with the Java client.

## Licence

Apache License 2.0, see [LICENSE](LICENSE).

---

Apache Kafka is a registered trademark of the Apache Software Foundation. This project is not affiliated with it.
