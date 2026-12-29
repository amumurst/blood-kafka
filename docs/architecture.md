# Architecture

## Layout

| Path | What |
|------|------|
| `kafka/wire/` | Protocol primitive types (classic and compact encodings, varints, tagged fields) |
| `kafka/records/` | Record batches (message format v2), CRC32C, compression |
| `kafka/protocol/` | Request/response messages in every supported version, version negotiation (`Version<A>`, `Versions`), error codes |
| `kafka/conn/` | A connection to one broker: plain TCP or TLS, size-prefixed frames, timeouts; the `Network` service (`Network.Live`) |
| `kafka/client/` | The `Kafka` service and `Kafka.Live` (metadata, connection pool, SASL including OAUTHBEARER and re-authentication), producers (plain, idempotent, transactional), `Consumer`, `GroupConsumer`, assignors (range, round robin, sticky, cooperative sticky), topic patterns, admin, offsets, typed `Topic<K, V>`, client events (`Events`, `Kafka.Observed`) |
| `kafka/format/` | `Format`: how keys and values become bytes (string, integers, float, bytes, JSON) |
| `kafka/partition.blood` | Key to partition mapping |
| `kafka/memory/` | `Network.Memory`, an in-process broker for tests, `MemoryControl`, and the version profiles of real releases |
| `avro/` | Package `avro`: schemas (parse, canonical form, compatibility), binary encoding, `@derive(avro.Avro)` |
| `avro_avsc/` | Package `avro.avsc`: `.avsc` files both ways: the Java pretty layout, writing and drift checks, Blood source from schemas |
| `avsc/` | Package `avsc`: the command line for `avro.avsc` (`blood run avsc.main -- gen`), and its generated fixture |
| `kafka_avro/` | Package `kafka.avro`: the `Registry` service (`Live` over HTTP, `Memory`), register/look-up/latest modes, Confluent framing, the `Avro<T>` part format, `writer`/`decode` for topics with Avro parts |
| `examples/` | Package `examples`: the examples, the code the docs quote (`examples/docs/`), and `examples/schemas/` |
| `tools/` | Integration test scripts, the Java reference generators, compile-fail cases, the snippet checker |

## The `Kafka` and `Network` services

The client is two services stacked. `kafka.Kafka` is one cluster: `Kafka.Live(config)` holds the metadata cache, one
connection per broker, the reconnect backoffs and throttles, all in a private linear `Cluster` that the layer closes
when its `provide` ends. Its public operations are few (`refresh_metadata`, `ensure_topics`, `topic`, `broker_ids`,
`client_id`); the rest (preparing a request, exchanging a frame, backing off, reading the clock) are private
operations, which only the package can call. Producers, consumers and admin calls are ordinary functions and values
that `needs { Kafka }`.

`Kafka.Live` reaches brokers only through `kafka.Network`: `open` a `Link` to a host and port, `send` a frame,
`receive` a response, `close`, and `entropy` for randomness. A `Link` holds no socket, just an id the layer that opened
it knows its connection by, so a layer only ever handles its own kind of connection. `Network.Live` keeps real
`Connection`s (non-blocking TCP or TLS, every wait through a poller with a deadline); `Network.Memory` routes frames to
the in-process broker and needs nothing but the clock. That seam is why the whole client, including its retries,
rebalances and transactions, runs in unit tests on the memory broker (see [Testing](testing.md)), and why the
integration tests and the memory tests can be the same functions.

### Requests in flight

`send` and `receive` are separate operations of `Network`, and that is all overlap needs, without threads. The
`Kafka` layer's private `dispatch` writes a request and notes it in flight; `collect` reads its response. Library code
that talks to several brokers in one step (a send to several leaders, a poll of several brokers, offset lookups) goes
through `call_each`, which dispatches one request to each broker before it collects any, so the brokers work at the
same time and the step takes about as long as the slowest broker, not the sum. With every broker answering in 200 ms
(`kafka/client/concurrency_tests.blood`, three brokers on the memory broker), a send, a poll, a position lookup and
`end_offsets` each went from 600 ms to 200 ms, and an idempotent send of three batches to one partition from 600 ms to
200 ms.

A connection can carry several requests in flight. A broker answers a connection's requests in the order they arrived,
with the request's correlation id in each response, so `collect` reads the responses ahead of its own first and keeps
them (by correlation id) for their own `collect`; a response with an unexpected id breaks the connection. When a
connection breaks, every request in flight on it fails with that error. Each response is waited for until its own
deadline: the request's timeout from when it was sent, so no wait is unbounded and a slow broker can't stretch another
broker's deadline.

Responses are read in the order the requests went out, not in the order they arrive: a round needs all of them
before it goes on, so reading the first one to arrive would gain little. Meanwhile the others' responses wait in their
sockets' receive buffers (`Network.Live` keeps one non-blocking socket and poller per connection, and the bytes after a
frame stay in its buffer for the next `receive`). A response bigger than the socket buffer stalls its broker until it
is read; the wait still counts against that request's own deadline.

## Protocol versions

Each connection starts with ApiVersions. Then, for every API, the client uses the newest version that both it and the
broker speak. The client's ranges live in `kafka/protocol/header.blood`, and every encoder and decoder handles every
version in its range. Old brokers get the classic encodings (plain strings and arrays, request header v1, response
header v0). Newer ones get the flexible encodings (compact types, tagged fields).

The types make it impossible to send a version the broker didn't agree to:
- `Version<A>` is a version of one API (`A` is a marker type such as `FetchApi`). Only `kafka.protocol` can create one:
  from the ranges agreed on a connection (`Versions.get<A>()`) or, on the serving side, from a request header checked
  against the offered range. A `Version<FetchApi>` can't be handed to the Produce encoder.
- Encoders take a `Header<A>`, and decoders take the `Version<A>` the request went out in. The client hands the header
  to the encoder through a closure, so library code never picks a version itself. Inside the package every request
  goes through one private `call` (or `call_each`, one request per broker at once), which asks the `Kafka` layer for
  the versions agreed with that broker, encodes, and hands the frame back to the layer to send. From
  `kafka/client/consumer.blood`, a poll's fetches, `requests[i]` for broker `asked[i]`:

  <!-- from: kafka/client/consumer.blood#call -->
  ```blood
  let replies = call_each(asked, default_options()) { i, h => kafka.protocol.encode_fetch_request(h, requests[i]) }
  ```
- A connection's `Versions` is empty until the handshake has filled it, so before that nothing but ApiVersions can be
  encoded.

If the broker answers the first ApiVersions (v3) with UNSUPPORTED_VERSION, which brokers older than 2.4 do, the client
asks again in the broker's newest version. If there's no common version of Metadata, Produce, Fetch or ListOffsets, the
connect fails. For any other API, the call that first needs it fails, before anything is sent, naming the API and both
ranges (see [Errors](errors.md#no-common-version)). Some features need a newer version than the minimum: these calls
raise the floor for that one request (`CallOptions.feature` on that `call`) and say what needs it.

### The ranges

Each minimum is the newest version Kafka 2.1 speaks. That makes Kafka 2.1 the oldest supported broker, the first one
with zstd and the fetch and produce versions this client relies on. Every minimum is also at or above the versions
Kafka 4.0 still accepts (KIP-896 removed the older ones), so the same ranges work against 2.1 through 4.x. A maximum is
the newest version worth its cost: the first flexible version, plus anything cheap that adds something.

| API | Versions | Flexible from | Above the minimum |
|-----|----------|---------------|-------------------|
| Produce | 7 to 9 | 9 | v8: per-record errors and an error message |
| Fetch | 10 to 12 | 12 | v11: rack id, preferred read replica; v12: last fetched epoch |
| ListOffsets | 4 to 6 | 6 | |
| Metadata | 7 to 10 | 9 | v8: authorized operations; v10: topic ids, which the consumer group protocol needs |
| OffsetCommit | 6 to 9 | 8 | v7: group instance id; v9: member epochs, which a consumer-protocol member must use |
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
| SaslAuthenticate | 0 to 2 | 2 | v1: session lifetime, which re-authentication follows (KIP-368) |
| DescribeGroups | 2 to 5 | 5 | v3: authorized operations; v4: group instance id |
| ListGroups | 2 to 4 | 3 | v4: filter by state |
| DescribeAcls, CreateAcls, DeleteAcls | 1 to 3 | 2 | v3: the `User` resource type |
| DescribeConfigs | 2 to 4 | 4 | v3: config type and documentation |
| CreatePartitions | 1 to 3 | 2 | |
| DeleteGroups | 1 to 2 | 2 | |
| IncrementalAlterConfigs | 0 to 1 | 1 | Kafka 2.3 or newer |
| OffsetDelete | 0 | never | Kafka 2.4 or newer |
| ConsumerGroupHeartbeat | 1 | 0 | KIP-848, Kafka 4.0; v1: the member makes up its id (KIP-1082) |
| ConsumerGroupDescribe | 0 to 1 | 0 | KIP-848, Kafka 4.0; v1: member type |

Left out on purpose:
- Fetch 13+ identifies topics by id. That's a different shape everywhere, for nothing this client uses. Metadata 10
  only adds the topic id next to the name; 11+ adds nothing this client uses.
- Produce 10+, AddPartitionsToTxn 4+, EndTxn 4+ and the other KIP-890 versions (transaction verification on the broker)
  only pay off on the newest brokers, and change how a transaction is driven.
- OffsetFetch 7 (`require_stable`) and 8+ (many groups per request), JoinGroup 7+ and ApiVersions 4 add nothing for
  this client yet.
- DescribeGroups 6 and ListGroups 5 report KIP-848 group types and errors per group; the consumer protocol groups this
  client joins don't need them.

On older brokers, some features are missing:
- The consumer group protocol (`GroupConfig.protocol: .Consumer(..)`, KIP-848) needs Kafka 4.0. Older brokers fail
  the first `poll` with `ClientError.Unsupported`; there is no fallback to the classic protocol.
- Static membership (`GroupConfig.membership: .Static { instance_id }`) needs Kafka 2.3. Older brokers get a clear
  error, not a silent dynamic member.
- CreateTopics with -1 partitions or replication factor needs Kafka 2.4.
- IncrementalAlterConfigs (`alter_configs`) needs Kafka 2.3, OffsetDelete (`delete_group_offsets`) Kafka 2.4, and
  `list_groups` by state Kafka 2.6. Older brokers get `Unsupported`, naming the feature.
- Before Kafka 2.5, TxnOffsetCommit carries no generation, so a zombie group member's transactional commit is fenced by
  the transaction alone.
- Before Kafka 2.5, InitProducerId can't bump the epoch of a known producer id. A producer that has to recover starts
  again with a new id.

## The direct Avro path

`avro.encode` writes a derived type's bytes straight into the output (`Avro.write_avro`), and `avro.decode` reads them
straight into the type (`Avro.read_avro`) when the writer's schema is the type's own: the same types, names, fields and
symbols in the same order (`avro.same_shape`; defaults and aliases don't count). Only data written with another schema
goes through `avro.Value` and resolution. A derived type's schema is built once, while compiling, into a constant
`<T>_AVRO_SCHEMA`, so `T.avro_schema()` costs nothing. A `kafka.avro.Writer` writes an `Avro<T>` part straight into the
record's buffer after the registry frame, and `kafka.avro.decode` reads it directly whenever the schema behind the
record's id is the reader's own.

`blood bench -k avro` (`avro/bench_tests.blood`), on an `Order` with three lines, median per call (two runs on one
laptop, so roughly):

| | direct | through `avro.Value` |
|---|---|---|
| encode | 65 ns | 810 ns |
| read the bytes into the type | 60 ns | 790 ns (`read` + `from_avro`) |
| `decode` with the type's own schema as the writer's (compares the schemas first) | 170 ns | 1.7 µs (resolving) |

Before, `encode` also built the schema on every call: about 2.3 µs. `avro/direct_tests.blood` checks on random values
that both paths write the same bytes and read the same values, and the Java vectors run through the direct path.
`write_avro` and `read_avro` are required trait methods, because a trait default body trips a compiler fault in Blood
0.0.19 (`inconsistent check input`); a hand-written impl can go through `avro.write_via_value` and
`avro.read_via_value` (see [Avro](avro.md#avro-on-its-own)).

## Events

`kafka.Events` is a service with one operation, `emit(e: Event)`, and `default Events.Silent`, so a `main` that names
it without providing it drops events. Nothing in the client calls it directly. `Kafka.Live` keeps no events unless
something turns observing on, through a private operation of the `Kafka` service: `observe(on)`. `Kafka.Observed` is a
layer that provides `Kafka` on top of a `Kafka`: when it starts it turns observing on, and it forwards every
operation to the `Kafka` below it, then drains what that cluster kept (`take_events`) into `Events.emit`. Library code
above the cluster (a rebalance in `GroupConsumer`, a transaction ending) reports through `Kafka.event(e)`, which
`Kafka.Live` drops and `Kafka.Observed` emits.

So the cost of events is paid only where `Kafka.Observed` is provided: without it no event is built, kept or sent, and
code that uses the client keeps saying `needs { kafka.Kafka }` either way. Because traits are pure and services are
provided, not registered, a metrics backend is a layer of `Events` (see [Events](events.md)), checked at compile time
like any other provider, rather than a listener added at runtime. `Kafka.Observed` starts after `Kafka.Live` has
bootstrapped, so the bootstrap connection isn't reported.
