# Testing without a broker

`Kafka.Live` reaches brokers only through the `Network` service. `Network.Live` is TCP/TLS; an application provides it
next to the host services: `provide { std.sys.Host, tls.awslc.Sys, tls.awslc.Live, kafka.Network.Live, kafka.Kafka.Live(config) }`. Tests provide
`kafka.Network.Memory` instead, an in-process broker (one node unless a test adds more), under the same `Kafka.Live`,
pointed at `kafka.memory_bootstrap()`. With it and the std test clock, code that needs `kafka.Kafka` runs without
sockets or containers, deterministically. `Network.Memory` needs only the clock. Randomness comes through
`Network.entropy` too (SCRAM nonces, the jitter of retry backoffs), and the memory broker's is deterministic.

Everything on this page is public API; the tests are in
[`examples/testing_with_memory_broker.blood`](../examples/testing_with_memory_broker.blood). The code under test:

<!-- from: examples/testing_with_memory_broker.blood#code -->
```blood
@derive(std.Json)
pub struct Order {
    pub id: i64
    pub item: str
}

/// The code under test: publishes an order, keyed by its id.
priv fn publish(order: Order) needs { kafka.Kafka } fails { kafka.ClientError, kafka.SendError } {
    let p = kafka.Producer.new(kafka.ProducerConfig {})?
    let _ = p.send([kafka.ProducerRecord { topic: "orders", key: .Some(std.bytes.of_str("${order.id}")), value: .Some(kafka.format.encode(kafka.format.Json { value: order.clone() })) }])?
}
```

<!-- from: examples/testing_with_memory_broker.blood#basic -->
```blood
test "memory: an order is published" {
    provide { std.sys.Clock.Test, kafka.Network.Memory, kafka.Kafka.Live(kafka.ClientConfig { bootstrap: kafka.memory_bootstrap() }) } {
        kafka.MemoryControl.create_topic("orders", 1)
        publish(Order { id: 1, item: "lamp" })?
        assert kafka.MemoryControl.end_offset("orders", 0) == 1
    }
}
```

`Kafka.Live` connects when its `provide` is entered, so a test that scripts the broker first (offering other versions,
adding nodes) nests it inside the `provide` of `Network.Memory`, as the tests below do.

## Faults

`kafka.MemoryControl` scripts what's hard to provoke on a real cluster:

<!-- from: examples/testing_with_memory_broker.blood#faults -->
```blood
test "memory: a lost reply is retried without writing the order twice" {
    provide { std.sys.Clock.Test, kafka.Network.Memory, kafka.Kafka.Live(kafka.ClientConfig { bootstrap: kafka.memory_bootstrap() }) } {
        kafka.MemoryControl.create_topic("orders", 1)
        kafka.MemoryControl.drop_reply_next(kafka.protocol.PRODUCE.key)   // written, but the reply is lost
        publish(Order { id: 1, item: "lamp" })?
        assert kafka.MemoryControl.end_offset("orders", 0) == 1         // idempotence: the retry wasn't written again
        assert kafka.MemoryControl.requests(kafka.protocol.PRODUCE.key) == 2
    }
}

test "memory: a leader that moves away is followed" {
    provide { std.sys.Clock.Test, kafka.Network.Memory } {
        kafka.MemoryControl.create_topic("orders", 1)
        let second = kafka.MemoryControl.add_node()
        provide { kafka.Kafka.Live(kafka.ClientConfig { bootstrap: kafka.memory_bootstrap() }) } {
            publish(Order { id: 1, item: "lamp" })?
            kafka.MemoryControl.move_leader("orders", 0, second)         // the old leader answers NOT_LEADER_OR_FOLLOWER
            kafka.MemoryControl.fault_after(kafka.protocol.PRODUCE.key, 0, .Error { code: .RequestTimedOut })
            publish(Order { id: 2, item: "desk" })?
            assert kafka.MemoryControl.leader_of("orders", 0) == .Some(second)
            assert kafka.MemoryControl.end_offset("orders", 0) == 2
            assert kafka.MemoryControl.pending_faults() == 0
        }
    }
}
```

- `drop_next(api)` drops the connection on the next request for that API, before it is applied.
- `drop_reply_next(api)` applies the next one, then drops the connection: the write happened but the reply was lost,
  the case idempotence exists for.
- `error_next(api, code)` answers the next one with an error code. Some codes do what a broker that sends them would:
  `MEMBER_ID_REQUIRED` on JoinGroup hands out a member id to join again with, and `UNKNOWN_MEMBER_ID` or
  `ILLEGAL_GENERATION` on SyncGroup or Heartbeat makes the coordinator forget the member.
- `delay_next(api, by)` applies and answers the next one, but the reply arrives `by` of `std.sys.Clock` time after the
  request was sent. Under `std.sys.Clock.Test` the wait is instant and moves the test clock; past the client's request
  timeout the client sees a timeout (and the write still happened). Replies on different connections arrive on their
  own, so requests to several delayed nodes, sent before any is read, take as long as the slowest
  (`kafka/client/concurrency_tests.blood`).
- `throttle_next(api, by)` applies and answers the next one with `throttle_time_ms` set to `by`, and holds the
  connection that long, as a broker over a quota does. `early_requests()` counts requests that arrived on a held
  connection, which a client honouring the throttle never sends.
- `fault_after(api, skip, fault)` hits a later request: `skip` requests for that API pass untouched first. `fault` is a
  `MemoryFault` (`.Drop`, `.DropReply`, `.Error { code }`, `.Delay { ms }`, `.Throttle { ms }`). Faults for one API
  queue up in the order scripted and each fires once; `pending_faults()` counts those not fired yet.
- `add_node()` adds a node (node `n` listens on `memory_port(n)`); `move_leader(topic, partition, node)` and
  `move_coordinator(group_or_transactional_id, node)` move work to it. Metadata and FindCoordinator show the moves, and
  the old node answers `NOT_LEADER_OR_FOLLOWER` or `NOT_COORDINATOR`, as a real cluster does.
- `stop_node(node)` breaks a node's connections and refuses new ones until `start_node(node)`;
  `connection_attempts(node)` counts the dials, refused ones included.
- `set_rack(node, rack)` puts a node in a rack, and `add_follower(topic, partition, node)` makes it a follower that
  answers fetches from the leader's log. A leader asked by a consumer in another rack, with a follower in that rack that
  is up, names the follower as the preferred read replica, as `RackAwareReplicaSelector` does; `fetches_from(node)`
  counts the fetches each node answered.
- `add_member` adds another member; `rebalance` starts a rebalance; `expire_members` times out the session.
  `remove_member` takes a member out again, `commit_as` commits as a member (a ghost committing its own partitions), and
  `assignment_of` says what the last SyncGroup gave a member.
- Several real `GroupConsumer`s can share a group: a join counts the others in, they rejoin the new generation on their
  next heartbeat, followers get their share once the leader has synced, and a member silent past its session timeout is
  removed when another one is heard from. The group runs the protocol (assignor) every member offers that most prefer, as
  the coordinator does; a join that shares none fails with `INCONSISTENT_GROUP_PROTOCOL`, one with a member id the group
  doesn't know with `UNKNOWN_MEMBER_ID`. A ghost added with `add_member` subscribes with every protocol the others
  offer, claiming what it was last given, so it takes part in cooperative rebalances too.
- `expire_transaction` does what the coordinator does to a transaction left open past its timeout: aborts it and fences
  the producer.
- `max_message_bytes(bytes)` sets the broker's `message.max.bytes` (1048588 by default, as on Kafka): a bigger batch is
  refused with `MESSAGE_TOO_LARGE`.
- `create_topic(name, partitions)` creates a topic directly, without the admin API.

It can also tell you what happened: `committed`, `generation`, `requests`, `transaction_open`, `batch_count`,
`end_offset`, `leader_of`, `coordinator_of`, and `version_used` (the version of an API's last request).

## Time

Under `std.sys.Clock.Test`, every deadline, heartbeat, backoff and slow reply runs on test time, so a test that waits
20 seconds takes none:

<!-- from: examples/testing_with_memory_broker.blood#clock -->
```blood
test "memory: a slow reply moves the test clock, not the wall clock" {
    provide { std.sys.Clock.Test, kafka.Network.Memory, kafka.Kafka.Live(kafka.ClientConfig { bootstrap: kafka.memory_bootstrap() }) } {
        kafka.MemoryControl.create_topic("orders", 1)
        kafka.MemoryControl.delay_next(kafka.protocol.PRODUCE.key, std.time.seconds(20))
        let before = std.sys.Clock.Test.reading()
        publish(Order { id: 1, item: "lamp" })?                          // returns at once in real time
        assert std.sys.Clock.Test.reading() - before >= 20_000_000_000
        assert kafka.MemoryControl.end_offset("orders", 0) == 1
    }
}
```

`std.sys.Clock.Test.advance(d)` moves it by hand, for a heartbeat that comes due during a lease:

<!-- from: examples/testing_with_memory_broker.blood#group -->
```blood
test "memory: a rebalance during a lease is seen, and the commit still lands" {
    provide { std.sys.Clock.Test, kafka.Network.Memory } {
        kafka.MemoryControl.create_topic("t", 3)
        provide { kafka.Kafka.Live(kafka.ClientConfig { bootstrap: kafka.memory_bootstrap() }) } {
            let g = kafka.GroupConsumer.new(kafka.GroupConfig { group_id: "g", topics: ["t"] })?
            defer g.close()
            let first = g.poll()?                                         // joins
            let _ = g.accept(first.release())
            let p = kafka.Producer.new(kafka.ProducerConfig {})?
            let _ = p.send([kafka.ProducerRecord { topic: "t", partition: .Some(0), value: .Some(std.bytes.of_str("a")) }])?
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

## Version profiles

The memory broker negotiates like a real one. By default it offers every version this client speaks
(`kafka.memory_versions()`). `offer_versions(ranges)` narrows that. To act like a real release, pass its profile:
`kafka_2_1_versions()`, `kafka_2_8_versions()`, `kafka_3_9_versions()` or `kafka_4_0_versions()` hold the ranges each
release's broker offers (4.0's raised minimums from KIP-896 included), generated from its kafka-clients `ApiKeys` into
`kafka/memory/kafka_versions.blood`. `oldest_versions()` offers the oldest version of each API this client speaks, which
a test checks is exactly where Kafka 2.1 tops out.

<!-- from: examples/testing_with_memory_broker.blood#versions -->
```blood
test "memory: against Kafka 2.1 the oldest versions are used" {
    provide { std.sys.Clock.Test, kafka.Network.Memory } {
        kafka.MemoryControl.offer_versions(kafka.kafka_2_1_versions())   // before Kafka.Live connects
        kafka.MemoryControl.create_topic("orders", 1)
        provide { kafka.Kafka.Live(kafka.ClientConfig { bootstrap: kafka.memory_bootstrap() }) } {
            publish(Order { id: 1, item: "lamp" })?
            assert kafka.MemoryControl.version_used(kafka.protocol.PRODUCE.key) == 7
        }
    }
}
```

## What it models

`kafka/memory/versions_tests.blood` runs produce, a group, a transaction and admin against each profile and checks
every API went out in the newest version both sides speak. The broker covers producing, fetching, offsets, consumer
groups and transactions (fencing, commit and abort markers, offsets committed with the transaction, read_committed
fetches, and a retried EndTxn answered as Kafka's coordinator answers it: success for the result the transaction
already ended with, `INVALID_TXN_STATE` for the other one or with nothing to end), idempotent sequence
numbers (a retried batch with the same producer id, epoch and sequence is answered with its first offset and not
written again; a gap, or a new epoch not starting at 0, is `OUT_OF_ORDER_SEQUENCE_NUMBER`), CreateTopics and DeleteTopics, the admin
APIs (topic and broker configs, CreatePartitions, consumer group administration, and ACLs: an authorizer that stores
and matches them, enforcing none; `MemoryControl.set_authorizer(false)` makes every ACL call `SECURITY_DISABLED`),
and the consumer group protocol (KIP-848: member epochs, partitions handed over only after their owner reports them
released, `FENCED_MEMBER_EPOCH`, `UNKNOWN_MEMBER_ID`, `STALE_MEMBER_EPOCH` on commits, `UNRELEASED_INSTANCE_ID`, a
member removed when it outlasts its rebalance timeout, the uniform and range server assignors, regular expressions
made of literals, `.`, `*` and `\` escapes (anything else is `INVALID_REGULAR_EXPRESSION`), and ConsumerGroupDescribe;
`add_consumer_ghost`, `member_epoch` and `foreign_commits` on `MemoryControl`; see `kafka/memory/consumer_groups_tests.blood`).
See `kafka/memory/broker_tests.blood` and `kafka/memory/faults_tests.blood`.

Admin requests get real answers, so `create_topics` (also with `.Validate`) and `delete_topics` work in tests:
`TOPIC_ALREADY_EXISTS`, `INVALID_PARTITIONS`, `INVALID_REPLICATION_FACTOR` (one replica per node at most),
`INVALID_TOPIC_EXCEPTION` for bad names, and `-1` for the defaults (one partition, one replica). Validating checks the
same without creating anything. Deleting drops the records and the groups' committed offsets, and metadata no longer
lists the topic. See `kafka/client/admin_tests.blood`.

The memory broker is checked against real ones: the transaction scenarios in `kafka/client/txn_it_tests.blood`, and
the producer, consumer and group scenarios in `kafka/client/client_it_tests.blood`, are functions that need `Kafka`,
run twice, under a `Kafka.Live` over the memory broker in the unit run and over a real broker in the integration run
(see [Contributing](../CONTRIBUTING.md)). The model tests drive the real client on it with random action sequences.

## A registry

`kafka.avro.Registry.Memory` is an in-memory schema registry that answers as Confluent's does: ids shared across
subjects, backward compatibility checked against the latest version, 40401 and 40403 told apart, references checked
(see [Avro](avro.md)). Provide it next to the memory broker:

```sh
blood test examples/ -k avro_registry
```

[`examples/avro_registry.blood`](../examples/avro_registry.blood) has such a test, with
`provide { std.sys.Clock.Test, kafka.Network.Memory, kafka.Kafka.Live(..), kafka.avro.Registry.Memory }`.

## Writing shared scenarios

A function that needs `kafka.Kafka` can run against either broker. If it closes a linear producer or consumer with
`defer`, check with a helper that fails (`fail`) rather than `assert`: a failing `assert` outside a test block skips
the `defer`. The repository's own scenarios use `check(ok, what)` this way.
