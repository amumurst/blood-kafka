# Consuming

Two consumers: `GroupConsumer`, a member of a consumer group that gets its partitions from the group and commits
offsets to it, and `Consumer`, which reads partitions you assign by hand and commits nothing.

## In a group

A `GroupConsumer` subscribes to `GroupConfig.topics` (or a `pattern`, see below) in group `group_id`. The first `poll` joins
the group. `poll` lends records out as a linear `Lease` (see [Concepts](concepts.md#leases-records-you-have-to-finish)
for why and what each mistake does). From [`examples/group_consumer.blood`](../examples/group_consumer.blood):

<!-- from: examples/group_consumer.blood#loop -->
```blood
/// Polls `g` until `want` records are processed or 200 polls pass.
pub fn work(mut g: kafka.GroupConsumer, want: u64) -> Summary needs { kafka.Kafka, std.sys.Clock } fails { kafka.ClientError } {
    let summary = Summary {}
    let failed: Vec<str> = []
    for _ in 0..200 {
        if summary.processed.len() >= want { break }
        let lease = g.poll()?                            // joins, heartbeats, and lends out records
        if lease.rebalance is .Some(r) {                 // a rebalance is a value, not a callback
            summary.rebalances += 1
            summary.assigned = r.assigned.clone()        // also r.revoked, and r.lost if they were taken away
        }
        let failed_at = for i in 0..lease.len() {
            let value = examples.text(lease.records()[i].value.clone())
            if value.starts_with("slow") {
                let alive = try lease.keep_alive()       // heartbeat during long work
                if alive is .Ok(.Rebalancing) { break Option<u64>.Some(i) }   // finish up: hand back the rest
            }
            if !handle(value, mut failed) { break Option<u64>.Some(i) }
            summary.processed.push(value)
        } else { .None }
        let done = match failed_at {
            .None => lease.done()
            .Some(0) => lease.release()                  // nothing processed: all of it comes back
            .Some(i) => lease.done_through(i - 1)        // commit what worked; the rest comes back
        }
        if failed_at.is_some() { summary.retried += 1 }
        match g.commit(done)? {
            .Committed => {}
            .Stale | .Rebalancing => {}                  // refused: these records may come again
        }
    }
    summary
}
```

`close` commits the accepted progress that isn't committed yet, then leaves the group so its partitions move at once
instead of after the session timeout. `defer g.close()` does that on every path but drops `close`'s error; to see it,
close explicitly:

<!-- from: examples/group_consumer.blood#close -->
```blood
/// Consumes `topic` in group `group_id` until `want` records are processed (or 200 polls pass), then
/// leaves the group, on every path.
pub fn consume(group_id: str, topic: str, want: u64) -> Summary needs { kafka.Kafka, std.sys.Clock } fails { kafka.ClientError } {
    let g = kafka.GroupConsumer.new(kafka.GroupConfig { group_id: group_id.clone(), topics: [topic.clone()] })?
    let worked = try work(mut g, want)                   // no `?` yet: g must be closed first
    let left = g.close()                                 // commits accepted progress, leaves the group
    let summary = worked?
    if left is .Some(e) { fail e }                       // a `defer g.close()` would drop this error
    summary
}
```

`commit` answers `.Committed`, `.Stale` (the progress belongs to a lease a later `poll` superseded: nothing was
committed, and its records were or will be delivered again) or `.Rebalancing` (the member lost its partitions, or the
coordinator refused the commit for a rebalance: the records may come again, here or to another member). Processing is
at least once; for exactly once, see [Transactions](transactions.md).

The consumer works in the same group as Java consumers. `GroupConfig.protocol` picks the group protocol, and each
choice carries only the settings that apply to it:

- `.Classic(ClassicProtocol { .. })`, the default (Java's `group.protocol=classic`): join, sync, heartbeat and
  leave, with the assignors and rebalancing below, subscription by `topics` or a client-side `pattern`, and the
  member's own `session_timeout` and `heartbeat_interval`.
- `.Consumer(ConsumerProtocol { .. })` (`group.protocol=consumer`, Kafka 4.0, KIP-848): the broker assigns, with a
  server assignor, subscription by `topics` or a broker-side `regex`, and the broker's timings. See
  [below](#the-consumer-group-protocol-kip-848).

So a cooperative consumer-protocol member, or a classic one with a broker-side regular expression, doesn't compile.

### Assignors and rebalancing

`ClassicProtocol.rebalancing` picks the rebalance protocol and the assignors the member offers (Java's
`partition.assignment.strategy`). The assignors are the Java client's, with the same protocol names and the same
assignments, so Blood and Java members can share a group:

| `kafka.Assignor` | Java | Assigns |
|---|---|---|
| `.Range` | `RangeAssignor` | per topic, a contiguous range of partitions to each subscriber |
| `.RoundRobin` | `RoundRobinAssignor` | every partition in turn to the next subscriber |
| `.Sticky` | `StickyAssignor` | balanced, keeping each member's partitions where it can |
| `.CooperativeSticky` | `CooperativeStickyAssignor` | the sticky assignment in two rounds, no partition moving straight between members |

- `.Eager { assignors }` (the default is `.Eager { assignors: [.Range] }`): every member gives up all its partitions at
  each rebalance and gets a new set. `assignors` in order of preference; the group runs the one every member offers.
- `.Cooperative` (KIP-429, with the cooperative sticky assignor): a member keeps the partitions it is assigned again
  and gives up only those that move. The member that gets them takes them in a second rebalance, once they were given
  up, so two members never own a partition at once.

Moving a running group from eager to cooperative goes in two rolling restarts, as in Java: first
`.Eager { assignors: [.CooperativeSticky, .Range] }` (still eager), then `.Cooperative` once every member offers it.

What a cooperative rebalance means for leases:

- It happens in `poll`, and `poll` can't be called while a lease is out (`live_view` compile error), so a partition is
  never revoked under a batch being processed.
- Progress accepted for a revoked partition is committed before it goes, under the new generation; if that commit
  fails, `poll` fails with the error and the progress is gone with the partition. `Processed` from a lease before the
  rebalance is refused as `.Stale`, so nothing of a revoked partition can be committed afterwards.
- The kept partitions keep their positions, fetched records and accepted progress: nothing is fetched again, and an
  accepted offset is still committed by the next `commit_accepted` or `close`.
- `lease.rebalance` lists only what changed: `revoked` and `assigned`. A member whose membership expired (`lost` set)
  gives up everything, as in an eager rebalance, and rejoins.
- A member keeps fetching from its kept partitions between the two rounds only from its next `poll`: the rejoin itself
  is blocking, like the rest of `poll`.

<!-- from: examples/docs/consuming.blood#cooperative -->
```blood
/// Consumes every `orders.*` topic except the dead letter ones, rebalancing cooperatively.
priv fn consume_orders(polls: u64) -> Vec<str> needs { kafka.Kafka } fails { kafka.ClientError } {
    let pattern = kafka.TopicPattern.Except {
        include: std.Box.new(kafka.TopicPattern.Glob { glob: "orders.*" }),
        exclude: std.Box.new(kafka.TopicPattern.Glob { glob: "*.dlt" }),
    }
    let classic = kafka.ClassicProtocol { pattern: .Some(pattern), rebalancing: .Cooperative }
    let config = kafka.GroupConfig { group_id: "orders", protocol: .Classic(classic) }
    let g = kafka.GroupConsumer.new(config)?
    defer g.close()
    let seen: Vec<str> = []
    for _ in 0..polls {
        let lease = g.poll()?                             // the only place partitions come and go
        if lease.rebalance is .Some(r) {
            for tp in r.revoked { seen.push("gave up ${tp.topic}-${tp.partition}") }   // its accepted progress is committed
            for tp in r.assigned { seen.push("took ${tp.topic}-${tp.partition}") }     // the rest kept their positions
        }
        let _ = g.commit(lease.done())?
    }
    seen
}
```

### Subscribing by pattern

`ClassicProtocol.pattern` subscribes to every topic that matches a `kafka.TopicPattern` instead of a fixed list (Java's
`subscribe(Pattern)`). There are no regular expressions: a pattern is a `.Prefix`, a `.Glob` (`*` any run, `?` one
character), or `.AnyOf` and `.Except` of those. Internal topics never match. The consumer matches the cluster's topics
when it joins and every `ClientConfig.metadata_max_age` (Java's `metadata.max.age.ms`, 5 minutes) after that; a new
topic that matches, or a deleted one, rejoins the group. Set `GroupConfig.topics` or `pattern`, not both.

### The consumer group protocol (KIP-848)

`GroupConfig.protocol: .Consumer(ConsumerProtocol { .. })` is Java's `group.protocol=consumer` (Kafka 4.0 or newer).
The broker assigns the partitions and hands them over one at a time through heartbeats, so a member joining or leaving
doesn't stop the rest of the group:

<!-- from: examples/docs/consuming.blood#consumer_protocol -->
```blood
/// Consumes every `orders-*` topic in a consumer-protocol group (KIP-848, Kafka 4.0 or newer): the
/// broker assigns the partitions, and moves them one at a time instead of stopping the whole group.
priv fn consume_orders_topics() -> Vec<str> needs { kafka.Kafka } fails { kafka.ClientError } {
    let protocol = kafka.GroupProtocol.Consumer(kafka.ConsumerProtocol {
        assignor: .Uniform,                                         // group.remote.assignor
        regex: .Some(kafka.TopicRegex.new("orders-.*")?),           // matched by the broker (RE2)
    })
    let g = kafka.GroupConsumer.new(kafka.GroupConfig { group_id: "orders-all", topics: [], protocol })?
    defer g.close()
    let lease = g.poll()?                                           // a broker before 4.0: ClientError.Unsupported
    if lease.rebalance is .Some(r) {
        let _ = r.revoked                                           // only the partitions that moved away
    }
    let _ = g.commit(lease.done())?
    [p.topic.clone() for p in g.assignment()]
}
```

What stays the same: leases, `commit`, `accept`, `keep_alive`, `tick`, `close` and static membership
(`GroupConfig.membership`, a static `close` leaves with epoch -2 so a restart keeps its partitions). What changes:

- A `Rebalance` lists only what moved: `revoked` are the partitions given back, `assigned` the new ones; partitions
  the member keeps appear in neither. `lost` still means they were taken away (the member was fenced or its session
  ended) and the progress on them was not committed.
- A heartbeat during a lease only notes the new assignment, and `keep_alive` answers `.Rebalancing` if partitions
  must go back. They go at the next `poll`: it first commits the accepted progress on them, then lets go, so the
  next owner starts where this member finished. A member never commits for a partition it no longer owns.
- The member makes up its id (32 hex digits, `member_id()`) and `generation_id()` is its member epoch. A commit the
  coordinator refuses with `STALE_MEMBER_EPOCH` is retried once the heartbeat has caught up.
- The broker owns the timing: the session timeout and heartbeat interval are the broker's (`group.consumer.*`),
  which is why `ConsumerProtocol` has no such fields. `GroupConfig.rebalance_timeout` is sent.
- `ConsumerProtocol.assignor` picks the broker's assignor (`.Uniform`, `.Range`, or `.Named { name }` for a custom
  one); `.BrokerDefault` sends none. `ConsumerProtocol.regex` subscribes by an RE2 regular expression the broker
  evaluates, with `GroupConfig.topics` left empty; Blood doesn't parse it, and a bad one fails the first `poll` with
  `INVALID_REGULAR_EXPRESSION`. `ConsumerConfig.rack` is sent as the member's rack.
- On a broker without ConsumerGroupHeartbeat version 1, the first `poll` fails with `ClientError.Unsupported` naming
  the consumer group protocol. There is no silent fallback to the classic protocol: switch `protocol` back.

`describe_consumer_group(group_id)` (see [Admin](admin.md#consumer-groups)) returns the group's state, epochs, assignor
and each member's epoch, subscription and assigned and target partitions (ConsumerGroupDescribe).

### Batching commits

`accept` records progress without committing. Commit it later with `commit_accepted`; `close` also commits whatever
was accepted and not yet committed before it leaves the group, so `defer g.close()` doesn't lose finished work.
`retry` hands progress back as undone, and its records are fetched again.

<!-- from: examples/docs/consuming.blood#batching -->
```blood
/// Accepts each lease's progress, and commits every tenth poll; `close` commits the rest.
priv fn consume_in_batches(polls: u64) needs { kafka.Kafka } fails { kafka.ClientError } {
    let g = kafka.GroupConsumer.new(kafka.GroupConfig { group_id: "orders", topics: ["orders"] })?
    defer g.close()                                   // commits what was accepted, then leaves
    for n in 0..polls {
        let lease = g.poll()?
        let _ = g.accept(lease.done())                // recorded, not committed yet
        if n % 10 == 9 { let _ = g.commit_accepted()? }
    }
}
```

### Long-running batches and heartbeats

Heartbeats go out from `poll`, so call it more often than the session timeout. While processing a long lease, call
`lease.keep_alive()` to heartbeat; it returns `.Rebalancing` once the group starts moving: finish up and commit before
`rebalance_timeout`. Between polls, `g.tick()` heartbeats without fetching.

| Setting | Default | Java |
|---|---|---|
| `ClassicProtocol.session_timeout` | 45 s | `session.timeout.ms` (the consumer protocol: the broker's) |
| `ClassicProtocol.heartbeat_interval` | 3 s | `heartbeat.interval.ms`; must be shorter than `session_timeout` (the consumer protocol: the broker's) |
| `GroupConfig.rebalance_timeout` | 300 s | `max.poll.interval.ms` (the rebalance timeout, both protocols) |
| `GroupConfig.max_poll_records` | 500 | `max.poll.records`: the most records one lease holds |
| `GroupConfig.membership` | `.Dynamic` | `.Static { instance_id }` is `group.instance.id` (Kafka 2.3 or newer) |

With static membership the member keeps its partitions across restarts within the session timeout, and `close`
doesn't leave the group.

### Between polls

`pause`, `resume`, `seek` and `max_poll_records` behave as in the Java client. `seek_to(topic, partition, start)` moves
an owned partition to the log start, the end, an offset or the first record at or after a time; like `seek`, it can't
be called while a lease is out, and progress from a lease not yet handed back becomes stale. `assignment()` lists the
partitions owned in the current generation, and `processed()` the offsets accepted since joining.

## Fetching from the nearest replica

A consumer that says which rack (or zone) it runs in, `ConsumerConfig.rack` (Java's `client.rack`), sends it with every
fetch (KIP-392, Fetch version 11, Kafka 2.4 or newer). A cluster that sets `broker.rack` and a `replica.selector.class`
(Kafka's `RackAwareReplicaSelector`) then has the leader name a follower in that rack, and the consumer fetches the
partition from that follower, which saves cross-zone traffic. Without the selector, or without a rack, the leader
serves, as before:

<!-- from: examples/docs/consuming.blood#rack -->
```blood
priv fn consume_nearby(zone: str) needs { kafka.Kafka } fails { kafka.ClientError } {
    let consumer = kafka.ConsumerConfig { rack: zone.clone() }     // client.rack
    let g = kafka.GroupConsumer.new(kafka.GroupConfig { group_id: "orders", topics: ["orders"], consumer })?
    defer g.close()
    let lease = g.poll()?
    let _ = g.commit(lease.done())?
}
```

As in the Java client, the follower is used for `ClientConfig.metadata_max_age` (5 minutes), and then the leader is
asked again. A follower that fails (a broken connection, an error for the partition) is dropped at once, and the next
poll goes to the leader. An `OFFSET_OUT_OF_RANGE` from a follower means it lags behind, not that the position is gone,
so it doesn't reset the position. `ConsumerConfig` holds text, so it doesn't copy: `.clone()` one to use it twice.

## Without a group

`Consumer` reads partitions assigned with `assign(topic, partitions, start)` (`.None` for all of them). Its positions
change only through `assign`, `seek`, `seek_to`, `pause`, `resume` and `poll`, and it commits nothing.
[`examples/hello.blood`](../examples/hello.blood) reads back what it wrote with one; here it replays from a time:

<!-- from: examples/docs/consuming.blood#seek -->
```blood
/// Replays partition 0 of `orders` from the first record of `since`.
priv fn replay(since: std.time.Timestamp) needs { kafka.Kafka } fails { kafka.ClientError } {
    let c = kafka.Consumer.new(kafka.ConsumerConfig {})
    c.assign("orders", .Some([0]), .Timestamp { at: since })?
    let _ = c.poll()?
    c.seek_to("orders", 0, .Earliest)                 // looked up on the next poll
    let _ = c.poll()?
}
```

A `StartFrom` says where to start: `.Earliest`, `.Latest`, `.Offset { offset }`, or `.Timestamp { at }`, the first
record whose timestamp is `at` or later (Java's `offsetsForTimes` followed by `seek`). A time with no record that late
yet starts at the end of the log. A start other than an offset is looked up with ListOffsets on the next poll.
`poll` fetches once from every leader of an assigned, unpaused partition, and returns an empty list when nothing new
arrives within `max_wait`.

## Fetch settings

| Setting | Default | Java |
|---|---|---|
| `ConsumerConfig.max_wait` | 500 ms | `fetch.max.wait.ms` |
| `ConsumerConfig.min_bytes` | 1 | `fetch.min.bytes` |
| `ConsumerConfig.max_bytes` | 50 MiB | `fetch.max.bytes` |
| `ConsumerConfig.partition_max_bytes` | 1 MiB | `max.partition.fetch.bytes` |
| `ConsumerConfig.isolation` | `.ReadUncommitted` | `isolation.level`; `.ReadCommitted` filters out aborted transactions and stops at the last stable offset |
| `ConsumerConfig.reset` | `.Earliest` | `auto.offset.reset` (Java defaults to `latest`); `.Fail` fails instead of resetting, and a group consumer's poll fails with `ClientError.NoOffset` for partitions the group has no committed offset for (Java's `none`) |
| `ConsumerConfig.rack` | `""` | `client.rack` |

An out-of-range position is reset as `reset` says; a `CORRUPT_MESSAGE` fails the poll (fetching again returns the same
bytes). Records that don't decode as the types you expect aren't a poll failure: see [Typed topics](topics.md).

To know where a partition starts and ends, or how far behind a group is, without consuming, see
[Admin](admin.md#offsets-times-and-lag).
