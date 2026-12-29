# Consuming

Two consumers: `GroupConsumer`, a member of a consumer group that gets its partitions from the group and commits
offsets to it, and `Consumer`, which reads partitions you assign by hand and commits nothing.

## In a group

A `GroupConsumer` subscribes to `GroupConfig.topics` (fixed for its life) in group `group_id`. The first `poll` joins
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
            let value = examples.text(lease.records[i].value.clone())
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

Range assignment is identical to the Java client's, and the consumer works in the same group as Java consumers. It
speaks the classic group protocol (join, sync, heartbeat, leave), not KIP-848, and rebalances eagerly.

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
| `GroupConfig.session_timeout` | 45 s | `session.timeout.ms` |
| `GroupConfig.heartbeat_interval` | 3 s | `heartbeat.interval.ms`; must be shorter than `session_timeout` |
| `GroupConfig.rebalance_timeout` | 300 s | `max.poll.interval.ms` (the JoinGroup rebalance timeout) |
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
| `ConsumerConfig.reset` | `.Earliest` | `auto.offset.reset` (Java defaults to `latest`); `.Fail` fails instead of resetting |
| `ConsumerConfig.rack` | `""` | `client.rack` |

An out-of-range position is reset as `reset` says; a `CORRUPT_MESSAGE` fails the poll (fetching again returns the same
bytes). Records that don't decode as the types you expect aren't a poll failure: see [Typed topics](topics.md).

To know where a partition starts and ends, or how far behind a group is, without consuming, see
[Admin](admin.md#offsets-times-and-lag).
