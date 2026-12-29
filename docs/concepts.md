# Concepts

The client leans on Blood's type system for the guarantees a Kafka client usually leaves to documentation. This page
says which values are linear and why, what `Delivery` and `SendError` promise, and what each mistake does: a compile
error, a refusal at runtime, or something that can't be written at all.

## Leases: records you have to finish

`GroupConsumer.poll` doesn't return a list. It lends the records out as a linear `Lease`, borrowed from the
consumer's buffer without copying. A lease ends in exactly one of three ways, each giving `Processed`, also linear:

- `lease.done()`: every record was processed.
- `lease.done_through(i)`: records up to and including `records[i]` were processed; the rest are fetched again.
- `lease.release()`: nothing was processed; every record is fetched again.

`Processed` then goes to `g.commit` (record it and commit), `g.accept` (record it, commit later), `g.retry` (hand it
back as undone: its records come again) or `transaction_with` (commit it in a transaction). So the only offsets that
can be committed are those of records the code said it finished. From
[`examples/group_consumer.blood`](../examples/group_consumer.blood):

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

| Mistake | What happens |
|---|---|
| Forgetting to commit or release a lease | Compile error (`linear_not_consumed`) |
| Bailing out with `?` while holding a lease | Compile error: decide what happens to the records first |
| Calling `poll` or `seek` while holding a lease | Compile error (`live_view`). `poll` is where rebalances happen, so none can land mid-batch |
| Committing records you fetched but didn't process | Not expressible: only `done`/`done_through` produce something to commit |
| Forgetting what became of `Processed` | Compile error (`linear_not_consumed`) |
| Committing progress from an older lease or generation | Refused at runtime with `.Stale` or `.Rebalancing` |
| Forgetting to `close` a `GroupConsumer` | Compile error: it must leave its group |

The compile errors are checked by [`tools/compile-fail/`](../tools/compile-fail/), which CI runs. Two of them:

<!-- from: tools/compile-fail/linear/linear.blood#bail-with-lease -->
```blood
/// `?` while the lease is out: what happens to its records isn't decided.
pub fn bail_with_lease(mut g: kafka.GroupConsumer) needs { kafka.Kafka } fails { kafka.ClientError } {
    let lease = g.poll()?
    kafka.Kafka.refresh_metadata(["orders"])?
    let _ = g.commit(lease.done())?
}
```

<!-- from: tools/compile-fail/views/views.blood#poll-twice -->
```blood
/// Polling again while the lease is out: `poll` is where rebalances happen.
pub fn poll_twice(mut g: kafka.GroupConsumer) needs { kafka.Kafka } fails { kafka.ClientError } {
    let lease = g.poll()?
    let next = g.poll()?
    let _ = g.commit(lease.done())?
    let _ = g.commit(next.done())?
}
```

A rebalance is a value too: the `poll` that rejoined the group carries `lease.rebalance`, with the partitions revoked
and assigned and whether they were `lost` (taken away rather than handed back). There are no callbacks to register.
With cooperative rebalancing the member keeps the partitions it is assigned again, with their progress, and only the
revoked ones go; see [Consuming](consuming.md#assignors-and-rebalancing).
With the consumer group protocol (KIP-848) partitions move one at a time through heartbeats, but the lease rule holds
the same way: a heartbeat during a lease only notes what must go, and the next `poll` commits the accepted progress
on those partitions before it lets them go (see [Consuming](consuming.md#the-consumer-group-protocol-kip-848)).

## Transactions: a token that proves one is open

`TransactionalProducer.send` needs a `Txn`, and only a running transaction hands one out: `transaction` and
`transaction_with` run a body with one and end the transaction when it returns, and the owned API's `open` moves the
producer into an `OwnedTxn` that must end in `commit`, `commit_with` or `abort`. Offsets go into a transaction only as
a lease's `Processed`, and `transaction_with` hands that progress back to the group afterwards: accepted after a
commit, retried after an abort. Every way a transaction ends is a `TxnOutcome` (`Committed`, `Aborted`, `Fenced` or `InDoubt`); nothing fails out of
the scope.

| Mistake | What happens |
|---|---|
| Sending before `init`, or outside a transaction | Compile error: `send` needs a `Txn`, and only a running transaction hands one out |
| Leaving a transaction open, or ending it twice | Can't be written: the scope starts and ends it, and there is no public `begin`, `commit` or `abort` |
| Committing offsets without the progress they stand for | Can't be written: offsets go in only as a lease's `Processed`, with `transaction_with` |
| Forgetting to accept or retry the progress after the transaction | Can't happen: `transaction_with` does it |
| `?` between finishing a lease and the transaction | Compile error: `Processed` is linear, so hand it straight to `transaction_with` |
| Forgetting `close` | Compile error; `close` aborts a failed transaction |
| Progress a later poll superseded | `Aborted`: its records may already be another member's |
| A token from another producer, or a transaction inside another's body | Refused at runtime: `send` fails, or the inner transaction ends `Aborted` |
| Going on after being fenced | Runtime: every later transaction ends `Fenced` (the owned API makes this a compile error) |
| Going on after a commit in doubt | Runtime: the group consumer's `poll` fails (the owned API gives no producer back) |

See [Transactions](transactions.md).

## Delivery and `SendError`: nothing written twice by accident

`ProducerConfig.delivery` is one choice instead of Java's `acks` plus `enable.idempotence`:

| `Delivery` | Java | What a lost response can do |
|---|---|---|
| `FireAndForget` | `acks=0` | Nothing is confirmed; offsets come back as -1, and a lost request loses its records |
| `Leader` | `acks=1` | A retry can write a batch twice; lost if the leader dies before a follower copies it |
| `AllReplicas` | `acks=all` | A retry can write a batch twice |
| `Idempotent` (the default) | `acks=all`, `enable.idempotence=true` | Nothing: the broker drops a retry it already wrote |

`Producer.send` takes the records by value. When it can't write them all, its `SendError` hands back the ones it didn't
write in `unsent` (refused, or never sent: sending them again can't duplicate them), the ones whose fate is unknown in
`in_doubt` (a response was lost: resending may duplicate, dropping may lose, so only the caller can choose), and where
each written one landed in `written`. A transaction can't be sent with acks=0: its delivery is sealed (below). See
[Producing](producing.md).

## Sealed state

Fields that hold a guarantee are `priv`: other packages can read them but can't write or borrow them mutably. So
`p.config.delivery = .FireAndForget` on a `TransactionalProducer` (transactional records with acks=0),
`g.consumer.seek(..)` on a `GroupConsumer` (around the group's lease and offset bookkeeping), or changing a
`Producer`'s delivery or a `Consumer`'s positions doesn't compile (`sealed_field_write`):

<!-- from: tools/compile-fail/sealed/sealed.blood#downgrade -->
```blood
/// Turning a transactional producer into a fire-and-forget one would send transactional records with acks=0.
pub fn downgrade_delivery(mut p: kafka.TransactionalProducer) {
    p.config.delivery = .FireAndForget
}
```

The `Kafka` service's raw operations (sending a frame, forgetting the controller) are private operations of the
service, which only `kafka` itself can call, and the cluster state behind `Kafka.Live` is a private type. Starting,
committing or aborting a transaction, and sending offsets into one, are `priv` methods of `TransactionalProducer`, so
only the scopes and `OwnedTxn` do them (`dot_call` from outside). Everything else that isn't user API is `priv` too:
the helpers behind producing, fetching, the group protocol and the memory broker. Blood keeps a `priv` method in its
own file, so internals shared between files are `priv` free functions (`poll_into(mut consumer, ..)`), which the
package's own files can call. [`tools/compile-fail/check.sh`](../tools/compile-fail/check.sh) checks that each of these
is refused.

## Typed settings

Every setting is a typed field that names its Java equivalent in its doc comment. Durations are `std.time.Duration`
(`std.time.seconds(30)`, not `30_000`), counts that must be positive are refined types (`max_poll_records: 0`
doesn't compile, `contract_violation_static`), and choices are enums instead of sentinels (`Partitions.BrokerDefault`
instead of `-1`, `Isolation.ReadCommitted` instead of `1`, `GroupMembership.Static { instance_id }` instead of an
optional string). SASL passwords and OAUTHBEARER tokens are `std.Redacted<str>`, so showing a configuration or a
token never prints them. See [Connecting](connecting.md) and [From Java](from-java.md).

## Errors as values

Every error code of Kafka 3.9 is a variant of `kafka.protocol.ErrorCode`, classified by a match without a wildcard, so
a code added without a class doesn't compile. Failures are closed enums (`ClientError`, `kafka.format.Error`,
`kafka.avro.RegistryError`, `avro.Error`), so a caller can act on the kind. A record that doesn't decode isn't a
failure at all: it comes back as an `Undecodable` value. See [Errors](errors.md).
