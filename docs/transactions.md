# Transactions

A `TransactionalProducer` writes to several partitions, and commits consumer offsets, atomically. `init` registers its
`transactional_id` with the coordinator, which fences any older producer with the same id and aborts a transaction it
left open, so a restarted instance can't race with a zombie. The producer is linear: `close` it, which aborts a failed
or open transaction.

## Consume-transform-produce, exactly once

`transaction_with` runs a body in a transaction and returns how it ended. Inside the body, a `Txn` token proves the
transaction is open: `send` needs it. It also commits a group consumer's progress in the transaction, so the input's
offsets and the output commit together or not at all, and afterwards hands that progress back to the group itself:
accepted after a commit, retried after an abort, so the input comes back. From
[`examples/exactly_once.blood`](../examples/exactly_once.blood):

<!-- from: examples/exactly_once.blood#enrich -->
```blood
/// Reads `orders`, writes each record upper-cased to `orders.enriched`, and commits both exactly once,
/// until `want` records were committed (or 100 polls pass). Returns how many were committed.
pub fn enrich_orders(want: u64) -> u64 needs { kafka.Kafka } fails { kafka.ClientError } {
    let g = kafka.GroupConsumer.new(kafka.GroupConfig {
        group_id: "orders-enricher",
        topics: ["orders"],
        consumer: kafka.ConsumerConfig { isolation: .ReadCommitted },   // skip aborted input
    })?
    defer g.close()
    let p = kafka.TransactionalProducer.init(kafka.TxnConfig { transactional_id: "orders-enricher" })?
    defer p.close()
    let committed: u64 = 0
    for _ in 0..100 {
        if committed >= want { break }
        let lease = g.poll()?
        let n = lease.len()
        let enriched = enrich(lease)
        let done = lease.done()                          // linear: hand it straight to the transaction
        let outcome = p.transaction_with(mut g, done) { p, t => try {
            let _ = p.send(t, enriched)?
        } }
        match outcome {
            .Committed => committed += n                 // output and offsets are visible together
            .Aborted { reason } => log_abort(reason)     // rolled back; the input comes back on the next poll
            .Fenced { error } => fail error              // another instance took over this transactional id
            .InDoubt { error } => fail error             // the commit may or may not have happened: restart
        }
    }
    committed
}

/// The records of `lease`, upper-cased, addressed to `orders.enriched`.
fn enrich(lease: kafka.Lease) -> Vec<kafka.ProducerRecord> {
    let out: Vec<kafka.ProducerRecord> = []
    for i in 0..lease.len() {
        let r = lease.records()[i]
        let value = std.text.upper(examples.text(r.value))
        out.push(kafka.ProducerRecord { topic: "orders.enriched", key: r.key.clone(), value: .Some(std.bytes.of_str(value)) })
    }
    out
}
```

Without a consumer, `p.transaction { p, t => try { ... } }` does the same for records alone:

<!-- from: examples/docs/errors.blood#records-only -->
```blood
/// Writes `records` in one transaction, without a consumer.
priv fn write_atomically(mut p: kafka.TransactionalProducer, records: [kafka.ProducerRecord]) -> bool needs { kafka.Kafka } {
    let outcome = p.transaction { p, t => try {
        let _ = p.send(t, records)?
    } }
    outcome is .Committed
}
```

The body returns `Result<(), ClientError>`: `.Ok` commits, `.Err(reason)` aborts with that reason. Nothing fails out of
either scope; every way a transaction ends is a `TxnOutcome`:

| `TxnOutcome` | Meaning | What to do |
|---|---|---|
| `Committed` | Its records (and offsets) are visible to read_committed consumers | Go on |
| `Aborted { reason }` | Rolled back: the body returned `reason`, or starting, sending the offsets or committing failed with it. read_committed consumers never see its records | Go on; the input comes back on the next poll |
| `Fenced { error }` | Another producer took over the transactional id, or this one may not use it. Every later transaction ends `Fenced` too | Stop and `close` |
| `InDoubt { error }` | Whether the commit took effect couldn't be learned: it may have committed or not | Treat it like `Fenced`: stop, close the producer and the consumer, and start the instance again |

After a failed transaction whose abort didn't get through, the producer is left `MustAbort` (see `p.state()`), and the
next transaction aborts what's left of it first, by bumping the epoch; otherwise the coordinator aborts it after
`transaction_timeout`. What each mistake does is in [Concepts](concepts.md#transactions-a-token-that-proves-one-is-open).

Consumers of the output should set `ConsumerConfig.isolation: .ReadCommitted`, so they skip aborted records and stop at
the last stable offset.

## A commit whose result is unknown

A commit whose EndTxn reply is lost is never reported `Aborted`, which would have `transaction_with` hand the input
back to be processed and written a second time:
1. EndTxn(commit) is retried with the same producer id and epoch until `delivery_timeout`, as the Java client does. A
   coordinator that already committed answers the retry with success, one still completing the commit with
   `CONCURRENT_TRANSACTIONS`, which is retried.
2. If the result is still unknown (a retry was refused, the producer was fenced meanwhile, or the deadline passed),
   `transaction_with` settles it by the group's committed offsets, which were part of the transaction. First it makes
   the transaction final at the coordinator: a fence already did; otherwise InitProducerId with the current epoch waits
   out a commit being completed and aborts one that never arrived. Then if the offsets moved, it committed
   (`Committed`, the progress is accepted); if they didn't, it aborted (`Aborted`, or `Fenced` if the producer was
   fenced; the progress is retried).
3. If nothing settles it (a plain `transaction`, which has no offsets to read, or a step of the settling that fails),
   the outcome is `InDoubt { error }`: it may have committed or not. `transaction_with` then neither accepts nor
   retries the progress, nothing accepted is committed any more (not even by `close`), and the group consumer's `poll`
   fails from then on. Treat it like `Fenced`: stop, close both, and start the instance again. The new producer's
   `init` finishes the transaction, so the group's committed offsets, read when the new consumer first polls (after
   `init`, as above), say where to resume.

## Owning the producer

The scoped API above leaves the producer in scope after it's fenced; using it again fails only at runtime. The second
API moves the producer into the transaction and hands it back through how it `Ended`. A fenced producer just isn't
there any more. From [`examples/owned_txn.blood`](../examples/owned_txn.blood):

<!-- from: examples/owned_txn.blood#send-batches -->
```blood
/// Sends each batch in its own transaction, trying a batch again after an abort. Returns the
/// producer when every batch is committed, or `.None` once it is fenced or a commit is in doubt: there
/// is no producer left to misuse.
pub fn send_batches(move first: kafka.TransactionalProducer, batches: [Vec<kafka.ProducerRecord>]) -> Option<kafka.TransactionalProducer> needs { kafka.Kafka } {
    loop (p: kafka.TransactionalProducer = first, i: u64 = 0) {
        if i == batches.len() { break .Some(p) }
        let t = match move p.open() {
            .Open { txn } => txn
            .NotOpened { producer, .. } => continue(producer, i)     // try again
            .Fenced { .. } => break .None
        }
        let sent = try t.send(batches[i])
        match move (if sent.is_ok() { t.commit() } else { t.abort() }) {
            .Committed { producer } => continue(producer, i + 1)
            .Aborted { producer, .. } => continue(producer, i)       // the same batch again
            .Fenced { .. } | .InDoubt { .. } => break .None         // the producer is gone
        }
    }
}
```

`open` gives `Opened.Open { txn }`, `.NotOpened { producer, error }` (the transaction couldn't start, for example
because aborting the previous failed one didn't get through; the producer is back, unchanged) or `.Fenced { error }`.
An `OwnedTxn` ends in `commit` (which aborts if the transaction failed before or during the commit), `abort`, or
`commit_with(mut g, done)`, which commits the progress in the transaction and hands it back like `transaction_with`; to
abort instead, `g.retry(done)` and `t.abort()`. Each gives `Ended.Committed { producer }`,
`.Aborted { producer, reason }` (`reason` is `.None` when you asked for the abort), `.Fenced { error }`, after which
the coordinator has aborted the transaction, or `.InDoubt { error }`, which mirrors `TxnOutcome.InDoubt`: the producer
is gone, as after a fence. After `commit_with`, an unknown result is settled by the group's offsets first, as above:

<!-- from: examples/owned_txn.blood#run -->
```blood
/// Starts a producer for `transactional_id`, sends the batches, and closes the producer if it is
/// still there. Returns whether it was fenced (or a commit was in doubt).
pub fn run(transactional_id: str, topic: str) -> bool needs { kafka.Kafka } fails { kafka.ClientError } {
    let p = kafka.TransactionalProducer.init(kafka.TxnConfig { transactional_id: transactional_id.clone() })?
    match move send_batches(p, batches(topic)) {
        .Some(p) => {
            if p.close() is .Some(e) { fail e }
            false
        }
        .None => true                                    // fenced or in doubt: restart the instance
    }
}
```

Why both exist:
- **Scoped API.** The producer stays a local guarded by `defer p.close()`, so `?` works around transactions. Fencing
  is a runtime outcome. Use it when transactions are one part of a larger program.
- **Owned API.** Fencing is a type-level fact, and every way a transaction ends must be matched. The cost: while a
  transaction is open the producer lives inside it, so `defer` can't guard it, and every fallible step in between must
  be handled rather than `?`-ed. Use it for a dedicated loop where being fenced must end this instance's work.

Both run on one implementation (starting, the group's offsets, ending, the progress bookkeeping), and a producer can
switch between them between transactions.

## Settings

| Setting | Default | Java |
|---|---|---|
| `TxnConfig.transactional_id` | (required) | `transactional.id`; must not be empty |
| `TxnConfig.transaction_timeout` | 60 s | `transaction.timeout.ms`: the coordinator aborts a transaction left open longer |
| `TxnConfig.compression` | `.None` | `compression.type` |
| `TxnConfig.ack_timeout`, `delivery_timeout`, `max_block`, `batch_size`, `max_request_size` | as `ProducerConfig` | see [Producing](producing.md) |

Transactions are always idempotent with acks=all, so there is no delivery to choose. Before Kafka 2.5, TxnOffsetCommit
carries no generation, so a zombie group member's transactional commit is fenced by the transaction alone, and
InitProducerId can't bump the epoch of a known producer id, so a producer that has to recover starts again with a new
id.
