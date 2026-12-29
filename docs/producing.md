# Producing

## `Producer.send`

`Producer.send` takes the records by value and returns where each landed, in order. When it can't write them all, the
`SendError` hands back the ones it didn't write, so retrying them can't write anything twice:

<!-- from: examples/docs/producing.blood#send -->
```blood
/// Sends `records`; returns those to send again later, which can't be written twice.
priv fn produce(move records: Vec<kafka.ProducerRecord>) -> Vec<kafka.ProducerRecord> needs { kafka.Kafka } fails { kafka.ClientError } {
    let p = kafka.Producer.new(kafka.ProducerConfig {})?    // idempotent by default
    let sent = try p.send(records)
    match move sent {
        .Ok(metadata) => {
            for m in metadata { let _ = (m.partition, m.offset) }     // where each landed, in order
            []
        }
        .Err(e) => {
            let _ = e.written                  // one per record: where it landed, or .None
            let _ = e.in_doubt                 // a response was lost: resending may duplicate, dropping may lose
            if !e.is_retriable() { fail e.cause }
            e.unsent                           // refused or never sent: safe to send again
        }
    }
}
```

A `ProducerRecord` has a `topic`, an optional `partition` (`.None` lets the partitioner choose: by the key's murmur2
hash like the Java client, or round-robin without a key), an optional `key` and `value` (a record with a key and no
value is a tombstone), `headers`, and an optional `timestamp` (milliseconds since the epoch; `.None` uses the current
time). For typed keys and values, see [Typed topics](topics.md).

`Producer` is idempotent by default: it keeps its producer id, epoch and per-partition sequence numbers between sends,
so its own retries, including those after a lost response, never write a record twice. `producer_id()` and `epoch()`
show them once the first idempotent send has run.

## Retries and deadlines

Retriable failures (leader moves, timeouts, lost connections) are retried after a metadata refresh, waiting
`retry_backoff`, doubled after each retry up to `retry_backoff_max` and moved up or down by as much as a fifth at
random, as the Java client does. A batch is given up on once `delivery_timeout` has passed since the send began. A
partition without a leader (an election) is waited for the same way, and a topic the cluster doesn't list yet for up
to `max_block`. Records for other partitions go out meanwhile. Producing doesn't count retries, so
`ClientConfig.retries` doesn't apply to it.

| After a send gives up on a batch | The records | The producer |
|---|---|---|
| The broker refused it, or it never went out | in `unsent` | keeps its id, epoch and sequences: the next batch reuses the sequence, so there is no gap |
| It may have been written (no answer, or `REQUEST_TIMED_OUT` from the leader) | in `in_doubt` | moves to the next epoch of the same id and starts its sequences over, as the Java client does |
| Other batches of the same send were written | only in `written`, never handed back | |
| A batch of the same partition ahead of it was given up on | in `unsent` | as for that batch: writing these alone would leave a gap |

`SendError.cause` is the error that refused a batch, or the last retriable one when `delivery_timeout` ran out, and
`is_retriable()` says whether sending `unsent` again may succeed.

| Setting | Default | Java |
|---|---|---|
| `ProducerConfig.delivery` | `.Idempotent` | `acks` and `enable.idempotence` (see [Concepts](concepts.md#delivery-and-senderror-nothing-written-twice-by-accident)) |
| `ProducerConfig.compression` | `.None` | `compression.type`: `.Gzip`, `.Snappy` (xerial framing), `.Lz4`, `.Zstd` |
| `ProducerConfig.delivery_timeout` | 120 s | `delivery.timeout.ms` |
| `ProducerConfig.max_block` | 60 s | `max.block.ms` (the wait for metadata) |
| `ProducerConfig.ack_timeout` | 25 s | the Produce request's timeout (Java uses `request.timeout.ms`); must be shorter than `ClientConfig.request_timeout` |
| `ProducerConfig.batch_size` | 16 KiB | `batch.size` (measured before compression; Java estimates the compressed size) |
| `ProducerConfig.max_request_size` | 1 MiB | `max.request.size` |
| `ClientConfig.retry_backoff` | 100 ms | `retry.backoff.ms` |
| `ClientConfig.retry_backoff_max` | 1 s | `retry.backoff.max.ms` |

`Producer` is the only way to produce outside a transaction. `delivery: .FireAndForget`, `.Leader` or `.AllReplicas`
gives acks=0, 1 or all without idempotence, where a retry after a lost response can write a batch twice, and
`SendError.in_doubt` says which records that may have happened to:

<!-- from: examples/docs/producing.blood#delivery -->
```blood
/// acks=1 without idempotence: a retry after a lost response may write a batch twice, and
/// `SendError.in_doubt` names the records that may have happened to.
priv fn produce_fast(move records: Vec<kafka.ProducerRecord>) needs { kafka.Kafka } fails { kafka.ClientError, kafka.SendError } {
    let p = kafka.Producer.new(kafka.ProducerConfig { delivery: .Leader })?
    let _ = p.send(records)?
}
```

`TxnConfig` has the same `delivery_timeout`, `max_block`, `batch_size` and `max_request_size`. In a transaction a
failed `send` fails the transaction, and the abort hides whatever part of it was written from read_committed consumers
(see [Transactions](transactions.md)).

## Batches and requests

A send cuts each partition's records into batches of at most `batch_size` bytes, measured as the records are encoded
before compression (a record bigger than that gets a batch of its own), and puts each leader's batches into Produce
requests of at most `max_request_size` bytes, at most one batch per partition per request, as the broker requires.
Every leader's requests go out before any response is read, so the leaders write at the same time and a send to
several of them takes about as long as the slowest (see [Concurrent requests](#concurrent-requests)).

<!-- from: examples/docs/producing.blood#sizes -->
```blood
priv fn produce_big(move records: Vec<kafka.ProducerRecord>) needs { kafka.Kafka } fails { kafka.ClientError, kafka.SendError } {
    let p = kafka.Producer.new(kafka.ProducerConfig { batch_size: 65_536, max_request_size: 4_194_304, compression: .Lz4 })?
    let _ = p.send(records)?
}
```

- A broker that refuses a batch as too large (`MESSAGE_TOO_LARGE`, its `message.max.bytes` or the topic's
  `max.message.bytes`, or `RECORD_LIST_TOO_LARGE`) gets it again in two halves, at once, until the halves fit. The
  halves keep the batch's sequence range, so nothing moves the producer to another epoch. Java's `Sender` splits on
  `MESSAGE_TOO_LARGE` only, into batches of `batch.size`; halving also gets under a broker limit smaller than
  `batch_size`.
- A single record the broker still refuses fails with the broker's error, in `unsent`, and so do the records behind it
  in its partition (writing them would leave a gap). Halves already written stay in `SendError.written`, with their
  offsets, and nothing split is in doubt: the producer keeps its epoch, and the next send reuses the refused record's
  sequence. Producers without idempotence split the same way.
- A record that is bigger than `max_request_size` as a batch of one is never sent: it comes back in `unsent` with
  `ClientError.RecordTooLarge { size, limit }` (`a record of 1048700 bytes (as a batch of one) is larger than the
  producer's max_request_size of 1048576 bytes`), as Java's `RecordTooLargeException`. The other records go out.

There is no linger or background accumulator: a send writes what it was given, now, and returns when the broker has
answered (or, with `FireAndForget`, when the request is sent). To batch more, send more records at once.

## Concurrent requests

The client has no threads: overlap comes from writing every request before reading any response. A send writes one
Produce request to each leader (more if `max_request_size` cuts them), then reads the responses in the order it sent
the requests. Each response is waited for until the request's own deadline, the client's `request_timeout` from when
the request went out, so a slow broker delays reading the others' responses but not their arrival, and no request
waits longer than its timeout.

A partition's batches keep their order:

- Without idempotence, a partition has one batch in flight at a time (Java's `max.in.flight.requests.per.connection=1`),
  so a retry can't overtake the batch behind it. Batches of other partitions on the same leader go out with it.
- An idempotent producer (and a transactional one) has up to five batches of a partition in flight on the leader's
  connection, in successive requests, as Java's idempotent producer does. The broker writes a connection's requests in
  order and refuses a batch whose sequence would leave a gap (`OUT_OF_ORDER_SEQUENCE_NUMBER`). A batch refused only
  because the one ahead of it wasn't written follows that batch: sent again behind it (not in doubt), or handed back in
  `unsent` with it. A partition's first batch of an epoch goes alone, because a broker that doesn't know the producer
  yet takes any sequence (Kafka 2.5 and newer) and could write a later batch first.
- A connection that breaks fails every request in flight on it: their batches are in doubt and retried with the same
  sequences, so the broker drops what it already wrote.
