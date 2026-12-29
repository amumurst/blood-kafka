# Typed topics

A `Topic<K, V>` is a topic name with types. Each part picks its format by its type, and the same flow works for every
format: set up a `Writer<K, V>` once, build records with it, and decode what a consumer gets with the topic. From
[`examples/typed_topic_dlt.blood`](../examples/typed_topic_dlt.blood):

<!-- from: examples/typed_topic_dlt.blood#order -->
```blood
@derive(std.Json, Eq)
pub struct Order {
    pub id: i64
    pub item: str
}
```

<!-- from: examples/typed_topic_dlt.blood#produce -->
```blood
/// Two orders, a tombstone, and one record that isn't JSON (as a broken producer would write it).
pub fn records() -> Vec<kafka.ProducerRecord> fails { kafka.format.Error } {
    let w = orders().writer()                                     // plain formats: nothing to set up
    [
        w.record("o-1", kafka.format.Json { value: Order { id: 1, item: "lamp" } })?,
        w.unkeyed(kafka.format.Json { value: Order { id: 2, item: "desk" } })?,
        w.tombstone("o-3")?,                                      // a key and no value: deletes o-3 when compacted
        kafka.ProducerRecord { topic: "orders", key: .Some(std.bytes.of_str("o-4")), value: .Some(std.bytes.of_str("{not json")) },
    ]
}

/// Writes `records()`.
pub fn produce() needs { kafka.Kafka } fails { kafka.ClientError, kafka.SendError, kafka.format.Error } {
    let p = kafka.Producer.new(kafka.ProducerConfig {})?
    let _ = p.send(records()?)?
}
```

A writer only takes a `K` and a `V`, so writing an order to the payments topic is a compile error, and what it builds
is an ordinary `ProducerRecord` for any producer or transaction. `record`, `unkeyed` (no key: round-robin over the
partitions) and `tombstone` (a key and no value: deletes the key on a compacted topic) fail only for a value a schema
format can't write in its schema (a hand-written `avro.Avro` that doesn't fit its own); with plain formats they can't.

## Formats

A type gets a format by implementing `kafka.format.Format` (`encode` and `decode`), and `kafka.format.Wire` (`write`,
which `kafka.format.write_plain` implements for any `Format`) so writers can write it. Built in, byte-compatible with the
Java serializers:

| Type | Java serializer | Bytes |
|---|---|---|
| `str` | `StringSerializer` | UTF-8 |
| `i32`, `i64` | `IntegerSerializer`, `LongSerializer` | big-endian |
| `f64` | `DoubleSerializer` | big-endian |
| `Vec<u8>` | `ByteArraySerializer` | as is |
| `kafka.format.Json<T>` for any `@derive(std.Json)` type | a JSON serializer | `std.json.encode` |

For another encoding of the same type, wrap it the way `Json<T>` does. `kafka.format.encode(x)` and
`kafka.format.decode<T>(bytes)` use a format without a topic. Avro with a schema registry is `kafka.avro.Avro<T>`, in
[Avro](avro.md).

## Records that don't decode

Decoding is per record and never fails the poll. A record that isn't a `K` and a `V` comes back as `Undecodable`, with
the raw record, the part that failed and a `kafka.format.Error` saying why (`Width`, `NotUtf8`, `Json`, and for schema
formats `ShortFrame`, `NotFramed`, `Unregistered`, `Refused`, `Schema`; `show()` says it in a sentence).
`dead_letter(topic)` addresses it to another topic with headers saying where it came from, so it can be parked and the
lease marked done:

<!-- from: examples/typed_topic_dlt.blood#sort-out -->
```blood
/// Handles the orders in `lease`; returns the records that aren't orders, addressed to `orders.dlt`.
pub fn sort_out(lease: kafka.Lease, mut handled: Vec<Order>) -> Vec<kafka.ProducerRecord> {
    let dead: Vec<kafka.ProducerRecord> = []
    for i in 0..lease.len() {
        match orders().decode(lease.records[i]) {
            .Ok(r) => if r.value is .Some(json) { handled.push(json.value) }   // .None: a tombstone
            .Err(bad) => dead.push(bad.dead_letter("orders.dlt"))   // headers say where it came from, and why
        }
    }
    dead
}
```

The headers are `error.topic`, `error.partition`, `error.offset`, `error.part` (`key` or `value`) and `error.reason`
(the error's sentence), next to the record's own. Parking only after the dead letters are written keeps a crash from
losing them:

<!-- from: examples/typed_topic_dlt.blood#consume -->
```blood
/// Consumes `orders` until `want` records were seen, parking the ones that aren't orders. Returns the
/// orders handled.
pub fn consume(want: u64) -> Vec<Order> needs { kafka.Kafka } fails { kafka.ClientError } {
    let p = kafka.Producer.new(kafka.ProducerConfig {})?
    let g = kafka.GroupConsumer.new(kafka.GroupConfig { group_id: "orders-dlt-example", topics: ["orders"] })?
    defer g.close()
    let handled: Vec<Order> = []
    let seen: u64 = 0
    for _ in 0..100 {
        if seen >= want { break }
        let lease = g.poll()?
        let n = lease.len()
        let dead = sort_out(lease, mut handled)
        let parked = try p.send(dead)                             // no `?` while the lease is out
        match parked {
            .Ok(_) => {
                seen += n
                let _ = g.commit(lease.done())?
            }
            .Err(_) => { let _ = g.retry(lease.release()) }       // not parked: handle them again later
        }
    }
    handled
}
```

Decoding another topic's record with `orders` is a bug in the caller, not in the record, so it traps
(`requires r.topic == t.name`) instead of coming back as `Undecodable`.

A decoded record is a `TypedRecord<K, V>`: the record's topic, partition, offset, timestamp and headers, with `key`
and `value` as `Option<K>` and `Option<V>` (`.None` when the record had none; a value of `.None` is a tombstone).
