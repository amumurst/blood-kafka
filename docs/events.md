# Events and metrics

What the client does is reported as typed events, `kafka.Event`, to a service, `kafka.Events`: every request (API key,
broker, latency, connection error), each retry and how long it waited, broker throttles, connections opened and closed
(and whether they broke), partitions a group consumer was assigned or gave up, producer epoch bumps, and how each
transaction ended. A layer on top of `Kafka.Live`, `kafka.Kafka.Observed`, sends them there; the layer chosen for
`Events` decides what happens to them:

| Layer | What it does |
|-------|--------------|
| `Events.Silent` | Drops them (the default of a `main` that names `kafka.Events` without providing it) |
| `Events.Counting` | Adds them up in `kafka.EventCounts`, read with `kafka.EventMetrics.counts()` |
| `Events.Logging` | Writes each one to `std.Log` under the target `kafka`: requests and retries at debug, failures, throttles and broken connections at warn, the rest at info |

From [`examples/events.blood`](../examples/events.blood):

<!-- from: examples/events.blood#main -->
```blood
/// Produces under `Events.Counting` and prints what the client did.
pub fn main() fails { kafka.ClientError, kafka.SendError } {
    provide { std.sys.Host } {
        let config = kafka.ClientConfig { bootstrap: examples.bootstrap() }
        provide { tls.awslc.Sys, tls.awslc.Live, kafka.Network.Live, kafka.Kafka.Live(config), kafka.Events.Counting, kafka.Kafka.Observed } {
            produce_some("events-example")?
            examples.say(summary(kafka.EventMetrics.counts()))
        }
    }
}
```

For logs, provide `kafka.Events.Logging` in place of `kafka.Events.Counting`, in a `main` that has `std.Log`.

Code that uses the client doesn't change: it still says `needs { kafka.Kafka }`, and `Kafka.Observed` provides
`kafka.Kafka` itself, wrapping the `Kafka.Live` below it. Without it, `Kafka.Live` makes no events at all, so a client
that isn't observed pays nothing for them: no event is built, kept or sent. `Kafka.Observed` reports what happens from
when it starts, so the bootstrap connection `Kafka.Live` opened before isn't among them.

| `Event` | When |
|---|---|
| `Request { api, broker, latency, error }` | A request got its response, or failed on the connection with `error`, a `ConnectionError` (`.TimedOut { op }`, `.Closed`, ...; `show()` for a sentence). An error code in the response is not a failed request: the caller handles it, and a retry shows as `Retry`. A Produce with acks=0 completes when it is sent. The handshake of a new connection is part of `ConnectionOpened` |
| `Retry { attempt, waited }` | The client waited before retry number `attempt` (from 1) of a request |
| `Throttled { broker, wait }` | A broker asked the client to hold its next request (a quota, KIP-219) |
| `ConnectionOpened { broker, address }` | A connection was opened and its handshake (ApiVersions, SASL) went through |
| `ConnectionClosed { broker, address, broken }` | A connection was closed: `broken` if it failed |
| `Reauthenticated { broker, address }` | A connection authenticated again before the SASL session the broker gave it ended (KIP-368) |
| `Assigned { group, partitions }` | A group consumer joined and was given partitions: with `.Cooperative` rebalancing, only those it didn't own before |
| `Revoked { group, partitions, lost }` | A group consumer gave partitions up: all of them to rejoin, or with `.Cooperative` rebalancing only those that moved; `lost` if they were taken away |
| `EpochBumped { producer_id, epoch }` | A producer moved to a new epoch, so its sequences start over |
| `TransactionEnded { transactional_id, end }` | A transaction ended: `Committed`, `Aborted`, `Fenced` or `InDoubt` |

`EventCounts` has `requests`, `failed_requests`, `request_ns`, `retries`, `throttles`, `throttled_ns`,
`connections_opened`, `connections_closed`, `connections_broken`, `reauthentications`, `assigned`, `revoked`, `epoch_bumps`, `commits`,
`aborts`, `fenced` and `in_doubt`.

To feed metrics elsewhere, write a layer of your own, with a service of your own to read it:

<!-- from: examples/events.blood#own-layer -->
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

<!-- from: examples/events.blood#test -->
```blood
test "events: a throttled send is counted" {
    provide { std.sys.Clock.Test, kafka.Network.Memory } {
        kafka.MemoryControl.create_topic("orders", 1)
        provide { kafka.Kafka.Live(kafka.ClientConfig { bootstrap: kafka.memory_bootstrap() }), kafka.Events.Counting, kafka.Kafka.Observed } {
            kafka.MemoryControl.throttle_next(kafka.protocol.PRODUCE.key, std.time.seconds(1))
            produce_some("orders")?
            let counts = kafka.EventMetrics.counts()
            assert counts.throttles == 1 && counts.failed_requests == 0
            assert counts.requests >= 2                               // metadata, InitProducerId, Produce
        }
    }
}
```

The Java client's counterparts are its metrics (`request-latency-avg`, `record-retry-total`,
`produce-throttle-time-avg`, `connection-creation-total`, ...), its `ConsumerRebalanceListener` and its interceptors.
Here they are one typed stream, provided like any other service rather than registered at runtime. How it's built is in
[Architecture](architecture.md#events).
