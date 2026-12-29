# Admin

Admin calls are free functions that need `kafka.Kafka`, like everything else.

## Topics

<!-- from: examples/docs/consuming.blood#topics -->
```blood
priv fn set_up() -> Vec<str> needs { kafka.Kafka } fails { kafka.ClientError } {
    let compacted: Vec<kafka.protocol.TopicConfig> = [kafka.protocol.TopicConfig { name: "cleanup.policy", value: .Some("compact") }]
    let topics: Vec<kafka.NewTopic> = [
        kafka.NewTopic { name: "orders", partitions: .Count(6), replication: .Factor(3) },
        kafka.NewTopic { name: "customers", configs: compacted },     // the broker's default partitions and replicas
    ]
    kafka.create_topics(topics, std.time.seconds(30), .Validate)?    // checks everything, creates nothing
    kafka.create_topics(topics, std.time.seconds(30), .CreateIfMissing)?
    let names: Vec<str> = []
    for t in kafka.list_topics()? {                                  // sorted by name, internal topics left out
        names.push("${t.name}: ${t.partitions.len()} partitions")
    }
    kafka.delete_topics(["customers"], std.time.seconds(30))?
    names
}
```

| Call | Java |
|---|---|
| `create_topics(topics, timeout, mode)` | `Admin.createTopics`; `timeout` is `CreateTopicsOptions.timeoutMs` |
| `delete_topics(names, timeout)` | `Admin.deleteTopics` |
| `list_topics()` | `Admin.listTopics` followed by `describeTopics` |

A `NewTopic` has a `name`, `partitions` (`.Count(n)` or `.BrokerDefault`, the broker's `num.partitions`),
`replication` (`.Factor(n)` or `.BrokerDefault`, its `default.replication.factor`; both defaults need Kafka 2.4 or
newer) and `configs`, topic configs such as `cleanup.policy` or `retention.ms`. Partition counts and replication
factors are refined types: `.Count(0)` doesn't compile. The `CreateMode` says what happens to each topic:

| `CreateMode` | What happens |
|---|---|
| `Create` (the default) | Create it; one that exists already fails with `TOPIC_ALREADY_EXISTS` |
| `CreateIfMissing` | Create it unless it exists already, which counts as success |
| `Validate` | Create nothing: the controller validates names, partitions, replication factors and configs, and answers as if it had created them (Java's `validateOnly`). An existing topic is an error |

`create_topics` and `delete_topics` fail with the first topic's error. They go to the controller, and look it up again
when it moved. `list_topics()` loads metadata for every topic in the cluster (a Metadata request without a topic list,
which `Kafka.refresh_metadata` never sends) and returns them sorted by name with their partitions and leaders, leaving
out `__consumer_offsets` and `__transaction_state`, as Java's `Admin.listTopics` does. Its answer also fills the
metadata cache.

## Offsets, times and lag

Three queries answer without consuming, each for a list of partitions and in the order asked, and one compares a
group's commits with them:

<!-- from: examples/docs/consuming.blood#report -->
```blood
priv fn report(group_id: str) -> Vec<str> needs { kafka.Kafka } fails { kafka.ClientError } {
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
| `committed_offset(group_id, topic, partition)` | `Consumer.committed`: -1 if the group committed nothing there |

They ask each leader once, and ask again after a metadata refresh when a leader moved, up to `ClientConfig.retries`
times. Offsets an open transaction committed don't count until it commits.

Not here yet: topic and broker configs, ACLs, adding partitions, describing or deleting consumer groups, and
reassignments.
