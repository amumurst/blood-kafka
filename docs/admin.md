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

## Topic and broker configs

<!-- from: examples/docs/admin.blood#configs -->
```blood
/// Reads the retention of `orders`, then makes it compacted with one day of retention, and puts
/// `retention.ms` back to the brokers' default.
priv fn tune_orders() -> str needs { kafka.Kafka } fails { kafka.ClientError } {
    let orders = kafka.ConfigResource.Topic { name: "orders" }
    let described = kafka.describe_configs([orders.clone()], kafka.DescribeConfigsOptions { synonyms: true })?
    let before = match described[0].get("retention.ms") {
        .Some(e) => match e.config() {
            .Some(kafka.Config.RetentionTime(.For(d))) => "${d.ns / 1_000_000_000} s, from ${e.source}"
            .Some(_) | .None => "forever"
        }
        .None => "unknown"
    }
    let changes: Vec<kafka.ConfigChange> = [
        .Set(kafka.Config.RetentionTime(.For(std.time.seconds(86_400)))),
        .Append(kafka.Config.CleanupPolicy(.Compact)),                  // delete becomes compact,delete
        .Set(kafka.Config.Other { name: "min.cleanable.dirty.ratio", value: "0.3" }),   // any config by name
    ]
    kafka.alter_configs([kafka.ConfigChanges { resource: orders.clone(), changes: changes.clone() }], .Validate)?    // checks only
    kafka.alter_configs([kafka.ConfigChanges { resource: orders.clone(), changes }])?
    let back: Vec<kafka.ConfigChange> = [.Reset { name: "retention.ms" }]
    kafka.alter_configs([kafka.ConfigChanges { resource: orders, changes: back }])?
    before
}
```

| Call | Java |
|---|---|
| `describe_configs(resources, options)` | `Admin.describeConfigs`; `DescribeConfigsOptions { synonyms, documentation }` |
| `alter_configs(changes, mode)` | `Admin.incrementalAlterConfigs`; `.Validate` is `validateOnly` |

A `ConfigResource` is `.Topic { name }`, `.Broker { id }` (one broker's own settings, asked of that broker) or
`.AllBrokers` (the cluster-wide dynamic defaults, Java's broker resource with an empty name). Each `ConfigEntry` has
the value as text, its `source` (`DynamicTopic`, `DynamicBroker`, `DynamicDefaultBroker`, `StaticBroker`, `Default`,
...), `read_only`, `sensitive` (the value of a password is never sent: `.None`), the type the broker reports and,
when asked for, its synonyms (the same setting at each level below, the one that applies first) and documentation.

`entry.config()` reads a value back typed, and `alter_configs` takes typed values:

| `Config` | Kafka name | Value |
|---|---|---|
| `CleanupPolicy` | `cleanup.policy` | `.Delete`, `.Compact`, `.CompactAndDelete` |
| `Compression` | `compression.type` | `.Producer`, `.Uncompressed`, `.Gzip`, `.Snappy`, `.Lz4`, `.Zstd` |
| `RetentionTime` | `retention.ms` | `.Forever` or `.For(Duration)` |
| `RetentionSize` | `retention.bytes` | `.Unlimited` or `.Bytes(LogBytes)` |
| `SegmentSize`, `MaxMessageSize` | `segment.bytes`, `max.message.bytes` | `ByteCount` |
| `SegmentTime`, `DeleteRetention`, `MinCompactionLag` | `segment.ms`, `delete.retention.ms`, `min.compaction.lag.ms` | `Duration` |
| `MinInsyncReplicas` | `min.insync.replicas` | `ReplicaCount` |
| `MessageTimestampType` | `message.timestamp.type` | `.CreateTime`, `.LogAppendTime` |
| `UncleanLeaderElection` | `unclean.leader.election.enable` | `bool` |
| `Other { name, value }` | any other config, broker configs too | Kafka's text |

Sizes and counts are refined types, so `MaxMessageSize(0)` doesn't compile; a value read back that doesn't fit its type
(such as `retention.ms` of `-2`) comes back as `Other`. A `ConfigChange` is `.Set(config)`, `.Reset { name }` (the next
level's value applies again), or `.Append(config)` / `.Subtract(config)` for list configs such as `cleanup.policy`
(topics only). Each resource's changes go in one request and are made together or not at all; `alter_configs` fails
with the first resource's error, such as `INVALID_CONFIG` (Kafka 2.x says `INVALID_REQUEST` for a bad value). It needs Kafka 2.3 or newer; on an older broker it fails
with `Unsupported`, naming the feature. `NewTopic.configs` still takes Kafka names and text.

## Adding partitions

<!-- from: examples/docs/admin.blood#partitions -->
```blood
priv fn grow_orders() needs { kafka.Kafka } fails { kafka.ClientError } {
    kafka.create_partitions([kafka.NewPartitions { topic: "orders", total: 12 }], std.time.seconds(30))?
}
```

`create_partitions(topics, timeout, mode)` is Java's `Admin.createPartitions`: `total` is the count afterwards (Java's
`NewPartitions.increaseTo`), a `PartitionCount`, and the controller places the new partitions. A count that doesn't grow
is `INVALID_PARTITIONS`. It goes to the controller like `create_topics`, and the metadata cache forgets the topics, so
the next send sees the new partitions. Records with keys may map to other partitions afterwards.

## Consumer groups

<!-- from: examples/docs/admin.blood#groups -->
```blood
/// Rewinds a stopped group to the start of `orders` and lists who else reads it.
priv fn rewind(group_id: str) -> Vec<str> needs { kafka.Kafka } fails { kafka.ClientError } {
    let parts: Vec<kafka.TopicPartition> = [kafka.TopicPartition { topic: "orders", partition: 0 }]
    let g = kafka.describe_groups([group_id.clone()])?[0]
    if g.is_active() {
        return ["$group_id has ${g.members.len()} members; stop them first"]
    }
    let moved = kafka.reset_group_offsets(group_id, parts, .Earliest)?      // or .Latest, .Time(t), .Offset(n)
    let lines: Vec<str> = ["$group_id rewound to ${moved[0].offset}"]
    let stable: Vec<kafka.GroupState> = [.Stable]
    let ids: Vec<str> = [l.group_id.clone() for l in kafka.list_groups(stable)?]
    for other in kafka.describe_groups(ids)? {
        for m in other.members {
            let reads = match m.assignment {
                .Consumer { partitions, .. } => partitions.any { p => p.topic == "orders" }
                .Raw { .. } => false                                       // not a consumer group
            }
            if reads { lines.push("${other.group_id}: ${m.client_id} on ${m.client_host}") }
        }
    }
    lines
}
```

| Call | Java |
|---|---|
| `list_groups(states)` | `Admin.listConsumerGroups`, with `inStates`; every broker is asked |
| `describe_groups(group_ids)` | `Admin.describeConsumerGroups`, for groups of either protocol |
| `describe_consumer_group(group_id)` | `Admin.describeConsumerGroups` of a consumer-protocol group, with its epochs and target assignment (Kafka 4.0, KIP-848) |
| `delete_groups(group_ids)` | `Admin.deleteConsumerGroups` |
| `delete_group_offsets(group_id, partitions)` | `Admin.deleteConsumerGroupOffsets` (Kafka 2.4 or newer) |
| `alter_group_offsets(group_id, offsets)` | `Admin.alterConsumerGroupOffsets` |
| `reset_group_offsets(group_id, partitions, to)` | `kafka-consumer-groups.sh --reset-offsets --execute` |

A `GroupDescription` has the `state` (a `GroupState`: `Stable`, `PreparingRebalance`, `CompletingRebalance`, `Empty`,
`Dead`, ..., `Unknown` for one this client doesn't know), the protocol type and assignor, the coordinator and the
members. A member of a `consumer` group has its subscription and partitions decoded (`MemberPartitions.Consumer`);
other protocols keep the coordinator's bytes (`.Raw`). A group nobody knows is described as `Dead`, as Java does.
Filtering `list_groups` by state needs Kafka 2.6 or newer; without a filter, an older broker's listings have no state.

Groups of both protocols (`GroupProtocol.Classic` and `.Consumer`) are listed, with protocol type `consumer`.
`describe_groups` describes both too: Kafka answers DescribeGroups as if a consumer-protocol group didn't exist, so
for such an answer it asks ConsumerGroupDescribe as well, as Java's admin client does; `group_type` says which kind it
found (`.Classic` or `.Consumer`), and the `protocol` of a consumer-protocol group is its server assignor.
`describe_consumer_group` gives the consumer protocol's own view, ConsumerGroupDescribe as is: the group epoch and
assignment epoch, and each member's epoch, rack, subscription (topics or a regular expression), and its current and
target partitions; it refuses a classic group with `GROUP_ID_NOT_FOUND`.

`ResetTo` is `.Earliest`, `.Latest`, `.Time(t)` (the first offset at or after `t`, or the end) or `.Offset(n)` (moved into
the log when outside it). Changing a group's offsets while it has members would race with their commits, so
`alter_group_offsets` and `reset_group_offsets` refuse an active group with `NON_EMPTY_GROUP` before committing
anything, as `kafka-consumer-groups.sh` does, and the coordinator refuses one that gained a member meanwhile. The
coordinator also refuses to delete a group with members, or the offsets of a topic its members subscribe to. Group
calls go to the group's coordinator, found again when it moved.

## ACLs

<!-- from: examples/docs/admin.blood#acls -->
```blood
/// Lets the `billing` service read `orders` and every topic starting with `billing.`, then lists what
/// applies to `orders`.
priv fn grant_billing() -> u64 needs { kafka.Kafka } fails { kafka.ClientError } {
    let billing = kafka.Principal { name: "billing" }                     // User:billing
    let grants: Vec<kafka.AclBinding> = [
        kafka.AclBinding { resource: kafka.ResourcePattern { kind: .Topic, name: "orders" }, principal: billing.clone(), operation: .Read },
        kafka.AclBinding { resource: kafka.ResourcePattern { kind: .Topic, name: "billing.", pattern: .Prefixed }, principal: billing.clone(), operation: .All },
        kafka.AclBinding { resource: kafka.ResourcePattern { kind: .Group, name: "billing" }, principal: billing.clone(), operation: .Read },
    ]
    kafka.create_acls(grants)?
    // Literal, wildcard and prefixed ACLs that apply to the topic `orders`.
    let on_orders = kafka.describe_acls(kafka.AclFilter { kind: .Only(.Topic), name: .Some("orders"), pattern: .Match })?
    let _ = kafka.delete_acls([kafka.AclFilter { principal: .Some(billing), kind: .Only(.Group) }])?
    on_orders.len()
}
```

| Call | Java |
|---|---|
| `describe_acls(filter)` | `Admin.describeAcls` |
| `create_acls(acls)` | `Admin.createAcls`; an ACL that exists already stays as it is |
| `delete_acls(filters)` | `Admin.deleteAcls`; returns the ACLs deleted |

An `AclBinding` is a `ResourcePattern` (`ResourceType`: `Topic`, `Group`, `Cluster`, `TransactionalId`,
`DelegationToken`, `User`; a name; `PatternType` `.Literal` or `.Prefixed`), a `Principal` (`kind`, `User` unless
given, and `name`), a `host` (`*` unless given), an `AclOperation` and an `AclPermission` (`.Allow` unless given).
The wire's `ANY` and `UNKNOWN` codes can't be written in a binding. They belong to filters: every `AclFilter` field
left out matches anything, and `pattern: .Match` matches the literal, wildcard and prefixed ACLs that apply to a
resource name. `binding.filter()` matches exactly that ACL.

The cluster needs an authorizer (`authorizer.class.name`); without one every call fails with `SECURITY_DISABLED`.
Kafka refuses an empty resource name, or a cluster ACL not named `kafka-cluster`, with `INVALID_REQUEST`. A broker
learns of ACLs from the controller, so one created may take a moment to be described.

Not here yet: partition reassignments, leader elections, quotas, and SCRAM users.
