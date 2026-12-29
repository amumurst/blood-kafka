# Coming from the Java client

Every setting here is a typed field whose doc comment names its Java property. Durations are `std.time.Duration`, so
`request.timeout.ms=30000` is `request_timeout: std.time.seconds(30)`. Counts that must be positive are refined types,
and choices are enums.

## Client (`ClientConfig`)

| Java | Here | Notes |
|---|---|---|
| `bootstrap.servers` | `bootstrap` | `host:port[,host:port...]`, parsed when `Kafka.Live` starts |
| `client.id` | `client_id` | default `blood-kafka` |
| `socket.connection.setup.timeout.ms` | `connect_timeout` | 10 s; covers the TCP connect and the TLS handshake |
| `request.timeout.ms` | `request_timeout` | 30 s |
| `retries` | `retries` | 5; producing doesn't count retries, it retries until `delivery_timeout` |
| `retry.backoff.ms`, `retry.backoff.max.ms` | `retry_backoff`, `retry_backoff_max` | 100 ms, 1 s |
| `reconnect.backoff.ms`, `reconnect.backoff.max.ms` | `reconnect_backoff`, `reconnect_backoff_max` | 50 ms, 1 s |
| `metadata.max.age.ms` | `metadata_max_age` | 5 min |
| `security.protocol` | `tls` and `sasl` | `SSL` is `tls: .Some(..)`, `SASL_PLAINTEXT` is `sasl: .Some(..)`, `SASL_SSL` is both |
| `ssl.truststore.*` | `tls: .Some(kafka.TlsConfig { roots })` | `kafka.trust_from_pem(pem)` or `kafka.system_trust()` |
| `sasl.mechanism`, `sasl.jaas.config` | `sasl: .Some(.Plain { username, password })` or `.Scram { mechanism: .Sha256 / .Sha512, username, password }` | passwords are `std.Redacted<str>` |
| `sasl.mechanism=OAUTHBEARER`, `sasl.login.callback.handler.class` | `sasl: .Some(.OAuthBearer { extensions })` with a `kafka.TokenSource` layer and `kafka.Network.Tokens` | `TokenSource.Static(token)` for a fixed token, `TokenSource.Oidc(config)` for an OIDC token endpoint, your own layer for anything else |
| `sasl.oauthbearer.token.endpoint.url` with `OAuthBearerLoginCallbackHandler` | `kafka.TokenSource.Oidc(kafka.OidcConfig { token_endpoint: .Https { url }, .. })` | needs an `http.Client` layer; see [Connecting](connecting.md#sasloauthbearer) |
| `clientId`, `clientSecret` in `sasl.jaas.config` (`sasl.oauthbearer.client.credentials.client.id`, `.client.secret` in 4.1) | `OidcConfig { client_id, client_secret }` | the secret is `std.Redacted<str>`; sent as HTTP Basic (`auth: .SecretBasic`, Java's way) or in the form (`.SecretPost`) |
| `scope` in `sasl.jaas.config` (`sasl.oauthbearer.scope` in librdkafka) | `OidcConfig { scope: .Some("a b") }` | space-separated; none by default |
| `sasl.login.connect.timeout.ms`, `sasl.login.read.timeout.ms` | `OidcConfig { connect_timeout, read_timeout }` | 10 s each |
| `sasl.login.refresh.window.factor`, `sasl.login.refresh.buffer.seconds` | fixed 80%, `OidcConfig { refresh_buffer }` | renewed at 80% of the lifetime, at the latest `refresh_buffer` (300 s) before expiry, not before half |
| SASL extensions (`OAuthBearerExtensionsValidatorCallback`, `SaslExtensionsCallback`) | `OAuthBearer { extensions: [kafka.SaslExtension { key, value }] }` | checked when `Kafka.Live` starts |
| re-authentication (`connections.max.reauth.ms` on the broker) | automatic | at 85% of the session the broker gives; `Event.Reauthenticated` |
| environment variables | `ClientConfig.from_env(prefix)` | see [Connecting](connecting.md#configuration) |

## Producer (`ProducerConfig`)

| Java | Here | Notes |
|---|---|---|
| `acks`, `enable.idempotence` | `delivery` | `.FireAndForget` (0), `.Leader` (1), `.AllReplicas` (all), `.Idempotent` (all + idempotence, the default) |
| `compression.type` | `compression` | `.None`, `.Gzip`, `.Snappy`, `.Lz4`, `.Zstd` |
| `delivery.timeout.ms` | `delivery_timeout` | 120 s |
| `max.block.ms` | `max_block` | 60 s; only the wait for a topic's metadata |
| `request.timeout.ms` (for Produce) | `ack_timeout` | 25 s; must be shorter than `ClientConfig.request_timeout` |
| `batch.size` | `batch_size` | 16 KiB, measured before compression |
| `max.request.size` | `max_request_size` | 1 MiB |
| `partitioner.class` | `ProducerRecord.partition` | the default is Java's: murmur2 of the key, round-robin without one |

## Consumer (`ConsumerConfig`, `GroupConfig`)

| Java | Here | Notes |
|---|---|---|
| `group.id` | `GroupConfig.group_id` | must not be empty |
| `subscribe(topics)` | `GroupConfig.topics` | fixed for the consumer's life |
| `subscribe(Pattern)` | `ClassicProtocol.pattern: .Some(TopicPattern...)` | prefixes, globs, `AnyOf` and `Except` instead of a regular expression; matched again every `metadata_max_age` |
| `partition.assignment.strategy` | `ClassicProtocol.rebalancing` | `.Eager { assignors: [.Range] }` (default), `.RoundRobin`, `.Sticky`, `.CooperativeSticky`; `.Cooperative` for KIP-429 |
| `assign(partitions)` | `Consumer.assign(topic, partitions, start)` | |
| `group.instance.id` | `GroupConfig.membership: .Static { instance_id }` | Kafka 2.3 or newer |
| `session.timeout.ms` | `ClassicProtocol.session_timeout` | 45 s; the broker's with the consumer protocol |
| `heartbeat.interval.ms` | `ClassicProtocol.heartbeat_interval` | 3 s; must be shorter than `session_timeout`; the broker's with the consumer protocol |
| `max.poll.interval.ms` | `GroupConfig.rebalance_timeout` | 300 s; the rebalance timeout of both protocols |
| `max.poll.records` | `GroupConfig.max_poll_records` | 500 |
| `fetch.max.wait.ms` | `ConsumerConfig.max_wait` | 500 ms |
| `fetch.min.bytes`, `fetch.max.bytes` | `ConsumerConfig.min_bytes`, `max_bytes` | 1 byte, 50 MiB |
| `max.partition.fetch.bytes` | `ConsumerConfig.partition_max_bytes` | 1 MiB |
| `isolation.level` | `ConsumerConfig.isolation` | `.ReadUncommitted` (default), `.ReadCommitted` |
| `auto.offset.reset` | `ConsumerConfig.reset` | `.Earliest` (the default here; Java's is `latest`), `.Latest`, `.Fail` (`none`: `ClientError.NoOffset` for `NoOffsetForPartitionException`) |
| `client.rack` | `ConsumerConfig.rack` | |
| `seekToBeginning`, `seekToEnd`, `seek`, `offsetsForTimes` + `seek` | `StartFrom.Earliest`, `.Latest`, `.Offset { offset }`, `.Timestamp { at }` | with `assign` or `seek_to` |
| `commitSync(offsets)` | `g.commit(lease.done())` | only processed records can be committed |
| `ConsumerRebalanceListener` | `lease.rebalance` | a value on the poll that rejoined: `revoked` and `assigned` are what changed (`onPartitionsRevoked`, `onPartitionsAssigned`), `lost` is `onPartitionsLost` |
| `group.protocol=classic`, `group.protocol=consumer` (KIP-848) | `GroupConfig.protocol: .Classic(ClassicProtocol { .. })` (default), `.Consumer(ConsumerProtocol { .. })` | the consumer protocol needs Kafka 4.0 or newer; each variant holds only the settings that apply to it |
| `group.remote.assignor` | `ConsumerProtocol.assignor` | `.BrokerDefault`, `.Uniform`, `.Range`, `.Named { name }` |
| `subscribe(SubscriptionPattern)` | `ConsumerProtocol.regex: .Some(TopicRegex.new(re2)?)` | with `GroupConfig.topics` empty; the broker evaluates it |
| `Admin.describeConsumerGroups` (a group of consumer-protocol members) | `kafka.describe_consumer_group(group_id)` | ConsumerGroupDescribe; `describe_groups` reports such a group as `Dead` |

## Transactions (`TxnConfig`)

| Java | Here | Notes |
|---|---|---|
| `transactional.id` | `transactional_id` | must not be empty |
| `transaction.timeout.ms` | `transaction_timeout` | 60 s |
| `initTransactions()` | `TransactionalProducer.init(config)` | |
| `beginTransaction`, `commitTransaction`, `abortTransaction` | `p.transaction { .. }`, or `p.open()` and `t.commit()` / `t.abort()` | |
| `sendOffsetsToTransaction(offsets, groupMetadata)` | `p.transaction_with(mut g, done) { .. }` or `t.commit_with(mut g, done)` | |
| `ProducerFencedException` | `TxnOutcome.Fenced`, `Ended.Fenced` | a value, not an exception |

## Admin, serializers, registry

| Java | Here |
|---|---|
| `Admin.createTopics`, `validateOnly` | `kafka.create_topics(topics, timeout, .Create / .CreateIfMissing / .Validate)` |
| `Admin.deleteTopics` | `kafka.delete_topics(names, timeout)` |
| `Admin.listTopics` + `describeTopics` | `kafka.list_topics()` |
| `Consumer.beginningOffsets`, `endOffsets`, `offsetsForTimes`, `committed` | `kafka.beginning_offsets`, `end_offsets`, `offsets_for_time`, `committed_offset` |
| `kafka-consumer-groups.sh --describe` | `kafka.group_lag(group_id, topics)` |
| `Admin.describeConfigs`, `ConfigResource` | `kafka.describe_configs([.Topic { name }, .Broker { id }, .AllBrokers])` |
| `Admin.incrementalAlterConfigs`, `AlterConfigOp` | `kafka.alter_configs(changes, mode)` with `ConfigChange.Set / Reset / Append / Subtract` and typed `Config` values |
| `TopicConfig.CLEANUP_POLICY_COMPACT` and other string constants | `Config.CleanupPolicy(.Compact)`, `Config.RetentionTime(.For(duration))`, ... `Config.Other { name, value }` |
| `Admin.createPartitions`, `NewPartitions.increaseTo` | `kafka.create_partitions([NewPartitions { topic, total }], timeout)` |
| `Admin.listConsumerGroups`, `inStates` | `kafka.list_groups(states)` |
| `Admin.describeConsumerGroups` | `kafka.describe_groups(ids)`; assignments decoded in `MemberPartitions.Consumer` |
| `Admin.deleteConsumerGroups`, `deleteConsumerGroupOffsets` | `kafka.delete_groups(ids)`, `kafka.delete_group_offsets(group_id, partitions)` |
| `Admin.alterConsumerGroupOffsets`, `kafka-consumer-groups.sh --reset-offsets` | `kafka.alter_group_offsets`, `kafka.reset_group_offsets(group_id, partitions, .Earliest / .Latest / .Time(t) / .Offset(n))`; both refuse an active group |
| `Admin.describeAcls`, `createAcls`, `deleteAcls`, `AclBindingFilter` | `kafka.describe_acls(filter)`, `create_acls(bindings)`, `delete_acls(filters)` with `AclFilter` (`PatternFilter.Match` is `PatternType.MATCH`) |
| `StringSerializer`, `IntegerSerializer`, `LongSerializer`, `DoubleSerializer`, `ByteArraySerializer` | `Topic<str, ..>`, `i32`, `i64`, `f64`, `Vec<u8>` |
| `KafkaAvroSerializer`, `KafkaAvroDeserializer` | `kafka.avro.writer`, `kafka.avro.decode` with `kafka.avro.Avro<T>` |
| `auto.register.schemas`, `use.latest.version`, `normalize.schemas` | `WriterConfig.mode` (`.Register`, `.LookUp`, `.Latest`), `normalize` |
| `key.subject.name.strategy`, `value.subject.name.strategy` | `WriterConfig.key_naming`, `value_naming` |
| `basic.auth.user.info`, `bearer.auth.token` | `http.Client.DefaultHeader("Authorization", kafka.avro.basic_auth(user, password))`, `http.Client.Bearer(token)` |
| `ErrorHandlingDeserializer` + a dead-letter topic | `Undecodable.dead_letter(topic)` |
| metrics, interceptors | `kafka.Events` with `Kafka.Observed` (see [Events](events.md)) |

## No equivalent, and why

- **`linger.ms` and the record accumulator.** `send` writes the records it is given, now, and returns when the broker
  has answered, with the fate of each. There is no background thread holding records that a crash could lose, and no
  `flush()`. To batch, send more records at once; they are cut into batches of `batch_size`.
- **`enable.auto.commit` and `auto.commit.interval.ms`.** A commit stands for processed records, so it comes from a
  `Processed` the code made. `accept` plus `commit_accepted` (or `close`) batches commits instead.
- **Callbacks and futures** (`send(record, callback)`, `ConsumerRebalanceListener`). The send result and the rebalance
  are values returned to the caller.
- **`buffer.memory`, `max.in.flight.requests.per.connection`.** Nothing is buffered beyond the call. In flight, a
  partition has one batch without idempotence (Java's setting of 1, which keeps order across retries) and up to five
  with it (Java's default; see [Producing](producing.md#concurrent-requests)); requests to different brokers always
  overlap.
- **`key.serializer`, `value.serializer` as classes.** The topic's types pick the formats at compile time.
- **Client-side regular expressions in `subscribe(Pattern)`, and custom assignor classes.** A `TopicPattern` is a closed set of
  matchers, and the classic assignors are the four built-in ones (without rack awareness). The consumer group protocol
  takes a regular expression, but the broker evaluates it (`TopicRegex`).
- **`ssl.keystore.*` (client certificates), `ssl.protocol=TLSv1.2`, `sasl.mechanism=GSSAPI` (Kerberos), and OIDC
  client assertions instead of a client secret (`sasl.oauthbearer.assertion.*`, the JWT bearer grant).** Not
  supported yet; for OAUTHBEARER beyond the client credentials grant with a secret, a `TokenSource` layer of your own
  fetches tokens. `TokenSource.Oidc` doesn't validate the token it gets (`sasl.oauthbearer.expected.audience` and the
  JWKS settings): the broker does.
- **`acks=0` in a transaction.** A transactional producer's delivery is sealed: it can't be changed.
