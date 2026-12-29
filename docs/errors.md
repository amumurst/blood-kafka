# Errors and troubleshooting

Failures are closed enums, so a caller can match on the kind instead of parsing a message, and every one has a
`show()` sentence. The client fails with `kafka.ClientError`; `Producer.send` with `kafka.SendError`, whose `cause`
is a `ClientError`; the registry with `kafka.avro.RegistryError`; Avro with `avro.Error`. A record that doesn't decode
isn't a failure: it's an `Undecodable` value (see [Typed topics](topics.md)).

<!-- from: examples/docs/errors.blood#match -->
```blood
/// What to tell an operator about a failure.
priv fn advice(e: kafka.ClientError) -> str {
    match e {
        .Broker { error: .TopicAuthorizationFailed, .. } => "grant this principal access to the topic"
        .Broker { error, .. } if error.reaction() == .Retry => "the cluster is busy: ${e.show()}"
        .Connection { error: .Tls { reason } } => "TLS: $reason (check the CA and the host name)"
        .Auth { reason } => "SASL: $reason (check the mechanism and the credentials)"
        .TokenRejected { status, .. } => "OAUTHBEARER: the token is refused as $status (check the TokenSource)"
        .Unsupported { error } => error.show()                     // names the API and both version ranges
        _ => e.show()
    }
}
```

## `ClientError`

| Variant | Cause | Fix |
|---|---|---|
| `Connection { error }` | The socket, DNS, TLS or framing failed; see `ConnectionError` below. Retriable: the client retries with backoff and a metadata refresh first | Check the address, the network and the listener's security protocol |
| `Broker { context, error, message }` | A broker answered with an error code: `error` is a `kafka.protocol.ErrorCode` variant, `context` what the client was doing, `message` the broker's text if it sent one | See the reaction classes below; match the variant (`.Broker { error: .TopicAuthorizationFailed, .. }`) |
| `Decode { context, error }` | A broker's response didn't decode (`kafka.wire.Error`: truncated, a bad varint, a negative length, a missing partition) | A broker bug or a proxy in the way; report it with the context |
| `Records { error }` | A fetched record batch is corrupt (CRC, lengths, compression) | Fetching again returns the same bytes; the data or a broker is broken |
| `Config { error }` | A setting that can't work: a bootstrap list that doesn't parse, contradicting timeouts, an empty id. `error.reason` says which | Fix the setting the sentence names |
| `UnknownTopic { topic }` | The cluster doesn't list the topic yet. Retriable: a producer waits up to `max_block` for it | Create it (`create_topics`), or check the name |
| `Unsupported { error }` | The broker and the client have no version of an API in common, or none new enough for a feature | Kafka 2.1 or newer is required; some features need newer (below) |
| `Auth { reason }` | SASL failed: the broker refused the mechanism or the credentials, the SCRAM server signature didn't check out, or the OAUTHBEARER `TokenSource` had no usable token | Check the mechanism, the user and the password |
| `TokenRejected { status, scope, openid_configuration }` | SASL/OAUTHBEARER: the broker refused the token, with the fields of its JSON error (RFC 7628): `status` such as `invalid_token` (expired, malformed, wrong signature) or `insufficient_scope`, the `scope` it requires, and where the provider's `openid-configuration` is | Check what the `TokenSource` hands out: its expiry, audience and scope |
| `RecordTooLarge { size, limit }` | A record is bigger than `max_request_size` as a batch of one, so it is never sent | Raise `ProducerConfig.max_request_size` (and the broker's `message.max.bytes`), or send smaller records |
| `NoOffset { partitions }` | A group consumer with `ConsumerConfig.reset: .Fail` owns `partitions`, and the group has no committed offset for them (Java's `NoOffsetForPartitionException`). Every poll fails with it until they have a position | Give each one with `GroupConsumer.seek` or `seek_to`, or pick `.Earliest` or `.Latest` |

`ClientError.is_retriable()` says whether retrying (after a metadata refresh) may succeed: connection failures,
retriable broker codes and unknown topics are; the rest aren't.

### `ConnectionError`

| Variant | Cause |
|---|---|
| `Resolve { host, reason }` | The host name didn't resolve |
| `Io { op, kind }` | The operating system refused a socket operation; `kind` says how (connection refused, reset, ...) |
| `Closed` | The broker closed the connection. Often a security mismatch: a plaintext client on a TLS or SASL listener. The sentence says so |
| `Protocol { reason }` | The broker sent something the client can't parse, such as a frame larger than 100 MiB |
| `TimedOut { op }` | No answer before the deadline: `connect_timeout` for connecting and the TLS handshake, `request_timeout` for a response |
| `Tls { reason }` | The TLS handshake or a TLS record failed |

## Broker error codes and what the client does

Every error code of Kafka 3.9, and `INVALID_REGULAR_EXPRESSION` (128, Kafka 4.0), is a variant of
`kafka.protocol.ErrorCode` (`Unknown { code }` for a newer one), and
`ErrorCode.reaction()` puts each one in exactly one class. The match has no wildcard, so a code added without a class
doesn't compile. The classes follow the Java client's exceptions:

| Reaction | What the client does | Examples |
|---|---|---|
| `Retry` | sends the request again after a backoff | `REQUEST_TIMED_OUT`, `COORDINATOR_LOAD_IN_PROGRESS`, `NOT_ENOUGH_REPLICAS`, `CONCURRENT_TRANSACTIONS` |
| `RefreshMetadata` | reloads metadata (leaders, topics, controller), then retries | `NOT_LEADER_OR_FOLLOWER`, `UNKNOWN_TOPIC_OR_PARTITION`, `NOT_CONTROLLER` |
| `RefreshCoordinator` | looks up the group or transaction coordinator again, then retries | `NOT_COORDINATOR`, `COORDINATOR_NOT_AVAILABLE` |
| `Rejoin` | the group member rejoins; a commit is refused with `.Rebalancing` | `REBALANCE_IN_PROGRESS`, `ILLEGAL_GENERATION`, `UNKNOWN_MEMBER_ID`, `FENCED_MEMBER_EPOCH` |
| `Fence` | the transactional producer is fenced for good | `PRODUCER_FENCED`, `INVALID_PRODUCER_EPOCH` |
| `Abort` | the transaction must be aborted; the producer goes on | `TRANSACTION_ABORTABLE`, `OUT_OF_ORDER_SEQUENCE_NUMBER` |
| `Fail` | the error goes to the caller | authorization errors, `FENCED_INSTANCE_ID`, `UNRELEASED_INSTANCE_ID`, `INVALID_REGULAR_EXPRESSION`, `MESSAGE_TOO_LARGE`, unknown codes |

Retries stop after `ClientConfig.retries`, except for producing, which retries until `delivery_timeout` (see
[Producing](producing.md)). A few requests handle a code their own way first: a fetch resets an `OFFSET_OUT_OF_RANGE`
position (per `OffsetReset`) and fails on `CORRUPT_MESSAGE` (fetching again returns the same bytes), an idempotent
produce takes `DUPLICATE_SEQUENCE_NUMBER` as already written, a produce splits a batch refused with
`MESSAGE_TOO_LARGE` or `RECORD_LIST_TOO_LARGE`, a join retries `MEMBER_ID_REQUIRED` with the id it was given, a
consumer-protocol commit refused with `STALE_MEMBER_EPOCH` is retried after a heartbeat, and
`create_topics(.., .CreateIfMissing)` accepts `TOPIC_ALREADY_EXISTS`.

## "No common version"

Each connection starts with ApiVersions, then uses the newest version of each API both sides speak. If there's no
common version of Metadata, Produce, Fetch or ListOffsets, connecting fails; for any other API, the call that first
needs it fails, before anything is sent. The error names the API and both ranges:

```
no common version of Fetch: this client speaks Fetch versions 10 to 12, the broker offers 4 to 9 (Kafka 2.1 or newer is required)
```

Some features need a newer version than the minimum, and say so:

```
static membership (a group instance id) needs JoinGroup versions 5 to 6, but the broker offers 0 to 4
```

| Feature | Needs |
|---|---|
| Static membership (`GroupMembership.Static`) | Kafka 2.3 |
| `Partitions.BrokerDefault`, `Replication.BrokerDefault` in `create_topics` | Kafka 2.4 |
| Rack-aware fetching (`ConsumerConfig.rack`) | Kafka 2.4 (without it, the leader serves) |

Before Kafka 2.5, a zombie group member's transactional commit is fenced by the transaction alone, and a producer that
has to recover starts again with a new producer id. The version ranges are in [Architecture](architecture.md#protocol-versions).

## TLS

`ConnectionError.Tls { reason }` says what the handshake refused: a certificate that doesn't chain to the trust roots,
names another host, or has expired; or a broker that doesn't speak TLS 1.3. Check:
- the CA: `kafka.trust_from_pem` with the cluster's CA certificate (`<prefix>_SSL_CA_LOCATION` with `from_env`), or
  `kafka.system_trust()` for a publicly signed certificate. A PEM file with no usable CA fails earlier, with
  `ConfigError` (`the PEM bundle holds no usable CA certificate`);
- the host: connect with the name the certificate carries, not an IP address it doesn't list;
- the listener: TLS 1.2-only brokers and listeners that require a client certificate (mutual TLS) aren't supported.

A plaintext client on a TLS listener sees `ConnectionError.Closed` or `TimedOut`, not a TLS error.

## SASL

`ClientError.Auth { reason }`:
- `broker refused SASL/<mechanism>; it offers ...`: pick a mechanism the listener has enabled.
- The broker's message, or the error name, for wrong credentials (`SASL_AUTHENTICATION_FAILED`).
- A SCRAM server signature that doesn't check out: the broker doesn't know the password either, or something is in
  between.

OAUTHBEARER:
- `ClientError.TokenRejected { status, .. }`: the broker's validator refused the token. `invalid_token` is often an
  expired one: a `TokenSource` that caches must renew before the expiry, not at it.
- `ClientError.Auth` with `the TokenSource has no token: ...`: the token source failed (the identity provider didn't
  answer); the reason is the `TokenError`'s.
- With `TokenSource.Oidc`, that reason is a `kafka.OidcError`'s sentence. `OidcConfig.fetch_token()` fails with the
  `OidcError` itself:

| `OidcError` | Cause | Fix |
|---|---|---|
| `Unreachable { reason }` | DNS, connecting, TLS or a timeout failed, or the endpoint answered 5xx without an OAuth error | Retry; check the URL, and the certificate against `std.sys.TlsRoots` |
| `Refused { status, error, description }` | The endpoint's OAuth error (RFC 6749 §5.2): `invalid_client` (unknown client or wrong secret), `invalid_scope`, `unauthorized_client` (the client may not use this grant), `invalid_request` | Check the client id and secret, the scope, and `auth` (`SecretBasic` or `SecretPost`, whichever the provider expects) |
| `Status { status, body }` | Another status without an OAuth error, such as 404 for a wrong path; `body` is its first 200 bytes | Check the token endpoint URL (the provider's `openid-configuration` names it) |
| `Malformed { reason }` | A 2xx answer without a usable token: not JSON, no `access_token`, a `token_type` other than `Bearer`, no `expires_in` and no JWT `exp`, or already expired | Check that the URL is the token endpoint, not the authorization endpoint or a login page |
| `Config { reason }` | A URL whose scheme doesn't match its `TokenEndpoint` variant (`http://` needs `InsecurePlainHttp`), with `user:password@` in it, or an empty client id | Fix the configuration |

- `ClientError.Config` naming `kafka.Network.Tokens`: the `provide` has no `Network.Tokens`, so no token reaches the
  connection.
- A broker that limits session lifetimes (`connections.max.reauth.ms`) closes a connection whose session ended; the
  client re-authenticates before that (KIP-368). One that sat idle past the end may be closed when next used; the
  request is retried on a new connection.

A SASL client on a plaintext listener, or the other way round, usually sees the connection closed: check
`security.protocol` (`tls` and `sasl` together are `SASL_SSL`).

## Registry errors versus `Undecodable`

With `kafka.avro`, a failure is the registry's or the record's, and the two go different ways:

| | What | Do |
|---|---|---|
| `RegistryError.Unreachable { reason }` | The registry couldn't be reached or answered with a server error | Retry; don't park the record: release the lease |
| `RegistryError.Rejected { status, code, message }` | An incompatible (409) or invalid (422) schema, at `kafka.avro.writer` | Fix the schema or the subject's compatibility setting; it fails at startup, not mid-stream |
| `RegistryError.NotFound { what }` | No such id, subject, version, or schema under a subject (`LookUp` mode) | Register the schema, or use `Register` mode |
| `RegistryError.Unusable { reason }` | The latest version can't read what the type writes (`Latest` mode), a record-named subject for a schema that isn't a record, or references in a circle | Fix the schema or the naming |
| `Undecodable` with `NotFramed`, `ShortFrame`, `Unregistered`, `Schema` | The record isn't registry-framed, names an id the registry doesn't have, or doesn't read as the type | Park it in a dead-letter topic and go on |

## Records that don't decode

`kafka.format.Error` says why a key or value isn't the type expected: `Width` (a number of the wrong length),
`NotUtf8`, `Json { expected, at }`, and for schema formats `ShortFrame`, `NotFramed`, `Unregistered`, `Refused`,
`Schema`. `show()` gives the sentence `dead_letter` puts in the `error.reason` header (`an i32 is 4 bytes, not 6`).
