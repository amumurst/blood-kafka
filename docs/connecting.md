# Connecting

## The `Kafka` service

The connection to a cluster is a service, `kafka.Kafka`, and `kafka.Kafka.Live(config)` is the layer that provides it.
The layer bootstraps, keeps the metadata cache and one connection per broker, and closes every connection when its
`provide` block ends, on every path. Producers, consumers and admin calls say `needs { kafka.Kafka }` and take no
connection argument:

<!-- from: examples/docs/connecting.blood#service -->
```blood
@derive(std.Json)
struct Order { id: i64, item: str }

pub fn main() fails { kafka.ClientError } {
    provide { std.sys.Host, tls.awslc.Sys, tls.awslc.Live, kafka.Network.Live, kafka.Kafka.Live(kafka.ClientConfig { bootstrap: "localhost:9092" }) } {
        publish(Order { id: 1, item: "lamp" })?
    }
}

/// Library code names the service, never a connection.
priv fn publish(order: Order) needs { kafka.Kafka } fails { kafka.ClientError } {
    let p = kafka.Producer.new(kafka.ProducerConfig {})?
    let sent = try p.send([kafka.ProducerRecord { topic: "orders", value: .Some(kafka.format.encode(kafka.format.Json { value: order.clone() })) }])
    if sent is .Err(e) { fail e.cause }
}
```

`Kafka.Live` connects when the `provide` is entered: a bootstrap list that doesn't parse fails it with
`ClientError.Config`, and one where no server answers with `ClientError.Connection`. It needs `kafka.Network`
(`Network.Live` for TCP and TLS, `Network.Memory` for tests, see [Testing](testing.md)) and `std.sys.Clock`. Every
deadline, heartbeat and backoff in the client is measured on the clock the layer was given, so code that uses the
client needs only `kafka.Kafka`, not the clock. Producers, consumers and transactions are still values with state of
their own (idempotence, group membership, the open transaction), and stay linear where that state has to be ended: a
`GroupConsumer` must leave its group, a `TransactionalProducer` must abort what it left open.

The service's public operations are `refresh_metadata(topics)`, `ensure_topics(topics)`, `topic(name)` (cached
metadata), `broker_ids()` and `client_id()`. Everything else it does is private to the package.

## Several clusters

A `provide` of another `Kafka.Live` inside the first one talks to the other cluster for the length of its block, and
the outer one again after it. That's how one program uses two clusters, here a mirror:

<!-- from: examples/docs/connecting.blood#mirror -->
```blood
priv fn mirror(move source: kafka.ClientConfig, target: kafka.ClientConfig, running: || -> bool) needs { kafka.Network, std.sys.Clock } fails { kafka.ClientError } {
    provide { kafka.Kafka.Live(source) } {
        let g = kafka.GroupConsumer.new(kafka.GroupConfig { group_id: "mirror", topics: ["orders"] })?
        defer g.close()
        while running() {
            let lease = g.poll()?
            let copies: Vec<kafka.ProducerRecord> = []
            for i in 0..lease.len() {
                let r = lease.records()[i]
                copies.push(kafka.ProducerRecord { topic: r.topic.clone(), key: r.key.clone(), value: r.value.clone(), headers: r.headers.clone() })
            }
            let done = lease.done()
            let sent = try { provide { kafka.Kafka.Live(target.clone()) } { copy_over(copies)? } }   // reconnects for each batch
            match sent {
                .Ok(_) => { let _ = g.commit(done)? }
                .Err(_) => { let _ = g.retry(done) }   // not copied: its records come back
            }
        }
    }
}

priv fn copy_over(move records: Vec<kafka.ProducerRecord>) needs { kafka.Kafka } fails { kafka.ClientError } {
    let p = kafka.Producer.new(kafka.ProducerConfig {})?
    let sent = try p.send(records)
    if sent is .Err(e) { fail e.cause }
}
```

The limits, in Blood 0.0.19:
- Only one cluster is in scope at a time. Each inner `provide` connects when entered and closes when left, so a
  mirror that switches for every batch reconnects for every batch.
- A producer, consumer or transaction belongs to the cluster it was first used with. Using one under another
  cluster's `provide` is refused by that cluster at runtime (an unknown producer id or member id).
- Two clusters in scope at once, by name, can't be written: a service can't be provided twice in one scope, and
  service operations can't be generic, so there is no `Kafka<Source>` and `Kafka<Target>`. A cluster key on every
  operation would do it, at the cost of an argument on every call; the mirror case didn't seem worth that.

## Configuration

`ClientConfig` holds what every connection shares: the bootstrap list, `client_id`, timeouts, retries and backoffs,
TLS and SASL. From [`examples/config.blood`](../examples/config.blood), first from environment variables:

<!-- from: examples/config.blood#from-env -->
```blood
/// The configuration in `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_USERNAME`
/// and the other `KAFKA_*` variables `ClientConfig.from_env` reads. Errors name the variable.
pub fn from_env() -> kafka.ClientConfig needs { std.sys.Env, std.sys.Fs, std.sys.TlsRoots } fails { kafka.ConfigError } {
    kafka.ClientConfig.from_env("KAFKA")?
}
```

`ClientConfig.from_env(prefix)` reads `<prefix>_BOOTSTRAP_SERVERS` (required), `_CLIENT_ID`, `_SECURITY_PROTOCOL`
(`PLAINTEXT`, `SSL`, `SASL_PLAINTEXT` or `SASL_SSL`), `_SASL_MECHANISM` (`PLAIN`, `SCRAM-SHA-256`,
`SCRAM-SHA-512` or `OAUTHBEARER`), `_SASL_USERNAME`, `_SASL_PASSWORD` (not for `OAUTHBEARER`),
`_SASL_OAUTHBEARER_EXTENSIONS` (`key=value[,key=value...]`), `_SSL_CA_LOCATION` (a PEM file; the system roots when unset),
`_REQUEST_TIMEOUT_MS` and `_CONNECT_TIMEOUT_MS`. Its errors name the variable that is missing or wrong. Then by hand,
with TLS against a private CA and SASL/SCRAM:

<!-- from: examples/config.blood#by-hand -->
```blood
/// SASL_SSL with SCRAM-SHA-512: TLS checked against a private CA in `ca_pem`, and tighter timeouts
/// and retries than the defaults.
priv fn scram_over_tls(bootstrap: str, user: str, password: str, ca_pem: [u8]) -> kafka.ClientConfig fails { kafka.ConfigError } {
    kafka.ClientConfig {
        bootstrap: bootstrap.clone(),                                 // bootstrap.servers
        client_id: "orders-service",                                  // client.id
        tls: .Some(kafka.TlsConfig { roots: kafka.trust_from_pem(ca_pem)? }),   // or kafka.system_trust()?
        sasl: .Some(.Scram { mechanism: .Sha512, username: user.clone(), password: std.Redacted.new(password.clone()) }),
        request_timeout: std.time.seconds(15),                        // request.timeout.ms
        retries: 3,                                                   // retries
        retry_backoff: std.time.millis(200),                          // retry.backoff.ms
    }
}
```

`tls: .Some(..)` alone is Java's `security.protocol=SSL`; with `sasl` it is `SASL_SSL`, and `sasl` alone is
`SASL_PLAINTEXT`. The broker's certificate must chain to the trust roots (`kafka.system_trust()` or
`kafka.trust_from_pem(pem)`) and name the host connected to. Only TLS 1.3 is spoken, and there is no client
certificate (mutual TLS).

The TLS code itself is a service, `tls.Tls`, which `kafka.Network.Live` needs and you provide beside it. The examples
use AWS-LC, linked statically: `tls.awslc.Sys, tls.awslc.Live`, with `Dep { name: "tls.awslc", source: .Blood,
allow_ffi: true, caps: [.Fs, .Random] }` and `Dep { name: "tls", source: .Blood, caps: [.Fs] }` in your package.
`tls.Disabled` refuses every handshake, for a program that only talks to plaintext brokers (the tests use it); a TLS
config then fails to connect with `ConnectionError.Tls` saying so.

### SASL/OAUTHBEARER

`Sasl.OAuthBearer { extensions }` authenticates with a bearer token (KIP-255, RFC 7628), sent with the SASL extensions
in `extensions` (KIP-342), such as the logical cluster a managed service asks for. The token isn't part of the
configuration: it comes from the `kafka.TokenSource` service, which the client asks for every new connection and every
re-authentication, and `kafka.Network.Tokens` hands it to the connections. `TokenSource.Static(token)` gives a fixed
token, `TokenSource.Oidc(config)` fetches one from an OAuth 2.0 / OIDC token endpoint (below), and a layer of your own
gets one any other way, here from a file a sidecar keeps fresh:

<!-- from: examples/config.blood#oauth -->
```blood
/// SASL_SSL with OAUTHBEARER, sending one SASL extension. The token isn't in the configuration: it
/// comes from a `kafka.TokenSource` for every new connection and re-authentication.
priv fn oauth_over_tls(bootstrap: str) -> kafka.ClientConfig needs { std.sys.TlsRoots } fails { kafka.ConfigError } {
    kafka.ClientConfig {
        bootstrap: bootstrap.clone(),
        tls: .Some(kafka.TlsConfig { roots: kafka.system_trust()? }),
        sasl: .Some(.OAuthBearer { extensions: [kafka.SaslExtension { key: "logicalCluster", value: "lkc-1" }] }),
    }
}

/// A token a sidecar (or the platform) writes to `path` and renews before it expires. Read again each
/// time the client asks, so a renewed token is picked up by the next connection or re-authentication.
layer kafka.TokenSource.File(move path: str): kafka.TokenSource needs { std.sys.Fs } {
    fn token() -> std.Redacted<str> fails { kafka.TokenError } {
        let bytes = try { std.sys.Fs.read(path)? } catch {
            std.sys.IoError { .. } => fail kafka.TokenError { reason: "can't read the token in $path" }
        }
        std.Redacted.new(std.text.from_utf8_lossy(std.bytes.trim_ascii(bytes)))
    }
}

/// The brokers, connected with a token from a file. `Network.Tokens` hands the `TokenSource`'s
/// tokens to the connections; `TokenSource.Static(token)` would do for a fixed one.
priv fn brokers_with_oauth(bootstrap: str) -> u64 needs { std.sys.Host, tls.Tls } fails { kafka.ClientError } {
    let config = try { oauth_over_tls(bootstrap)? } catch { e => fail kafka.ClientError.Config { error: e } }
    provide { kafka.Network.Live, kafka.TokenSource.File("/var/run/kafka/token"), kafka.Network.Tokens, kafka.Kafka.Live(config) } {
        kafka.Kafka.broker_ids().len()
    }
}
```

**Tokens from an OIDC provider.** `TokenSource.Oidc(config)` is Java's `sasl.oauthbearer.token.endpoint.url` login
handler: it asks the token endpoint for a token with the client credentials grant (RFC 6749 §4.4), a form POST of
`grant_type=client_credentials` and the `scope`, with the client's id and secret as HTTP Basic (`ClientAuth.SecretBasic`,
the default, as Java sends them) or in the form (`ClientAuth.SecretPost`). It runs on an `http.Client` layer, so TLS is
the HTTP layer's: `http.ClientFetch` checks the endpoint's certificate against `std.sys.TlsRoots`, the system roots:

<!-- from: examples/config.blood#oidc -->
```blood
/// Tokens from the identity provider's token endpoint with the client credentials grant.
priv fn oidc(client_secret: str) -> kafka.OidcConfig {
    kafka.OidcConfig {
        token_endpoint: .Https { url: "https://idp.example.com/oauth2/token" },   // sasl.oauthbearer.token.endpoint.url
        client_id: "orders-service",                                             // clientId in sasl.jaas.config
        client_secret: std.Redacted.new(client_secret.clone()),                  // clientSecret
        scope: .Some("kafka"),                                                   // scope
    }
}

/// The brokers, connected with tokens from the token endpoint. `TokenSource.Oidc` asks it over
/// `http.Client` (here `http.ClientFetch`: HTTPS, the certificate checked against the system roots)
/// and keeps each token until 80% of its lifetime has passed.
priv fn brokers_with_oidc(bootstrap: str, move oidc: kafka.OidcConfig) -> u64 needs { std.sys.Host, tls.Tls } fails { kafka.ClientError } {
    let config = try { oauth_over_tls(bootstrap)? } catch { e => fail kafka.ClientError.Config { error: e } }
    provide { http.DnsLookup, http.ClientFetch(http.ClientFetchConfig {}), kafka.Network.Live, kafka.TokenSource.Oidc(move oidc), kafka.Network.Tokens, kafka.Kafka.Live(config) } {
        kafka.Kafka.broker_ids().len()
    }
}
```

- The first `token()` asks the endpoint; later ones get the same token until 80% of its lifetime has passed (Java's
  `sasl.login.refresh.window.factor`), and at the latest `refresh_buffer` (300 s) before it expires, but not before
  half of it. If asking again fails while the old token is still valid, the old one is used and the next `token()`
  asks again. The lifetime is the answer's `expires_in`, or else the JWT's `exp` claim.
- `connect_timeout` and `read_timeout` (10 s each) bound each request: Java's `sasl.login.connect.timeout.ms` and
  `sasl.login.read.timeout.ms`. Retries are the client's: it asks for a token again for the next connection.
- The URL is `TokenEndpoint.Https { url }`. A mock endpoint on the local machine for tests can be
  `TokenEndpoint.InsecurePlainHttp { url }`, which sends the secret and the token in clear text; `http.ClientFetch`
  must allow that too (`http.ClientFetchConfig { allow_http: true, allow_private_ips: true }`). A URL whose scheme
  doesn't match its variant, or that carries `user:password@`, is refused before anything is sent.
- `kafka.OidcConfig.from_env(prefix)` reads `<prefix>_SASL_OAUTHBEARER_TOKEN_ENDPOINT_URL` (`https://` only),
  `_SASL_OAUTHBEARER_CLIENT_ID`, `_SASL_OAUTHBEARER_CLIENT_SECRET`, and optionally `_SASL_OAUTHBEARER_SCOPE` and
  `_SASL_OAUTHBEARER_CLIENT_AUTH` (`client_secret_basic` or `client_secret_post`), the names librdkafka uses.
- A failure reaches the client as `ClientError.Auth` with the `OidcError`'s sentence: the provider's OAuth error
  (`invalid_client`, `invalid_scope`, with its `error_description`), another status, an endpoint that can't be reached,
  or an answer without a usable token (see [Errors](errors.md#sasl)). `config.fetch_token()` asks once, uncached, and
  fails with the typed `OidcError`, to check a configuration at startup.
- The client secret is a `std.Redacted<str>`, and the text the request is built from is wiped once sent. Errors never
  include the secret or a token.

- A token source that fails (`TokenError`), or gives an empty token or one with characters a bearer token can't have,
  fails the connection with `ClientError.Auth`. A broker that refuses the token fails it with
  `ClientError.TokenRejected { status, scope, openid_configuration }`, the fields of the broker's JSON error.
- Extension keys are letters only and not `auth`; values printable ASCII. Others fail `Kafka.Live` with
  `ClientError.Config` before it connects.
- Without `Network.Tokens` in the `provide`, there is no token to send, and `Kafka.Live` fails to start with
  `ClientError.Config` naming it. This is checked when the first connection authenticates, not at compile time: the
  token has to reach the connection through `Network`, because a `Kafka.Live` that needed `TokenSource` would need it
  for every cluster, with SASL or not.

**Re-authentication (KIP-368).** A broker with `connections.max.reauth.ms` set gives each SASL session a lifetime
(for OAUTHBEARER, at most until the token expires) and closes a connection whose session has ended. The client
authenticates such a connection again, on the same connection and with a fresh token, before its next request once 85%
of the lifetime has passed, as the Java client does at the earliest. This works for every mechanism. A connection that
sat idle past its session's end may be closed by the broker when next used; the request is retried on a new one.
Each re-authentication is an `Event.Reauthenticated` (see [Events](events.md)).

Settings that contradict each other fail when the object is made, with a sentence saying why: a producer whose
`ack_timeout` isn't shorter than the client's `request_timeout`, a group whose `heartbeat_interval` isn't shorter
than its `session_timeout`, an empty `group_id`, `transactional_id` or static `instance_id`:

<!-- from: examples/config.blood#settings -->
```blood
/// Producer, group and transaction settings that contradict each other fail when the object is made,
/// with a sentence saying why; counts that must be positive are refined types, so `0` doesn't compile.
priv fn settings() -> (kafka.ProducerConfig, kafka.GroupConfig, kafka.TxnConfig) {
    let producer = kafka.ProducerConfig {
        delivery: .AllReplicas,                                       // acks=all, no idempotence
        compression: .Zstd,                                           // compression.type
        batch_size: 65_536,                                           // batch.size
        delivery_timeout: std.time.seconds(60),                       // delivery.timeout.ms
    }
    let group = kafka.GroupConfig {
        group_id: "orders",                                           // group.id
        topics: ["orders"],
        membership: .Static { instance_id: "orders-1" },              // group.instance.id
        protocol: .Classic(kafka.ClassicProtocol { session_timeout: std.time.seconds(30) }),   // session.timeout.ms
        max_poll_records: 100,                                        // max.poll.records
        consumer: kafka.ConsumerConfig { isolation: .ReadCommitted, reset: .Latest, rack: "eu-north-1a" },
    }
    let txn = kafka.TxnConfig { transactional_id: "orders-enricher", transaction_timeout: std.time.seconds(30) }
    (producer, group, txn)
}
```

`ConsumerConfig.reset` defaults to `.Earliest`, unlike Java's `latest`: a new group then reads what was written before
it started instead of silently skipping it. Set `.Latest` for Java's behaviour. Every field and its Java name is in
[From Java](from-java.md).

## Metadata and reconnects

The layer caches metadata (brokers, controller, topics and their leaders) and loads it again when an error says it is
stale, and also once it is older than `metadata_max_age`, so new partitions and moved leaders show up even when
nothing fails. A broker whose connection failed or broke isn't dialled again at once: the next attempt waits
`reconnect_backoff`, doubled for each failure in a row up to `reconnect_backoff_max` and moved up or down by as much
as a fifth at random, and a connection that works starts it over. A request that may go to any broker (metadata, a
coordinator lookup) tries the brokers in backoff last. All of it runs on the layer's clock, so `std.sys.Clock.Test`
drives it in tests.

| Setting | Default | Java |
|---|---|---|
| `ClientConfig.metadata_max_age` | 5 min | `metadata.max.age.ms` |
| `ClientConfig.reconnect_backoff` | 50 ms | `reconnect.backoff.ms` |
| `ClientConfig.reconnect_backoff_max` | 1 s | `reconnect.backoff.max.ms` |

Sockets are non-blocking, and every wait has a deadline: `connect_timeout` covers the TCP connect and the TLS
handshake, and `request_timeout` how long a response may take. A silent broker fails the request with a timeout
instead of hanging, and its connection is dropped, so the next request reconnects.

## Quotas and throttling

A broker over a client quota answers at once and asks the client, with the response's `throttle_time_ms`, to send
nothing more on that connection for a while (KIP-219). The client honours it as the Java client does, which mutes the
connection: the next request to that broker waits until the time is up, on the layer's clock. Requests to other
brokers don't wait. In every version this client speaks, every response but ApiVersions and the SASL ones carries the
field, so a throttle from any of them holds the broker (a `Produce` with acks=0 gets no response, so it can't be
throttled this way). Each throttle is reported as an `Event.Throttled` (see [Events](events.md)).
