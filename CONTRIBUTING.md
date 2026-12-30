# Contributing

blood-kafka is a personal proof of concept (see the README's warning), but its checks are meant to be run. This page
says how to run each of them, what conventions the code follows, and what a commit is expected to pass.

## Setup

Install the Blood toolchain CI uses (`BLOOD_VERSION` in [`.github/workflows/ci.yml`](.github/workflows/ci.yml),
0.0.28 now) and put it on the `PATH`:

```sh
export PATH="$HOME/.blood/bin:$PATH"
blood pkg fetch
```

`blood guide` covers the language (`blood guide list` for every topic, `blood guide std` for the standard library).
The integration tests need podman, and the reference vectors [scala-cli](https://scala-cli.virtuslab.org/).

## Before a commit

CI runs these on every push and pull request, in this order; run them locally first:

```sh
blood check
blood lint                            # no findings in this workspace's packages
blood test --skip-tag it              # unit, memory broker, model, property and fuzz tests, and the examples
tools/compile-fail/check.sh           # code that must not compile doesn't
tools/check-snippets.sh               # every Blood block in the docs matches the code it quotes
```

`blood lint` also prints advice for fetched dependencies (`tls`, `http`, `verify`); only findings in this
workspace's packages count. Tests tagged `it` need a real broker (below).

## Tests

This includes the client tests against the memory broker (`memory:`), the examples, the model tests below, and
property and fuzz tests that run a fixed number of trials per seed (seeds 0 to 7):
- `kafka/fuzz_tests.blood`: random bytes into every decoder, and corrupted record batches behind a valid CRC.
- `kafka/protocol/corpus_fuzz_tests.blood`: the Java vectors (below) as a mutation corpus, per API and version.
  What decodes must round-trip through the server-side encoders (and the client's request encoders where they
  take the decoded struct).
- `kafka/wire/wire_property_tests.blood` and `kafka/records/records_property_tests.blood`: varints, strings and
  bytes, and record batches with random records, headers, nulls and codecs, round-trip.

For a longer campaign, sweep more seeds or let the coverage-guided search run (it needs the VM, which the
`fuzz target` tests use; record batches call native codecs, so they sweep seeds instead):

```sh
blood test --seeds 0:2000 -k "corpus fuzz:"          # 2000 seeds x 1500 trials
blood test --seeds 0:500 -k "records: random"
blood test --fuzz 600s -k "fuzz target"              # coverage-guided, 10 minutes per target
```

A failure prints a `bt1_` token: `blood test --replay <token>` repeats it.

### Model tests

Seven tests in `kafka/client/` run random action sequences against the real client on the memory broker
(`verify.check` over a `std.Tape`), check invariants after every step, and end with a drain that must
deliver everything:

| Test (`-k`) | Actions | Invariants |
|---|---|---|
| `model: group` (`group_model_tests.blood`) | one `GroupConsumer`: polls ended by `done`, `done_through` or `release` and handed back by `commit`, `accept`, `retry` or after a superseding poll; `commit_accepted`, `tick`, `keep_alive`; a ghost member joining, leaving and committing its own partitions; expired sessions; drops and error codes on JoinGroup, SyncGroup, Heartbeat, OffsetCommit, OffsetFetch and Fetch; clock moves | committed offsets never go down nor pass what was processed; `Committed` means the broker holds it; stale progress is refused; every record is delivered at least once and committed |
| `model: exactly` (`txn_model_tests.blood`) | consume-transform-produce through `transaction_with`: bodies that abort, fences by `expire_transaction` or a second producer with the same transactional id, lost AddPartitionsToTxn, AddOffsetsToTxn, TxnOffsetCommit, EndTxn and Produce requests or replies (EndTxn faults queue up, so a commit's retries fail too), error codes, superseded progress; a restart after a fence or an outcome in doubt | the group's offsets move exactly when the transaction commits (in doubt: either way, as the restarted instance finds them); a read_committed read of the output holds each input once |
| `model: idempotent` (`idempotent_model_tests.blood`, twice: default batches, and a batch per record so several of a partition are in flight) | sends to two partitions after lost replies, dropped requests, replies after the request timeout or the delivery deadline, retriable and fatal codes, on the first request of a send or the second; resending what came back `unsent` | each record at most once; every record reported written is there at its offset; nothing `unsent` is there; send order kept; `in_doubt` may be either |
| `model: two members` (`two_members_tests.blood`) | two real `GroupConsumer`s interleaved: polls, commits, heartbeats, 50 s clock moves (a session expires), a member leaving and a new one joining; with the range assignor, and again with cooperative rebalancing, the sticky and the round robin assignor | no partition has two owners in the current generation; offsets as above; the drain splits the partitions and commits everything |
| `model: consumer protocol` (`consumer_protocol_model_tests.blood`) | two `GroupConsumer`s on the consumer group protocol (KIP-848) interleaved: polls, commits, ticks, 5 s and 50 s clock moves, a member leaving and a new one joining, lost heartbeat replies, `FENCED_MEMBER_EPOCH` and `UNKNOWN_MEMBER_ID` | no partition owned by both while the broker counts both at their epochs; offsets as above; accepted progress on a revoked partition is committed before it goes; the broker never takes a commit for a partition the member doesn't own (`foreign_commits`); the drain splits the partitions and commits everything |

A failure prints the violated invariant and the shrunk sequence of steps that led to it (verify shrinks the
tape), with a replay token. Each test runs a fixed number of trials per seed (the `*_TRIALS` constant at the
top of its file); together they add a few seconds. For a longer campaign, sweep more seeds:

```sh
blood test --seeds 0:500 -k "model:"                 # every model, 500 seeds
blood test --seeds 1000:2000 -k "model: exactly"     # one model, other seeds
```

Bugs a model finds are pinned in `kafka/client/model_regressions_tests.blood` as the smallest sequence that
shows them. While a bug is open its test is tagged `known-bug` and fails (`blood test --tag known-bug` runs
it; add `--skip-tag known-bug` to the default run meanwhile); once fixed, the tag goes and the test runs with
the rest. None is open now: the pinned ones are a dropped SyncGroup that made the consumer forget its member
id, an EndTxn commit with a lost reply that was reported `Aborted`, so its input was written twice, and an
expired cooperative member that rejoined with its old member id and committed over its successor.

Helpers shared by several test files live in one `testkit_tests.blood` per namespace: `kafka/` (memory
broker clients, records, `check`, `it_env`, deadlines), `kafka/protocol/` (`hex`, `ver`, `hdr`) and
`kafka/records/`.

## Integration tests

Integration tests are tagged `it` plus `broker`, `java`, `sasl`, `tls`, `registry`, `acl`, `java-avro` or `java-avro-refs`, and need a broker you point them at.
Without one they fail (naming the missing variable) instead of passing without checking anything.

`tools/it.sh` does it all with podman: it starts one throwaway container (or pod) per target, waits until it
answers, writes what the Java side has to write first, runs `blood test --tag <target>` with the variables set,
and removes the containers when the target ends or the script is interrupted:

```sh
tools/it.sh                       # broker, java, sasl, tls, registry and acl in turn
tools/it.sh broker                # one target
tools/it.sh broker --kafka 2.8    # another broker version
```

`--kafka` takes 2.1 and later. 3.7 and later run the `apache/kafka` image for every target; older versions run
Confluent's `cp-kafka` image of that Kafka release with a small ZooKeeper, for `broker` and `java` only (the
images are amd64, so podman emulates them on Apple silicon). Emulated, they start slowly: set `KAFKA_IT_WAIT`
(seconds, default 180) higher. In a 1 GiB podman VM on Apple silicon, Kafka 2.8 with ZooKeeper didn't start
even in 600 s, so there the memory broker's version profiles stand in for old brokers. Each run suffixes its topics with `KAFKA_IT_RUN`
(a timestamp), so a rerun against a broker that is still up starts from empty topics. The brokers use a 256 MiB
heap so that one fits a 1 GiB podman VM; the script never runs two at once.

By hand, against a broker you started yourself:

```sh
podman run -d --name kafka -p 9092:9092 -e KAFKA_HEAP_OPTS="-Xmx256m -Xms256m" docker.io/apache/kafka:3.9.0
podman exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic it-txn-1 --partitions 1
scala tools/java-reference/txn-producer.scala -- localhost:9092 it-txn-1   # transactions for the read_committed test
KAFKA_IT_BOOTSTRAP=localhost:9092 KAFKA_IT_RUN=1 KAFKA_IT_VERSION=3.9.0 KAFKA_IT_TXN_TOPIC=it-txn-1 blood test --tag broker
```

| Variable | Used by | Meaning |
|---|---|---|
| `KAFKA_IT_BOOTSTRAP` | broker, java, registry, java-avro | the plain broker, `host:port` |
| `KAFKA_IT_RUN` | broker, java, acl | suffix for `it-produce` and `it-offsets` and the admin tests' topics, groups and ACLs (unset: the plain names) |
| `KAFKA_IT_TXN_TOPIC` | broker | the topic txn-producer.scala wrote (default `it-txn`) |
| `KAFKA_IT_MIXED_GROUP`, `KAFKA_IT_MIXED_COOP_GROUP`, `KAFKA_IT_MIXED_SECONDS` | java | the groups the range and the cooperative-sticky Java member are in; how long to poll (default 20) |
| `KAFKA_IT_MIXED_848_GROUP`, `KAFKA_IT_MIXED_848_TOPIC` | java | the consumer-protocol group and four-partition topic of the Java member with `group.protocol=consumer` (Kafka 4.0 and newer) |
| `KAFKA_IT_VERSION` | broker, java | the broker's Kafka version: before 4.0 the consumer-protocol tests expect `ClientError.Unsupported` or skip |
| `KAFKA_IT_SASL_BOOTSTRAP` | sasl | `localhost:9093` from `tools/sasl-broker.sh` |
| `KAFKA_IT_OIDC_ENDPOINT` | sasl | `http://127.0.0.1:8090/token` from `tools/oidc-token-endpoint.scala` (`tools/it.sh` takes the port from `KAFKA_IT_OIDC_PORT`) |
| `KAFKA_IT_TLS_BOOTSTRAP`, `KAFKA_IT_TLS_CA` | tls | `localhost:9094` and `DIR/ca.pem` from `tools/tls-broker.sh DIR` |
| `KAFKA_IT_REGISTRY` | registry, java-avro | `http://localhost:8081` from `tools/registry-broker.sh` |
| `KAFKA_IT_ACL_BOOTSTRAP` | acl | a broker with an authorizer on which the client may do anything |
| `KAFKA_IT_JAVA_AVRO` | java-avro | the prefix avro-write-java.scala wrote under |
| `KAFKA_IT_JAVA_AVRO_REFS` | java-avro-refs | the prefix avro-write-java-refs.scala wrote under (new each run) |

The tests create the other topics they use (`it-produce`, `it-offsets`, `it-txn-blood`) with `create_topics`.
Polling loops give up at a deadline (30 s; 90 s for log compaction), not after a fixed number of polls. The
"newest version of every API" check expects the lower of the client's and the broker's maximum, so it holds for
every version `--kafka` starts. To see what a Java read_committed consumer makes of the transactional topic:
`scala tools/java-reference/read-committed.scala -- it-txn-blood localhost:9092`.

The other targets by hand:

```sh
# java: the Java members first, on the run's topic (create it with 3 partitions), then the tests.
scala tools/java-reference/group-member.scala -- localhost:9092 mixed-group it-produce-1 160 range &
scala tools/java-reference/group-member.scala -- localhost:9092 mixed-coop it-produce-1 160 cooperative-sticky &
KAFKA_IT_BOOTSTRAP=localhost:9092 KAFKA_IT_RUN=1 KAFKA_IT_VERSION=3.9.0 KAFKA_IT_MIXED_GROUP=mixed-group KAFKA_IT_MIXED_COOP_GROUP=mixed-coop blood test --tag java
# On Kafka 4.0 and newer, also a consumer-protocol Java member (topic with 4 partitions) and its variables:
#   scala tools/java-reference/group-member-848.scala -- localhost:9092 mixed848 it-kip848-mixed 200 &
#   KAFKA_IT_VERSION=4.0.0 KAFKA_IT_MIXED_848_GROUP=mixed848 KAFKA_IT_MIXED_848_TOPIC=it-kip848-mixed ...

# sasl: SASL_PLAINTEXT on 9093, PLAIN and SCRAM for alice/alice-secret, and OAUTHBEARER with unsigned JWTs
# (Kafka's unsecured validator) and 10 s sessions, so re-authentication is tested too. The TokenSource.Oidc tests
# get those JWTs from a mock token endpoint (client blood-it/blood-it-secret, plain HTTP on 127.0.0.1).
tools/sasl-broker.sh
scala tools/oidc-token-endpoint.scala -- 8090 &
KAFKA_IT_SASL_BOOTSTRAP=localhost:9093 KAFKA_IT_OIDC_ENDPOINT=http://127.0.0.1:8090/token blood test --tag sasl

# tls: a test CA and a certificate for localhost in DIR; SSL on 9094, SASL_SSL on 9095. On macOS keep DIR
# under your home directory: the podman VM doesn't share /tmp. These tests live in tls_it/, a package of their own that
# depends on AWS-LC (tls.awslc), so kafka itself needs no C; every other test provides tls.Disabled.
tools/tls-broker.sh ~/kafka-tls
KAFKA_IT_TLS_CA=~/kafka-tls/ca.pem KAFKA_IT_TLS_BOOTSTRAP=localhost:9094 blood test --tag tls

# registry: a broker and a Confluent Schema Registry in one pod (both use 9092 with the plain broker).
tools/registry-broker.sh
KAFKA_IT_REGISTRY=http://localhost:8081 KAFKA_IT_BOOTSTRAP=localhost:9092 blood test --tag registry
# java-avro: topics written by Confluent's serializers, read by Blood. The same prefix in both commands.
scala tools/java-reference/avro-write-java.scala -- java-1 localhost:9092 http://localhost:8081
KAFKA_IT_REGISTRY=http://localhost:8081 KAFKA_IT_BOOTSTRAP=localhost:9092 KAFKA_IT_JAVA_AVRO=java-1 blood test --tag java-avro

# acl: a KRaft broker with Kafka's StandardAuthorizer; PLAINTEXT clients are User:ANONYMOUS, made a super
# user. tools/it.sh acl shows the full podman command; the settings that matter:
#   KAFKA_AUTHORIZER_CLASS_NAME=org.apache.kafka.metadata.authorizer.StandardAuthorizer
#   KAFKA_SUPER_USERS=User:ANONYMOUS
KAFKA_IT_ACL_BOOTSTRAP=localhost:9092 blood test --tag acl
```

A schema with a reference, registered and produced by Confluent's Java client and serializer, read by Blood (use a
new prefix each time):

```sh
scala tools/java-reference/avro-write-java-refs.scala -- refs-1 localhost:9092 http://localhost:8081
KAFKA_IT_REGISTRY=http://localhost:8081 KAFKA_IT_BOOTSTRAP=localhost:9092 KAFKA_IT_JAVA_AVRO_REFS=refs-1 blood test --tag java-avro-refs
```

The broker scripts take `KAFKA_IMAGE` to run another `apache/kafka` image. To check what the registry test wrote
with Confluent's own Java deserializer, pass its topic (`curl localhost:8081/subjects` lists it as
`it-avro-<n>-value`): `scala tools/java-reference/avro-read-ours.scala -- it-avro-<n> localhost:9092 http://localhost:8081`.

## Reference vectors

Byte-level test vectors come from the official Java client (`org.apache.kafka:kafka-clients`), so compatibility is
checked against what Java actually writes. The scripts in `tools/java-reference/` regenerate them with
[scala-cli](https://scala-cli.virtuslab.org/). They run offline (no broker); scala-cli fetches the libraries.

Some write their target file:

```sh
scala tools/java-reference/versions.scala -- kafka/protocol/java_vectors_tests.blood   # every message in every supported version
scala tools/java-reference/records.scala -- kafka/records/java_vectors_tests.blood     # murmur2, and record batches for every codec
scala tools/java-reference/avsc-pretty.scala -- avro_avsc/testdata/java/layout.json > avro_avsc/testdata/java/layout.txt
tools/java-reference/api-ranges.sh kafka/memory/kafka_versions.blood   # ApiVersions ranges of Kafka 2.1, 2.8, 3.9, 4.0
```

The others print `name value` lines, and a changed value is pasted by hand into the test that uses it:

```sh
scala tools/java-reference/messages.scala --main-class msgs   # also messages2, messages3, admin, producerId, txn
scala tools/java-reference/avro.scala           # Avro binary and canonical form (Apache Avro 1.12): avro/*_tests.blood
scala tools/java-reference/avro-logical.scala   # logical types: dates, timestamps, times, uuid, decimal
scala tools/java-reference/avro-resolve.scala   # schema resolution: avro/resolve_tests.blood
scala tools/java-reference/oauth.scala          # OAUTHBEARER initial responses: kafka/client/oauth_tests.blood
```

`tools/check-vectors.sh` runs all of them into a temporary directory and fails if anything in the repo is stale:
a written file that differs, or a printed hex value that no test contains any more. When an API's version range
in `kafka/protocol/header.blood` changes, a test in `kafka/protocol/versions_tests.blood` fails until
`versions.scala` (which must list the new versions too) has been run again.

`read-ours.scala` goes the other way: it decodes batches this library wrote (`ours.txt`, one `BATCH <codec> <hex>` per
line) with the Java client.

## Compile-fail cases

[`tools/compile-fail/check.sh`](tools/compile-fail/check.sh) builds a throwaway workspace per folder and expects
`blood check` to refuse every `pub fn` in it, with the folder's diagnostic:

| Folder | What the cases do | Refusal |
|---|---|---|
| `sealed/` | write fields `kafka` seals, or call its package-private service operations | `sealed_field_write` |
| `refined/` | write counts `kafka` refines to be positive | `contract_violation_static` |
| `hidden/` | use items `kafka` keeps private | `unbound_name` |
| `methods/` | call methods `kafka` keeps private | `dot_call` |
| `linear/` | drop a lease, progress, a group consumer or a transactional producer | `linear_not_consumed` |
| `views/` | change a group consumer while a lease borrows it | `live_view` |
| `forged/` | build a `kafka.avro.Writer` or `WriterSchema` by hand, instead of having the registry settle the schema | `privacy_violation` |

A case names its function in the refusal, or (for name lookup, which runs before functions are known) the line
after its `pub fn`, so each case keeps its offending statement there. A guarantee the docs claim as a compile error
belongs here.

## Examples and documentation snippets

[`examples/`](examples/) is a workspace member, so `blood test` compiles and runs it. Each example has a `main` for a
real cluster and a test against the memory broker, and uses only the public API, as an application would (write
`kafka.X`, not names from inside the package). `examples/docs/` holds the code the documentation quotes that isn't a
whole example.

Every ```` ```blood ```` block in `README.md`, `CONTRIBUTING.md` and `docs/` is a copy of a marked region of a source
file. The line above the block names it:

```
<!-- from: examples/hello.blood#hello -->
```

and the source marks the region with `// snippet: hello` and `// end: hello` lines. `tools/check-snippets.sh` fails
when a block has no source or differs from it (the region's common indentation removed, nested markers left out).
After changing quoted code, `tools/check-snippets.sh --write` copies the regions back into the documents. Blocks in
other languages (`sh`, plain text) aren't checked. `docs/app/` holds the manifest the README quotes; it sits outside
the workspace, so check it by hand in a copy (`blood pkg lock && blood check`) when it changes.

## Conventions

- **Public API is documented, internals are `priv`.** Every `pub` item says what it is for and when to use it,
  including the Java setting it corresponds to, if any. What isn't user API is `priv`; Blood keeps a `priv` method in
  its own file, so internals shared between files are `priv` free functions. Protocol messages in `kafka/protocol/`,
  `kafka/wire/` and `kafka/records/` are public for the memory broker and the tests, not as user API.
- **Misuse fails to compile where it can.** Linear values for what must be ended, sealed (`priv`) fields for what
  holds a guarantee, refined types for counts, enums for choices. A new guarantee gets a compile-fail case.
- **Errors are closed enums**, matched without wildcards where the variants are ours, with a `show()` sentence.
- **Tests run against the memory broker and real ones.** A scenario that needs `Kafka` is a function run twice: under
  `Network.Memory` in the unit run and under a real broker with an `it` tag. Shared scenarios use `check(ok, what)`,
  not `assert`, so deferred closes still run.
- **Byte layouts come from Java.** Vectors are generated by `tools/java-reference/`, never typed in by hand, and
  `tools/check-vectors.sh` keeps them current.
- **Docs are plain and precise.** Say what something does and when to use it. Snippets are compiled code (above).
- **Scripts** are shell or Scala (scala-cli).

## Commits

- One topic per commit, with a subject that says what changed (`Offsets by time, log starts and ends, and group
  lag`) and a body that says why, when it isn't obvious.
- Each commit passes the five checks above. CI runs them on pushes to `main` and on pull requests, then every
  integration target (`tools/it.sh`, one job per target: Kafka 3.9.0, plus 4.0.0 for `broker` and `java` and 2.8.0
  for `broker`) and the reference vectors (`tools/check-vectors.sh`). Run the targets your change touches locally
  first.
- Update the docs in the same commit as the behaviour they describe.
