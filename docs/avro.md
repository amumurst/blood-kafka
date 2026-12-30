# Avro and a schema registry

Two packages: `avro` is Avro itself and knows nothing about Kafka; `kafka.avro` adds the schema registry and
`kafka.avro.Avro<T>`, the format of a topic part written as registry-framed Avro. `@derive(avro.Avro)` makes a struct a
record and a payload-free enum an Avro enum. The schema is built from the type at compile time, so the schema you
register can't drift from the code that writes it. From
[`examples/avro_registry.blood`](../examples/avro_registry.blood):

<!-- from: examples/avro_registry.blood#types -->
```blood
@derive(avro.Avro, Copy, Eq)
pub enum Status {
    Placed
    Shipped
}

@derive(avro.Avro, Eq)
@avro.Avro(name: "shop.Order")        // the schema's full name; by default the Blood path
pub struct Order {
    pub id: i64
    pub item: str
    @avro.Avro(name: "status_code")   // a field's name in the schema
    pub status: Option<Status>        // ["null", ...] with default null
}
```

<!-- from: examples/avro_registry.blood#produce -->
```blood
/// Registers `Order`'s schema under `shop-orders-value` (if it isn't there yet) and writes two orders.
pub fn produce() needs { kafka.Kafka, kafka.avro.Registry } fails { kafka.ClientError, kafka.SendError, kafka.avro.RegistryError, kafka.format.Error } {
    let w = kafka.avro.writer(orders())?                      // settles the schema with the registry once
    let p = kafka.Producer.new(kafka.ProducerConfig {})?
    let _ = p.send([
        w.record("o-1", kafka.avro.Avro { value: Order { id: 1, item: "lamp", status: .None } })?,
        w.record("o-2", kafka.avro.Avro { value: Order { id: 2, item: "desk", status: .Some(.Shipped) } })?,
    ])?
}
```

<!-- from: examples/avro_registry.blood#decode -->
```blood
/// The orders in `records`, and the records that aren't orders, addressed to a dead-letter topic.
/// A registry that can't be reached fails instead: that isn't the record's fault.
pub fn sort_out(records: [kafka.ConsumerRecord]) -> (Vec<Order>, Vec<kafka.ProducerRecord>) needs { kafka.avro.Registry } fails { kafka.avro.RegistryError } {
    let good: Vec<Order> = []
    let dead: Vec<kafka.ProducerRecord> = []
    for r in records {
        match kafka.avro.decode(orders(), r)? {
            .Ok(typed) => if typed.value is .Some(o) { good.push(o.value) }
            .Err(bad) => dead.push(bad.dead_letter("shop-orders.dlt"))
        }
    }
    (good, dead)
}
```

Wiring both services is one `provide`:

<!-- from: examples/avro_registry.blood#wiring -->
```blood
let local = http.ClientFetchConfig { allow_http: true, allow_private_ips: true }   // HTTPS to public hosts only, by default
provide { tls.awslc.Sys, tls.awslc.Live, kafka.Network.Live, kafka.Kafka.Live(config), http.DnsLookup, http.ClientFetch(local), kafka.avro.Registry.Live(url) } {
    produce()?
    examples.say("read ${read_back()?.len()} orders")
}
```

It's the same `kafka.Topic`, `TypedRecord` and `Undecodable` as with plain formats (see [Typed topics](topics.md)).
Setting up the writer and decoding are spelled `kafka.avro.writer(topic)` and `kafka.avro.decode(topic, record)`,
because they need the `Registry` service and a plain topic's `writer()` and `decode` don't (see "Why two spellings"
below). The writer is a `kafka.avro.Writer`, with the same `record`, `unkeyed` and `tombstone` as a `kafka.Writer`.

What the types and services enforce:
- **Producing:** an Avro part needs a writer from `kafka.avro.writer`, which settles each Avro part's schema with the
  registry: register it, look it up, or take the subject's latest version (see below). `Topic.writer()` doesn't take a
  topic with an Avro part (`Avro<T>` isn't a `kafka.format.Format`), so no record can carry a schema id the registry
  doesn't know. The schemas a `kafka.avro.Writer` holds are sealed fields, so no other package can build
  one or change them (`tools/compile-fail/forged/`). A schema the registry rejects as incompatible fails at `kafka.avro.writer`, at startup, not in the
  middle of producing.
- **Consuming:** decoding looks up the writer's schema by the id in the record (cached) and resolves it against your
  type. Data written with an older or newer compatible version still reads: fields are matched by name or alias,
  unknown ones are skipped, missing fields read as their defaults (`Option` fields: `.None`), and numbers widen (`int`
  to `long`, and so on). See "Evolving a schema" below.
- **Failures:** a record that isn't framed, has an id the registry doesn't know, or doesn't read as your type comes back
  as `Undecodable`, for a dead-letter topic. A registry that can't be reached fails the call with
  `RegistryError.Unreachable` instead, because that's not the record's fault: retry, don't park it.
- **Wiring:** `Registry.Live(url)` needs `http.Client`, so TLS, auth headers and retries come from HTTP layers.
  `Registry.Memory` is an in-memory registry for tests. Like a real one, it shares ids across subjects and refuses a
  version that isn't backward compatible with the subject's latest.

## Registering, looking up, or the latest version

`kafka.avro.writer` registers the type's schema, which needs write access to the registry. Producers that may only
read it pick another `RegisterMode`, as Confluent's serializer settings do:

<!-- from: examples/docs/avro.blood#modes -->
```blood
let w = kafka.avro.writer_with(orders, kafka.avro.WriterConfig { mode: .LookUp })?      // or .Latest, .Register
let n = kafka.avro.writer_with(orders, kafka.avro.WriterConfig { mode: .LookUp, normalize: true })?
```

| `RegisterMode` | Confluent | What happens at `writer_with` |
|---|---|---|
| `Register` (the default) | `auto.register.schemas=true` | `POST /subjects/{s}/versions`: the type's schema becomes the subject's next version if it isn't one yet |
| `LookUp` | `auto.register.schemas=false` | `POST /subjects/{s}`: the id of the type's schema under the subject. Nothing is registered: a subject without versions (40401) or without this schema (40403) fails with `NotFound`, naming which |
| `Latest` | `use.latest.version=true` | `GET /subjects/{s}/versions/latest`, then `avro.check_reads(latest, type's schema)`, as `latest.compatibility.strict` does. Records carry the latest version's id and are written in its shape (a field the type lacks gets its default). If the latest can't read what the type writes, it fails with `Unusable`. Writing in the latest's shape goes through `avro.Value` and parses that version's JSON per record, so it is the slow path |

`normalize: true` adds `?normalize=true` to registering and looking up (`normalize.schemas`), so the registry treats
schemas that differ only in layout, key order or how names are spelled as one. Confluent refuses `use.latest.version`
together with `auto.register.schemas`; here that's one enum, so there's nothing to refuse.

The same operations are on the `Registry` service: `Registry.register(subject, schema, options)`,
`Registry.lookup(subject, schema, options)`, `Registry.latest(subject)` (a `SubjectVersion` with `subject`,
`version`, `id`, the parsed `schema` and its `references`) and `Registry.schema(id)`. `Registry.Memory` answers like
Confluent: versions count from 1 per subject, ids are shared across subjects, and a lookup or `latest` tells a missing
subject from a missing schema. `Registry.Live` caches schemas by id, referenced versions, and registrations and
lookups by subject, schema text and options, so each is asked for once; the latest version isn't cached.

## Registry auth

Credentials go on the HTTP client, as layers under `Registry.Live`. Basic auth, Confluent's
`basic.auth.credentials.source=USER_INFO` with `basic.auth.user.info=user:password` (`http.ClientFetch` needs `tls.Tls`, which
`main` provides, such as `tls.awslc.Sys, tls.awslc.Live`):

<!-- from: examples/docs/avro.blood#auth -->
```blood
let user = std.sys.Env.var("REGISTRY_USER") ?? ""
let password = std.sys.Env.var("REGISTRY_PASSWORD") ?? ""
provide {
    http.DnsLookup,
    http.ClientFetch(http.ClientFetchConfig {}),     // HTTPS to public addresses only, by default
    http.Client.DefaultHeader("Authorization", kafka.avro.basic_auth(user, password)),
    kafka.avro.Registry.Live("https://registry.example.com"),
} {
    let w = kafka.avro.writer_with(orders, kafka.avro.WriterConfig { mode: .LookUp })?
    // ...
```

A bearer token (`bearer.auth.credentials.source=STATIC_TOKEN`) is `http.Client.Bearer(token)` in place of the
`DefaultHeader` line. `http.Client.Live` works in place of `http.ClientFetch(..)` too, with `std.tasks.Tasks` provided.
`http.ClientFetch` talks HTTPS to public addresses only by default; a registry on `http://localhost` needs
`http.ClientFetchConfig { allow_http: true, allow_private_ips: true }`, as the example's `main` does.

`kafka.avro.basic_auth(user, password)` builds the header value, `Basic ` and base64 of `user:password`, and wipes the
`user:password` text it makes on the way. The layers take the value over and wipe it when they're dropped. Nothing in
`kafka.avro` logs requests, and `RegistryError` messages hold the registry's answer, never request headers. Don't put
credentials in the URL: the HTTP client refuses `https://user:password@host` and its error would repeat the URL, so
`Registry.Live` refuses such a URL itself, without repeating it.

## Subject names

A topic's schemas go under `<topic>-value` and `<topic>-key` by default (Confluent's `TopicNameStrategy`). A
`SubjectNaming` in the `WriterConfig` picks one of the others, as Java's `key.subject.name.strategy` and
`value.subject.name.strategy` do on the serializer:

<!-- from: examples/docs/avro.blood#naming -->
```blood
let events: kafka.Topic<str, kafka.avro.Avro<Purchase>> = kafka.Topic { name: "events" }
let w = kafka.avro.writer_with(events, kafka.avro.WriterConfig { value_naming: .TopicRecordName })?   // events-shop.Purchase
let invoices: kafka.Topic<kafka.avro.Avro<InvoiceKey>, kafka.avro.Avro<Invoice>> = kafka.Topic { name: "invoices" }
let iw = kafka.avro.writer_with(invoices, kafka.avro.WriterConfig { key_naming: .RecordName })?      // shop.InvoiceKey
```

| `SubjectNaming` | Confluent | Subject |
|---|---|---|
| `TopicName` (the default) | `TopicNameStrategy` | `<topic>-value`, `<topic>-key` |
| `RecordName` | `RecordNameStrategy` | the record's full name, `shop.Order`, shared by every topic that carries it |
| `TopicRecordName` | `TopicRecordNameStrategy` | `<topic>-<full name>`, `events-shop.Order` |

The last two let one topic carry several record types, each with its own versions. As in Java, they need a record: a
schema of another kind fails with `Unusable`. `kafka.avro.value_subject(topic, config)` and `key_subject` give a
topic's subjects, and `kafka.avro.subject_name(naming, topic, .Value, schema)` the subject for any schema, for calling
`Registry` directly. Decoding doesn't care how a schema was named: the record carries its id.

## Schema references

A Confluent schema may take named types from other subjects instead of defining them: its `references` list each
type's `name` (for Avro, the full name), `subject` and `version`. Reading follows them. `Registry.schema(id)` and
`Registry.latest` fetch each referenced version (`GET /subjects/{subject}/versions/{version}`), its own references
first, parse them, and parse the schema with their types (`avro.Schema.parse_with`). Every version fetched is cached,
so a type shared by many schemas is fetched once, and references that go round in a circle fail with `Unusable`
instead of looping. So records whose schemas Java producers registered with references decode like any others.

Writing with references is possible, but writers don't do it on their own. A derived schema always contains its named
types, and the registry takes it as it is. To share a type through a subject, register it there, then register the
schemas that use it with a reference:

<!-- from: examples/docs/avro.blood#references -->
```blood
let _ = kafka.avro.Registry.register("shop.Money", Money.avro_schema(), kafka.avro.SchemaOptions {})?
let refs: Vec<kafka.avro.SchemaReference> = [kafka.avro.SchemaReference { name: "shop.Money", subject: "shop.Money", version: 1 }]
let id = kafka.avro.Registry.register("baskets-value", Basket.avro_schema(), kafka.avro.SchemaOptions { references: refs })?
```

What's sent refers to `shop.Money` by name (`avro.Schema.json_referring`), with the reference alongside. A reference to
a type the schema doesn't have fails before anything is sent. A writer then finds that version with
`RegisterMode.LookUp` or `Latest`. Like a real registry, `Registry.Memory` refuses a reference to a version that
doesn't exist, or that doesn't define the type (422, 42201).

## Types

| Blood | Avro |
|---|---|
| `bool`, `i32`, `i64`, `f32`, `f64`, `str` | `boolean`, `int`, `long`, `float`, `double`, `string` |
| `avro.Bytes` | `bytes` (a `Vec<u8>` is an `array`, like any other `Vec`) |
| `Option<T>` | `["null", T]`, default `null` |
| `Vec<T>` | `array` |
| `std.Map<str, V>` | `map` (entries in the map's order) |
| a struct or payload-free enum with `@derive(avro.Avro)` | `record`, `enum` |
| `std.time.Date` | `date` |
| `std.time.Timestamp` | `timestamp-millis`; `@avro.Avro(unit: "micros")` or `"nanos"` for others |
| `std.time.DateTime` | `local-timestamp-millis` (no time zone); `unit` as above |
| `std.time.TimeOfDay` | `time-millis`; `unit: "micros"` for `time-micros` |
| `std.Uuid` | `uuid` on a `string` (a `fixed` of 16 reads too) |
| `avro.Decimal` | `decimal` on `bytes` (a `fixed` reads too); the field must say `@avro.Avro(precision: 10, scale: 2)` |

The other way, from `.avsc` files to Blood types, is in [`.avsc` files](avsc.md#in-from-avsc-to-blood). The derive
checks the attributes at compile time: a decimal field without a precision, a `unit` on a field that isn't a time, or
an unknown unit is a compile error.

Unlike plain Avro, units are converted when reading. Data written as `timestamp-micros` and read by a
`timestamp-millis` field gives the right instant, not a time 1000 times too far away. A decimal written at another scale
keeps its value, and writing rescales to the schema's scale but refuses to round. A plain `long` and a timestamp don't
read as each other, and `check_reads` says so. `avro.Decimal` holds an `i64` unscaled value, so 18 digits at most.

## Evolving a schema: aliases and defaults

A field added in a new version needs a default, so data written before it still reads. `Option` fields default to
`null` by themselves; others say it as JSON, in the form the Avro spec gives for the field's type. Renaming a field or a
type keeps the old name as an alias, so data written under it still reads. An enum can name a fallback variant, which a
symbol it doesn't know (added by a newer writer) reads as:

<!-- from: examples/docs/avro.blood#evolution -->
```blood
@derive(avro.Avro)
@avro.Avro(name: "shop.Purchase", aliases: "Order")  // was shop.Order; comma-separated, short names in the namespace
pub struct Purchase {
    pub id: i64
    @avro.Avro(aliases: "customer_id")             // the field's old name
    pub customer: str
    @avro.Avro(default: "1")                        // JSON: a number
    pub quantity: i32
    @avro.Avro(default: "\"pcs\"")                  // a string, quoted
    pub unit: str
    @avro.Avro(default: "{\"sku\":\"x\",\"quantity\":1}")
    pub line: Line                                  // a record as an object; its own defaults fill the gaps
    @avro.Avro(default: "\"s\"")
    pub pick: Option<str>                           // ["string", "null"]: the default's branch goes first
    @avro.Avro(precision: 9, scale: 2, default: "\"\\u0001\\u00e2\"")
    pub price: avro.Decimal                         // bytes as a string, one character per byte: 4.82
}

@derive(avro.Avro, Copy)
@avro.Avro(name: "shop.State")
pub enum State {
    @avro.Avro(fallback: true)                      // the enum's Avro "default"
    Placed
    Shipped
}
```

Blood attributes take a string, a number, a bool, a function or a variant, not a list, so `aliases` is one
comma-separated string. A logical type's default is written as its base: a `date` as days, a timestamp as a number in
its unit, a decimal as its bytes.

The derive checks a default while compiling. When the field's type is one this package maps itself (numbers, strings,
`Option`, `Vec`, the logical types), a default that isn't JSON or doesn't fit is a compile error naming the field:

```
rejected derive_attr: n: the default `"x"` doesn't fit the field: expected a long, got "x"
```

For a field of another derived type or a hand-written impl, the deriver can't see the schema, so the derive also emits
a constant, `<T>_AVRO_DEFAULTS_FIT`, that checks every default against the real schema when the code is built: a bad one
stops the build (`blood test`, `blood build`; not `blood check`, which doesn't evaluate constants) with
`invalid_const_expression: assertion_failed (...Purchase_AVRO_DEFAULTS_FIT)`, pointing at the `@derive`.

Resolution follows the spec, checked against Apache Avro 1.12 (`avro/resolve_tests.blood`):
- Fields match by name, then by the reader's aliases. Named types (records, enums, fixed) match by name without
  namespace or by an alias that is the writer's full name, as Java's `SchemaCompatibility` does. A record renamed
  without an alias doesn't read, and `check_reads` says so.
- A symbol the reader's enum lacks reads as its default, and fails without one.
- A union default may fit any branch, as in Avro 1.12; the first it fits is used.
- `Schema.parse` checks defaults as Java's parser does, so it takes any schema a registry holds. Java doesn't check an
  enum default's symbol or a fixed default's size there; those fail when a reader needs the default, saying why.

## Avro keys

A key is Avro when its type is `kafka.avro.Avro<K>`, registered under `<topic>-key`:

<!-- from: examples/docs/avro.blood#keys -->
```blood
let invoices: kafka.Topic<kafka.avro.Avro<InvoiceKey>, kafka.avro.Avro<Invoice>> = kafka.Topic { name: "invoices" }
let w = kafka.avro.writer(invoices)?              // registers invoices-key and invoices-value
let r = w.record(kafka.avro.Avro { value: InvoiceKey { country: "no", number: 42 } }, kafka.avro.Avro { value: invoice })?
let gone = w.tombstone(kafka.avro.Avro { value: InvoiceKey { country: "no", number: 42 } })?
// w.key_schema_id() and w.value_schema_id() are the ids the records carry
```

A framed key holds its schema id, and Kafka partitions and compacts by the key's bytes. So a new version of the key
schema sends the same key to another partition, and compaction no longer sees old and new records as the same key.
Change a key schema only together with a new topic. Plain keys (`str` and the other `kafka.format` types) beside an
Avro value are just `kafka.Topic<str, kafka.avro.Avro<V>>`.

### Which key type

The key's bytes decide it. A registry-framed key starts with a zero byte and a 4-byte schema id. `V` below is
`kafka.avro.Avro<T>` for any Avro `T`.

| Producer (Java terms) | Blood |
|---|---|
| `StringSerializer` key, Avro value | `kafka.Topic<str, V>` |
| `IntegerSerializer` / `LongSerializer` / `DoubleSerializer` key (no key schema) | `kafka.Topic<i32, V>` / `<i64, V>` / `<f64, V>` |
| `ByteArraySerializer` or JSON key | `kafka.Topic<Vec<u8>, V>`, `kafka.Topic<kafka.format.Json<T>, V>` |
| `KafkaAvroSerializer` key of schema `"int"`, `"long"`, `"string"` | `kafka.Topic<kafka.avro.Avro<i32>, V>`, `Avro<i64>`, `Avro<str>` |
| `KafkaAvroSerializer` record key | `kafka.Topic<kafka.avro.Avro<K>, V>` with `K` deriving `avro.Avro` |

The value can be any Avro type: a record, an enum, a primitive (`kafka.avro.Avro<i64>`) or an array. With an
`Avro<Option<T>>` value, a framed null and a tombstone are different things: the first decodes as
`.Some(Avro { value: .None })`, the second as `.None`. Picking the wrong layout doesn't misread keys: the record comes
back `Undecodable` with part `key` (`an i32 is 4 bytes, not 6`, `4 bytes are too short for a schema registry frame`).
The heuristic has one limit: 8 bytes of a small `long` (`LongSerializer`) start with a zero byte, so read as Avro keys
they pass for a frame of schema id 0 and fail as `the schema registry has no schema with id 0` (or misread, if the
registry has a schema with id 0). Avro keys widen like values, so `kafka.Topic<kafka.avro.Avro<i64>, V>` reads `"int"`
keys too. `kafka_avro/permutations_tests.blood` covers each row.

A plain format of your own beside an Avro part implements `kafka.avro.Part` too (`framed` false, `part_schema`
`.None`, `kafka.avro.write_plain` in `write_part`, and its `decode` in `read_part`); the built-in plain formats already do.

## Why two spellings

Blood traits are strictly pure: a trait method can't declare `needs { .. }` (the compiler refuses it), and there is no
effect polymorphism or associated types. So a format can't carry the registry into `Topic.writer()` or `Topic.decode`,
as zio-kafka's `Serde[R, A]` or fs2-kafka's effectful `Serializer[F, A]` do. What needs the registry is a function that
says so: `kafka.avro.writer` and `kafka.avro.decode` take any `kafka.Topic` whose parts are `kafka.avro.Part`s and
declare `needs { Registry }`; `Topic.writer()` and `Topic.decode` take plain formats and need nothing. Everything after
setting up the writer is shared.

The Avro writer is a type of its own, `kafka.avro.Writer`, rather than a `kafka.Writer` with framing inside, so that it
can't be forged. A `priv` field stops other packages from building a struct or writing the field, and nothing else
limits a function to one package: had `kafka` offered a way to build a framed `kafka.Writer`, any package could have
called it with a schema id of its choosing. `kafka.avro.Writer` holds each Avro part's `WriterSchema` in `priv`
fields, and a `WriterSchema` has a `priv` field itself, so only `kafka.avro` builds either, after the registry
settled the schema. Each part writes itself through `Part.write_part`: an Avro part frames itself with the
`WriterSchema`, a plain part writes its bytes (`kafka.avro.write_plain`).

## `avro` on its own

`avro` also works without Kafka: `avro.encode`/`avro.decode` for plain Avro binary, `Schema.parse` and
`Schema.canonical` (Parsing Canonical Form), `avro.check_reads(reader, writer)` for compatibility, `avro.Value` for
data without a Blood type, and `avro.read_as(reader, writer, bytes)` to resolve such data against another schema.

Everything fails with `avro.Error`, a closed enum, so a caller can act on the kind: `Truncated { what }` (the bytes were
cut short), `Mismatch { want, got }`, `MissingField { name }`, `NoValue { name }`, `UnknownSymbol { symbol }`,
`Incompatible` (the writer's schema doesn't read as the reader's), `BadSchema`, `BadDefault`, `OutOfRange`,
`Malformed`, and `At { path, error }` for any of them inside a field, item or map value. `show()` gives the sentence
(`lines: [0]: sku: expected string, got int`), and `innermost()` the error without its paths:

<!-- from: examples/docs/avro.blood#errors -->
```blood
let r = try avro.decode<Purchase>(writer, bytes)
match r {
    .Ok(p) => p.customer.clone()
    .Err(e) => match e.innermost() {
        avro.Error.Truncated { .. } => "wait for more"
        avro.Error.Incompatible { .. } | avro.Error.MissingField { .. } => "park: ${e.show()}"
        _ => "reject: ${e.show()}"
    }
}
```

A hand-written `avro.Avro` impl implements `avro_schema`, `to_avro`, `from_avro`, `write_avro` and `read_avro`. The last
two are required (a trait default body trips a compiler fault in Blood 0.0.19, `inconsistent check input`); an impl
that has no faster way can go through `to_avro` and `from_avro`:

<!-- from: examples/docs/avro.blood#via-value -->
```blood
fn write_avro(x: Cents, opts: avro.FieldOpts, mut out: std.bytes.Bytes) fails { avro.Error } { avro.write_via_value(x, opts, mut out)? }
fn read_avro(opts: avro.FieldOpts, bytes: [u8], mut at: u64) -> Cents fails { avro.Error } { avro.read_via_value(opts, bytes, mut at)? }
```

How the direct path works, and what it costs, is in [Architecture](architecture.md#the-direct-avro-path).
