# `.avsc` files

Two packages, both in Blood: `avro.avsc` is the library, `avsc` its command line.

## Out: from types to `.avsc`

`avro.avsc.write(dir, schemas)` writes each schema to `<dir>/<full name>.avsc`, laid out byte for byte as Java's
`Schema.toString(true)` does (`avro.avsc.pretty`). `avro.avsc.check(dir, schemas)` fails when the directory doesn't hold
exactly those files: one missing, one that differs, or an extra `.avsc` file nothing writes (the directory belongs to
these schemas). Each difference says whether the canonical form changed (other bytes on the wire) or only defaults,
logical types or layout, and shows the first line that differs. Put the check in a test, so CI fails when a committed
`.avsc` drifts from its Blood type. [`examples/schemas/`](../examples/schemas/) is kept in step this way:

<!-- from: examples/docs/avro.blood#avsc-test -->
```blood
test "schemas/ matches the Avro types" {
    provide { std.sys.SystemFs, std.sys.SystemEnv } {
        avro.avsc.assert_synced("examples/schemas", [Purchase.avro_schema(), State.avro_schema()])
    }
}
```

```sh
blood test -k schemas/                       # check: fails, naming each file that drifted
AVRO_AVSC_WRITE=1 blood test -k schemas/     # write the files again
```

`assert_synced` is `avro.avsc.sync` as a test assertion: it checks, or writes when `AVRO_AVSC_WRITE` is set. Test paths
are relative to the workspace root. The library fails with `avro.avsc.Error`: `OutOfDate { dir, problems }` (one line
per drifted file), `Clash`, `Unnamed`, `Io`, `BadDefault`, `Unparsed`, and for `generate`, `Invalid` input or
`Unsupported` schemas. The package depends on `avro.avsc` (a test dependency is enough).

## In: from `.avsc` to Blood

From the workspace root:

```sh
blood run avsc.main -- gen --namespace shop.schema --out shop/schema.blood schemas/shop.Order.avsc schemas/shop.Invoice.avsc
blood run avsc.main -- check --namespace shop.schema --out shop/schema.blood schemas/shop.Order.avsc schemas/shop.Invoice.avsc
blood run avsc.main -- pretty some.avsc      # print a schema in the layout `write` uses
```

`gen` writes the Blood source (to stdout without `--out`), and `check` exits 1 when the file isn't what `gen` would
write, for CI. The arguments are parsed by Blood's `cli` package (`@derive(cli.Command)`), so `--help` (also after a
command), `--version` and usage errors (exit 2, with the usage line) come from there. Each record becomes a
`@derive(avro.Avro)` struct and each enum a payload-free enum, both with `@avro.Avro(name: "<full name>")`. Types come
in the order the schemas first define them, and a named type shared by several files must be the same in each. A file
may refer by name to a type another of the files defines, in any order: each is parsed once the files it refers to are
(`avro.Schema.parse_with(json, known)`). The output depends only on the arguments, so it can be checked in.

| Avro | Blood |
|---|---|
| `boolean`, `int`, `long`, `float`, `double`, `string` | `bool`, `i32`, `i64`, `f32`, `f64`, `str` |
| `bytes` | `avro.Bytes` |
| `["null", T]`, or `[T, "null"]` with a default other than null | `Option<T>` |
| `array`, `map` | `Vec<T>`, `std.Map<str, T>` |
| `record`, `enum` | a struct, an enum, named by the Avro name without its namespace |
| `date`, `uuid` (on a `string`) | `std.time.Date`, `std.Uuid` |
| `timestamp-*`, `local-timestamp-*` | `std.time.Timestamp`, `std.time.DateTime`, with `unit` unless millis |
| `time-millis`, `time-micros` | `std.time.TimeOfDay`, with `unit: "micros"` for micros |
| `decimal` (on `bytes`) | `avro.Decimal` with `precision` and `scale` |

The other way, Blood types to Avro, is in [Avro](avro.md#types).

Names: a type becomes PascalCase (`order_line` gives `OrderLine`), a field snake_case (`customerId` gives
`customer_id`) and an enum symbol PascalCase (`IN_TRANSIT` gives `InTransit`), with `@avro.Avro(name: ..)` keeping the
Avro name wherever it differs. A field named like a Blood keyword is written `r#type`. Namespaces are dropped from Blood
type names, so two types with the same short name (`a.Address`, `b.Address`) fail instead of clashing.

Field defaults become `@avro.Avro(default: "<json>")`, type and field aliases `@avro.Avro(aliases: "a,b")`, and an
enum's default `@avro.Avro(fallback: true)` on its variant (see [Evolving a schema](avro.md#evolving-a-schema-aliases-and-defaults)).
A `doc` becomes a doc comment; a type without one gets `/// The Avro record ...`. Docs aren't part of a derived schema,
so they don't come back out.

The generated types' schemas have the input's canonical form, and the same JSON, defaults and aliases included, when
the input is in the form the derive writes. `Schema.parse` keeps a default without the whitespace between its tokens,
so the layout of the input doesn't matter. `avsc/testdata/shop.Order.avsc` covers every row, defaults of every kind,
aliases and an enum default, and `avsc/testdata/refs/billing.Invoice.avsc` refers to its types and carries docs. Both
generate `avsc/fixture/shop.blood`, and the types there write `shop.Order.avsc` back byte for byte
(`avsc/main_tests.blood`). What the derive can't express fails, naming the field: other unions, including
`[T, "null"]` without a default other than null and `["null", T]` with one (the derive writes those the other way
round, which reads other bytes), a `fixed` (also as a uuid or a decimal), a decimal above precision 38, and a record
that contains itself. An `Option` field without a default gets `null`, so an input `["null", T]` without one gets it
too.
