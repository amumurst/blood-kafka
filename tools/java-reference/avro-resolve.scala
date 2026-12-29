//> using scala 3.6.4
//> using dep org.apache.avro:avro:1.12.0
// Schema resolution vectors for avro/resolve_tests.blood: scala avro-resolve.scala
// The writer lacks most of the reader's fields, which read as their defaults; the reader renames
// the record, a field and an enum through aliases, and the enum's default stands in for a symbol
// the reader doesn't have. Prints the writer's bytes and what Java reads, re-encoded with the reader.
import org.apache.avro.*, org.apache.avro.generic.*, org.apache.avro.io.*
import java.io.ByteArrayOutputStream

def hex(b: Array[Byte]) = b.map(x => f"${x & 0xff}%02x").mkString
def enc(sc: Schema, r: Any) =
  val out = new ByteArrayOutputStream; val e = EncoderFactory.get.binaryEncoder(out, null)
  new GenericDatumWriter[Any](sc).write(r, e); e.flush(); out.toByteArray
def dec(w: Schema, r: Schema, b: Array[Byte]) =
  new GenericDatumReader[Any](w, r).read(null, DecoderFactory.get.binaryDecoder(b, null))

@main def resolve() =
  val writer = new Schema.Parser().parse("""{"type":"record","name":"shop.Order","fields":[
    {"name":"id","type":"int"},
    {"name":"customer_id","type":"string"},
    {"name":"status","type":{"type":"enum","name":"avro.Status","symbols":["Placed","Shipped","Lost"]}}]}""")
  val reader = new Schema.Parser().parse("""{"type":"record","name":"shop.Purchase","aliases":["shop.Order"],"fields":[
    {"name":"id","type":"long"},
    {"name":"customer","type":"string","aliases":["customer_id"]},
    {"name":"status","type":{"type":"enum","name":"avro.State","aliases":["avro.Status"],"symbols":["Placed","Shipped"],"default":"Placed"}},
    {"name":"n_int","type":"int","default":42},
    {"name":"n_long","type":"long","default":-1},
    {"name":"n_float","type":"float","default":1.5},
    {"name":"n_double","type":"double","default":2},
    {"name":"flag","type":"boolean","default":true},
    {"name":"label","type":"string","default":"hi"},
    {"name":"raw","type":"bytes","default":"ÿ\u0001"},
    {"name":"hash","type":{"type":"fixed","name":"Hash","size":2},"default":"\u0000ÿ"},
    {"name":"tags","type":{"type":"array","items":"int"},"default":[1,2]},
    {"name":"attrs","type":{"type":"map","values":"long"},"default":{"a":1}},
    {"name":"line","type":{"type":"record","name":"avro.Line","fields":[{"name":"sku","type":"string"},{"name":"quantity","type":"int"},{"name":"unit","type":"string","default":"pcs"}]},"default":{"sku":"x","quantity":3}},
    {"name":"maybe","type":["null","string"],"default":null},
    {"name":"pick","type":["string","null"],"default":"s"},
    {"name":"second","type":["null","string"],"default":"x"},
    {"name":"day","type":{"type":"int","logicalType":"date"},"default":20000},
    {"name":"at","type":{"type":"long","logicalType":"timestamp-millis"},"default":1700000000000},
    {"name":"price","type":{"type":"bytes","logicalType":"decimal","precision":9,"scale":2},"default":"\u0001â"},
    {"name":"uid","type":{"type":"string","logicalType":"uuid"},"default":"0190e9a3-4b4c-7d2e-9f10-123456789abc"},
    {"name":"kind","type":{"type":"enum","name":"avro.Kind","symbols":["A","B"]},"default":"B"}]}""")
  val o = new GenericData.Record(writer)
  o.put("id", 7); o.put("customer_id", "c-1")
  o.put("status", new GenericData.EnumSymbol(writer.getField("status").schema, "Lost"))
  val bytes = enc(writer, o)
  println("writer " + hex(bytes))
  val got = dec(writer, reader, bytes)
  println("read " + got)
  println("reencoded " + hex(enc(reader, got)))
  o.put("status", new GenericData.EnumSymbol(writer.getField("status").schema, "Shipped"))
  val shipped = enc(writer, o)
  println("writer_shipped " + hex(shipped))
  println("reencoded_shipped " + hex(enc(reader, dec(writer, reader, shipped))))
  println("compat " + SchemaCompatibility.checkReaderWriterCompatibility(reader, writer).getType)
  println("canonical " + SchemaNormalization.toParsingForm(reader))
  // The schema of the Blood type `avro.Purchase` (`Purchase.avro_schema().json()`): Java parses
  // it, defaults checked, and reads the writer's bytes with it.
  val derived = new Schema.Parser().parse("""{"name":"shop.Purchase","type":"record","fields":[{"name":"id","type":"long"},{"name":"customer","type":"string","aliases":["customer_id"]},{"name":"status","type":{"name":"avro.State","type":"enum","symbols":["Placed","Shipped"],"default":"Placed","aliases":["avro.Status"]}},{"name":"n_int","type":"int","default":42},{"name":"n_long","type":"long","default":-1},{"name":"n_float","type":"float","default":1.5},{"name":"n_double","type":"double","default":2},{"name":"flag","type":"boolean","default":true},{"name":"label","type":"string","default":"hi"},{"name":"raw","type":"bytes","default":"\u00ff\u0001"},{"name":"tags","type":{"type":"array","items":"int"},"default":[1,2]},{"name":"line","type":{"name":"avro.Line","type":"record","fields":[{"name":"sku","type":"string"},{"name":"quantity","type":"int"},{"name":"unit","type":"string","default":"pcs"}]},"default":{"sku":"x","quantity":3}},{"name":"maybe","type":["null","string"],"default":null},{"name":"pick","type":["string","null"],"default":"s"},{"name":"day","type":{"type":"int","logicalType":"date"},"default":20000},{"name":"at","type":{"type":"long","logicalType":"timestamp-millis"},"default":1700000000000},{"name":"price","type":{"type":"bytes","logicalType":"decimal","precision":9,"scale":2},"default":"\u0001\u00e2"},{"name":"uid","type":{"type":"string","logicalType":"uuid"},"default":"0190e9a3-4b4c-7d2e-9f10-123456789abc"},{"name":"kind","type":{"name":"avro.Kind","type":"enum","symbols":["A","B"]},"default":"B"}],"aliases":["shop.Order"]}""")
  println("derived_reencoded " + hex(enc(derived, dec(writer, derived, bytes))))
  println("derived_compat " + SchemaCompatibility.checkReaderWriterCompatibility(derived, writer).getType)
