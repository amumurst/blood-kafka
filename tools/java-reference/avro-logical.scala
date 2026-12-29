//> using scala 3.6.4
//> using dep org.apache.avro:avro:1.12.0
// Logical type vectors for avro/logical_tests.blood: scala avro-logical.scala
import org.apache.avro.*, org.apache.avro.generic.*, org.apache.avro.io.*
import java.io.ByteArrayOutputStream

def hex(b: Array[Byte]) = b.map(x => f"${x & 0xff}%02x").mkString

@main def logical() =
  val json = """{"type":"record","name":"shop.Event","fields":[
    {"name":"day","type":{"type":"int","logicalType":"date"}},
    {"name":"at","type":{"type":"long","logicalType":"timestamp-millis"}},
    {"name":"at_us","type":{"type":"long","logicalType":"timestamp-micros"}},
    {"name":"local","type":{"type":"long","logicalType":"local-timestamp-micros"}},
    {"name":"clock","type":{"type":"int","logicalType":"time-millis"}},
    {"name":"clock_us","type":{"type":"long","logicalType":"time-micros"}},
    {"name":"id","type":{"type":"string","logicalType":"uuid"}},
    {"name":"price","type":{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}},
    {"name":"fprice","type":{"type":"fixed","name":"Money","size":4,"logicalType":"decimal","precision":9,"scale":2}}]}"""
  val s = new Schema.Parser().parse(json)
  println("canonical " + SchemaNormalization.toParsingForm(s))
  println("tostring " + s.toString)
  val r = new GenericData.Record(s)
  r.put("day", 20000)                       // 2024-10-04
  r.put("at", 1700000000123L)
  r.put("at_us", 1700000000123456L)
  r.put("local", 1700000000123456L)
  r.put("clock", 45296789)                  // 12:34:56.789
  r.put("clock_us", 45296789012L)
  r.put("id", "0190e9a3-4b4c-7d2e-9f10-123456789abc")
  val dec = new Conversions.DecimalConversion
  val ps = s.getField("price").schema
  r.put("price", dec.toBytes(new java.math.BigDecimal("-1234.50"), ps, ps.getLogicalType))
  val fs = s.getField("fprice").schema
  r.put("fprice", dec.toFixed(new java.math.BigDecimal("1234.50"), fs, fs.getLogicalType))
  val out = new ByteArrayOutputStream; val e = EncoderFactory.get.binaryEncoder(out, null)
  new GenericDatumWriter[Any](s).write(r, e); e.flush()
  println("event " + hex(out.toByteArray))
