//> using scala 3.6.4
//> using dep org.apache.avro:avro:1.12.0
// Avro binary and Parsing Canonical Form vectors for avro/binary_tests.blood: scala avro.scala
import org.apache.avro.*, org.apache.avro.generic.*, org.apache.avro.io.*
import java.io.ByteArrayOutputStream
import scala.jdk.CollectionConverters.*

def hex(b: Array[Byte]) = b.map(x => f"${x & 0xff}%02x").mkString

@main def run() =
  val orderJson = """{"name":"shop.Order","type":"record","fields":[{"name":"id","type":"long"},{"name":"customer_id","type":"string"},{"name":"status","type":{"name":"avro.Status","type":"enum","symbols":["Placed","Shipped"]}},{"name":"lines","type":{"type":"array","items":{"name":"avro.Line","type":"record","fields":[{"name":"sku","type":"string"},{"name":"quantity","type":"int"}]}}},{"name":"note","type":["null","string"],"default":null}]}"""
  val s = new Schema.Parser().parse(orderJson)
  val line = new GenericData.Record(s.getField("lines").schema.getElementType)
  line.put("sku", "a"); line.put("quantity", 2)
  val o = new GenericData.Record(s)
  o.put("id", 7L); o.put("customer_id", "c-1")
  o.put("status", new GenericData.EnumSymbol(s.getField("status").schema, "Shipped"))
  o.put("lines", java.util.List.of(line)); o.put("note", null)
  def enc(sc: Schema, r: Any) =
    val out = new ByteArrayOutputStream; val e = EncoderFactory.get.binaryEncoder(out, null)
    new GenericDatumWriter[Any](sc).write(r, e); e.flush(); out.toByteArray
  println("order " + hex(enc(s, o)))
  o.put("note", "fragile"); o.put("id", -300L)
  println("order2 " + hex(enc(s, o)))
  println("canonical " + SchemaNormalization.toParsingForm(s))
  val messy = """{"type":"record","name":"Order","namespace":"shop","doc":"an order","fields":[{"name":"id","type":{"type":"long"},"doc":"x"},{"name":"next","type":["null","Order"],"default":null},{"name":"tags","type":{"type":"map","values":"string"}},{"name":"h","type":{"type":"fixed","name":"Hash","size":2}},{"name":"price","type":"double"},{"name":"w","type":"float"},{"name":"ok","type":"boolean"},{"name":"raw","type":"bytes"}]}"""
  val m = new Schema.Parser().parse(messy)
  println("canonical2 " + SchemaNormalization.toParsingForm(m))
  val r = new GenericData.Record(m)
  r.put("id", 1L); r.put("next", null); r.put("tags", java.util.Map.of("k", "v"))
  r.put("h", new GenericData.Fixed(m.getField("h").schema, Array[Byte](1, 2)))
  r.put("price", 1.5); r.put("w", 2.25f); r.put("ok", true); r.put("raw", java.nio.ByteBuffer.wrap(Array[Byte](9)))
  println("messy " + hex(enc(m, r)))
