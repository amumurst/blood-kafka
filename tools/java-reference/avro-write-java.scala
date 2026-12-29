//> using scala 3.6.4
//> using repository https://packages.confluent.io/maven/
//> using dep io.confluent:kafka-avro-serializer:7.7.1
//> using dep org.apache.kafka:kafka-clients:3.9.0
// Writes the topics kafka_avro/registry_it_tests.blood reads under tag `java-avro`, with Confluent's
// serializers: scala avro-write-java.scala -- <prefix> localhost:9092 http://localhost:8081
//   <prefix>-plain-int   IntegerSerializer keys (no key schema), KafkaAvroSerializer values
//   <prefix>-avro-int    KafkaAvroSerializer keys of schema "int"
//   <prefix>-avro-record KafkaAvroSerializer keys of record shop.InvoiceKey
// Each gets: key 1 -> order 1, key 2 -> order 2 (no status), a tombstone for key 1, and an unkeyed
// order 3. The value schema has a field the Blood type doesn't (`source`), which readers skip.
import org.apache.avro.Schema
import org.apache.avro.generic.*
import org.apache.kafka.clients.producer.*
import org.apache.kafka.common.serialization.*
import io.confluent.kafka.serializers.KafkaAvroSerializer

val orderSchema = new Schema.Parser().parse(
  """{"type":"record","name":"Order","namespace":"shop","fields":[{"name":"id","type":"long"},{"name":"item","type":"string"},{"name":"status","type":["null",{"type":"enum","name":"Status","namespace":"kafka.avro","symbols":["Placed","Shipped"]}],"default":null},{"name":"source","type":"string","default":"java"}]}""")
val keySchema = new Schema.Parser().parse(
  """{"type":"record","name":"InvoiceKey","namespace":"shop","fields":[{"name":"country","type":"string"},{"name":"number","type":"long"}]}""")

def order(id: Long, item: String, shipped: Boolean): GenericRecord =
  val r = new GenericData.Record(orderSchema)
  r.put("id", id); r.put("item", item); r.put("source", "java")
  r.put("status", if shipped then new GenericData.EnumSymbol(orderSchema.getField("status").schema.getTypes.get(1), "Shipped") else null)
  r

def invoiceKey(n: Long): GenericRecord =
  val k = new GenericData.Record(keySchema); k.put("country", "no"); k.put("number", n); k

def write[K](topic: String, bootstrap: String, keys: Serializer[K], key: Long => K, values: KafkaAvroSerializer): Unit =
  val props = new java.util.Properties()
  props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap)
  val p = new KafkaProducer[K, AnyRef](props, keys, values.asInstanceOf[Serializer[AnyRef]])
  p.send(new ProducerRecord(topic, key(1), order(1, "lamp", true))).get()
  p.send(new ProducerRecord(topic, key(2), order(2, "desk", false))).get()
  p.send(new ProducerRecord[K, AnyRef](topic, key(1), null)).get()
  p.send(new ProducerRecord[K, AnyRef](topic, null.asInstanceOf[K], order(3, "rug", true))).get()
  p.close()
  println(s"wrote 4 records to $topic")

@main def avroWriteJava(prefix: String, bootstrap: String, registry: String): Unit =
  val config = java.util.Map.of("schema.registry.url", registry)
  def avro(isKey: Boolean) = { val s = new KafkaAvroSerializer(); s.configure(config, isKey); s }
  write(s"$prefix-plain-int", bootstrap, new IntegerSerializer().asInstanceOf[Serializer[Integer]], n => Integer.valueOf(n.toInt), avro(false))
  write(s"$prefix-avro-int", bootstrap, avro(true).asInstanceOf[Serializer[Integer]], n => Integer.valueOf(n.toInt), avro(false))
  write(s"$prefix-avro-record", bootstrap, avro(true).asInstanceOf[Serializer[GenericRecord]], invoiceKey, avro(false))
