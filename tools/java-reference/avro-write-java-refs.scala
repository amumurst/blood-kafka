//> using scala 3.6.4
//> using repository https://packages.confluent.io/maven/
//> using dep io.confluent:kafka-avro-serializer:7.7.1
//> using dep org.apache.kafka:kafka-clients:3.9.0
// Writes the topic kafka_avro/registry_it_tests.blood reads under tag `java-avro-refs`, with Confluent's
// serializer and a schema that takes a named type from another subject through a schema reference:
//   scala avro-write-java-refs.scala -- <prefix> localhost:9092 http://localhost:8081
// Registers shop.Money (with shop.Currency inline) under <prefix>-money, then shop.Purchase under
// <prefix>-purchases-value referring to it, and produces to <prefix>-purchases with
// auto.register.schemas=false and use.latest.version=true, the way a referenced schema is used:
//   key "p-1" -> purchase 1, 990 NOK, no refund
//   key "p-2" -> purchase 2, 1250 EUR, refund 250 EUR
import org.apache.avro.Schema
import org.apache.avro.generic.*
import org.apache.kafka.clients.producer.*
import org.apache.kafka.common.serialization.*
import io.confluent.kafka.schemaregistry.avro.AvroSchema
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaReference
import io.confluent.kafka.serializers.KafkaAvroSerializer

val moneyText =
  """{"type":"record","name":"Money","namespace":"shop","fields":[{"name":"amount","type":"long"},{"name":"currency","type":{"type":"enum","name":"Currency","symbols":["Nok","Eur"]}}]}"""
val purchaseText =
  """{"type":"record","name":"Purchase","namespace":"shop","fields":[{"name":"id","type":"long"},{"name":"price","type":"shop.Money"},{"name":"refund","type":["null","shop.Money"],"default":null}]}"""

@main def avroWriteJavaRefs(prefix: String, bootstrap: String, registry: String): Unit =
  val client = new CachedSchemaRegistryClient(registry, 100)
  val moneySubject = s"$prefix-money"
  val moneyId = client.register(moneySubject, new AvroSchema(moneyText))
  val moneyVersion = client.getLatestSchemaMetadata(moneySubject).getVersion
  val refs = java.util.List.of(new SchemaReference("shop.Money", moneySubject, moneyVersion))
  val purchaseSchema = new AvroSchema(purchaseText, refs, java.util.Map.of("shop.Money", moneyText), null)
  val purchaseId = client.register(s"$prefix-purchases-value", purchaseSchema)
  println(s"registered shop.Money as id $moneyId (version $moneyVersion), shop.Purchase as id $purchaseId")

  val schema = purchaseSchema.rawSchema()
  val moneySchema = schema.getField("price").schema
  val currency = moneySchema.getField("currency").schema
  def money(amount: Long, cur: String): GenericRecord =
    val m = new GenericData.Record(moneySchema)
    m.put("amount", amount); m.put("currency", new GenericData.EnumSymbol(currency, cur)); m
  def purchase(id: Long, price: GenericRecord, refund: GenericRecord): GenericRecord =
    val p = new GenericData.Record(schema)
    p.put("id", id); p.put("price", price); p.put("refund", refund); p

  val values = new KafkaAvroSerializer(client)
  values.configure(java.util.Map.of(
    "schema.registry.url", registry,
    "auto.register.schemas", "false",
    "use.latest.version", "true"), false)
  val props = new java.util.Properties()
  props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap)
  val p = new KafkaProducer[String, AnyRef](props, new StringSerializer, values.asInstanceOf[Serializer[AnyRef]])
  val topic = s"$prefix-purchases"
  p.send(new ProducerRecord(topic, "p-1", purchase(1, money(990, "Nok"), null))).get()
  p.send(new ProducerRecord(topic, "p-2", purchase(2, money(1250, "Eur"), money(250, "Eur")))).get()
  p.close()
  println(s"wrote 2 records to $topic")
