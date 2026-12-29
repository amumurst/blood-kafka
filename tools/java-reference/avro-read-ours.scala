//> using scala 3.6.4
//> using repository https://packages.confluent.io/maven/
//> using dep io.confluent:kafka-avro-serializer:7.7.1
//> using dep org.apache.kafka:kafka-clients:3.9.0
// Reads a topic written by kafka_avro/registry_it_tests.blood with Confluent's KafkaAvroDeserializer:
// scala avro-read-ours.scala -- it-avro-<run> localhost:9092 http://localhost:8081
import org.apache.kafka.clients.consumer.*
import org.apache.kafka.common.serialization.*
import io.confluent.kafka.serializers.KafkaAvroDeserializer
import scala.jdk.CollectionConverters.*
import java.time.Duration

@main def avroReadOurs(topic: String, bootstrap: String, registry: String): Unit =
  val props = new java.util.Properties()
  props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap)
  props.put(ConsumerConfig.GROUP_ID_CONFIG, s"avro-read-ours-${System.nanoTime}")
  props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
  val values = new KafkaAvroDeserializer()
  values.configure(java.util.Map.of("schema.registry.url", registry), false)
  val consumer = new KafkaConsumer[String, AnyRef](props, new StringDeserializer, values.asInstanceOf[Deserializer[AnyRef]])
  consumer.subscribe(java.util.List.of(topic))
  for _ <- 1 to 10 do
    for r <- consumer.poll(Duration.ofSeconds(1)).asScala do println(s"${r.offset}: ${r.key} -> ${r.value}")
  consumer.close()
