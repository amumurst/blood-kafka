//> using scala 3.6.4
//> using dep org.apache.kafka:kafka-clients:3.9.0
// Prints what a Java read_committed consumer sees on a topic, e.g. the transactions written by
// kafka/client/txn_it_tests.blood: scala read-committed.scala -- it-txn-blood localhost:9092
import org.apache.kafka.clients.consumer.*
import org.apache.kafka.common.TopicPartition
import scala.jdk.CollectionConverters.*

@main def readCommitted(topic: String, bootstrap: String): Unit =
  val props = new java.util.Properties()
  props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap)
  props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed")
  props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer")
  props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer")
  val c = new KafkaConsumer[String, String](props)
  val parts = c.partitionsFor(topic).asScala.map(p => new TopicPartition(topic, p.partition)).asJava
  c.assign(parts)
  c.seekToBeginning(parts)
  var idle = 0
  while idle < 3 do
    val got = c.poll(java.time.Duration.ofMillis(500)).asScala
    if got.isEmpty then idle += 1
    got.foreach(r => println(s"p${r.partition}@${r.offset} ${r.value}"))
  c.close()
