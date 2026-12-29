//> using scala 3.6.4
//> using dep org.apache.kafka:kafka-clients:3.9.0
// Writes committed and aborted transactions to `topic` (default `it-txn`) for the read_committed
// integration test: committed [c1, c2], aborted [a1], committed [c3]. The test reads the topic named by
// KAFKA_IT_TXN_TOPIC; tools/it.sh gives each run its own.
import org.apache.kafka.clients.producer.*
import java.util.Properties

@main def txnProducer(bootstrap: String = "localhost:9092", topic: String = "it-txn"): Unit =
  val props = new Properties()
  props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap)
  props.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, s"blood-kafka-it-$topic")
  props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer")
  props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer")
  val p = new KafkaProducer[String, String](props)
  p.initTransactions()
  def txn(values: List[String], commit: Boolean): Unit =
    p.beginTransaction()
    values.foreach(v => p.send(new ProducerRecord(topic, "txn", v)).get())
    if commit then p.commitTransaction() else p.abortTransaction()
  txn(List("c1", "c2"), commit = true)
  txn(List("a1"), commit = false)
  txn(List("c3"), commit = true)
  p.close()
  println(s"wrote $topic")
