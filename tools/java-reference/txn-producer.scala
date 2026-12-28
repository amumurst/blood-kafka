//> using scala 3.6.4
//> using dep org.apache.kafka:kafka-clients:3.9.0
// Writes committed and aborted transactions to `it-txn` for the read_committed integration test:
// committed [c1, c2], aborted [a1], committed [c3].
import org.apache.kafka.clients.producer.*
import java.util.Properties

@main def txnProducer(bootstrap: String = "localhost:9092"): Unit =
  val props = new Properties()
  props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap)
  props.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "blood-kafka-it")
  props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer")
  props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer")
  val p = new KafkaProducer[String, String](props)
  p.initTransactions()
  def txn(values: List[String], commit: Boolean): Unit =
    p.beginTransaction()
    values.foreach(v => p.send(new ProducerRecord("it-txn", "txn", v)).get())
    if commit then p.commitTransaction() else p.abortTransaction()
  txn(List("c1", "c2"), commit = true)
  txn(List("a1"), commit = false)
  txn(List("c3"), commit = true)
  p.close()
  println("wrote it-txn")
