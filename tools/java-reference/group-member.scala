//> using scala 3.6.4
//> using dep org.apache.kafka:kafka-clients:3.9.0
// A Java consumer-group member for mixed-group tests: joins `group` on `topic`, prints every assignment
// change, and polls for `seconds`. Uses only the range assignor, like blood-kafka.
import org.apache.kafka.clients.consumer.*
import org.apache.kafka.common.TopicPartition
import java.time.Duration
import java.util.Properties
import scala.jdk.CollectionConverters.*

@main def groupMember(bootstrap: String, group: String, topic: String, seconds: Int): Unit =
  val props = new Properties()
  props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap)
  props.put(ConsumerConfig.GROUP_ID_CONFIG, group)
  props.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, classOf[RangeAssignor].getName)
  props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer")
  props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer")
  val c = new KafkaConsumer[String, String](props)
  c.subscribe(List(topic).asJava, new ConsumerRebalanceListener:
    def onPartitionsRevoked(ps: java.util.Collection[TopicPartition]): Unit = println(s"java revoked ${ps.asScala.map(_.partition).toList.sorted.mkString(",")}")
    def onPartitionsAssigned(ps: java.util.Collection[TopicPartition]): Unit = println(s"java assigned ${ps.asScala.map(_.partition).toList.sorted.mkString(",")}")
  )
  val end = System.currentTimeMillis() + seconds * 1000L
  while System.currentTimeMillis() < end do c.poll(Duration.ofMillis(200))
  c.close()
  println("java left")
