//> using scala 3.6.4
//> using dep org.apache.kafka:kafka-clients:3.9.0
// A Java consumer-group member for mixed-group tests: joins `group` on `topic` with `assignor` (`range`,
// `roundrobin`, `sticky` or `cooperative-sticky`), prints every assignment change, and
// polls for `seconds`.
import org.apache.kafka.clients.consumer.*
import org.apache.kafka.common.TopicPartition
import java.time.Duration
import java.util.Properties
import scala.jdk.CollectionConverters.*

@main def groupMember(bootstrap: String, group: String, topic: String, seconds: Int, assignor: String): Unit =
  val strategy = assignor match
    case "range" => classOf[RangeAssignor]
    case "roundrobin" => classOf[RoundRobinAssignor]
    case "sticky" => classOf[StickyAssignor]
    case "cooperative-sticky" => classOf[CooperativeStickyAssignor]
  val props = new Properties()
  props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap)
  props.put(ConsumerConfig.GROUP_ID_CONFIG, group)
  props.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, strategy.getName)
  props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer")
  props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer")
  val c = new KafkaConsumer[String, String](props)
  def show(ps: java.util.Collection[TopicPartition]) = ps.asScala.map(_.partition).toList.sorted.mkString(",")
  c.subscribe(List(topic).asJava, new ConsumerRebalanceListener:
    def onPartitionsRevoked(ps: java.util.Collection[TopicPartition]): Unit = println(s"java revoked ${show(ps)}")
    def onPartitionsAssigned(ps: java.util.Collection[TopicPartition]): Unit = println(s"java assigned ${show(ps)}")
    override def onPartitionsLost(ps: java.util.Collection[TopicPartition]): Unit = println(s"java lost ${show(ps)}")
  )
  val end = System.currentTimeMillis() + seconds * 1000L
  var owned = ""
  while System.currentTimeMillis() < end do
    c.poll(Duration.ofMillis(200))
    val now = show(c.assignment())
    if now != owned then
      println(s"java owns $now")
      owned = now
  println("java closing")
  c.close()
  println("java left")
