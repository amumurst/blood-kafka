//> using scala 3.6.4
//> using dep org.apache.kafka:kafka-clients:3.9.0
// RangeAssignor reference: prints each member's assignment as `member topic:p,p topic:p`.
import org.apache.kafka.clients.consumer.{ConsumerPartitionAssignor, RangeAssignor}
import scala.jdk.CollectionConverters.*

@main def assignor(): Unit =
  def sub(topics: String*)(instance: Option[String]) =
    val s = new ConsumerPartitionAssignor.Subscription(topics.toList.asJava)
    s.setGroupInstanceId(java.util.Optional.ofNullable(instance.orNull))
    s
  val subs = Map(
    "m-b" -> sub("orders", "users")(None),
    "m-a" -> sub("orders", "users")(None),
    "s-1" -> sub("orders")(Some("i-1")),
  ).asJava
  val counts = Map("orders" -> Integer.valueOf(7), "users" -> Integer.valueOf(2)).asJava
  val result = new RangeAssignor().assign(counts, subs).asScala
  for (m, tps) <- result.toList.sortBy(_._1) do
    val byTopic = tps.asScala.groupBy(_.topic).toList.sortBy(_._1)
      .map((t, ps) => s"$t:${ps.map(_.partition).sorted.mkString(",")}")
    println(s"range $m ${byTopic.mkString(" ")}")
