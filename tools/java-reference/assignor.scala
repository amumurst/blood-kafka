//> using scala 3.6.4
//> using dep org.apache.kafka:kafka-clients:3.9.0
// Assignor reference: prints each member's assignment as `<assignor> <case> <member> topic:p,p topic:p`,
// for the cases kafka/client/assignor_tests.blood pins. The sticky assignors visit members in hash map
// order, so the tests pin cases whose outcome doesn't depend on that order and check the others for
// balance and stickiness.
import org.apache.kafka.clients.consumer.{ConsumerPartitionAssignor, CooperativeStickyAssignor, RangeAssignor, RoundRobinAssignor, StickyAssignor}
import org.apache.kafka.clients.consumer.ConsumerPartitionAssignor.Subscription
import org.apache.kafka.common.TopicPartition
import java.util.Optional
import scala.jdk.CollectionConverters.*

/// A member: its topics, static instance id, what it owns and the generation it owns it from.
case class M(topics: Seq[String], instance: Option[String] = None, owned: Seq[(String, Int)] = Nil, generation: Int = -1)

def subscription(m: M, userData: java.nio.ByteBuffer): Subscription =
  val s = new Subscription(m.topics.asJava, userData, m.owned.map((t, p) => new TopicPartition(t, p)).asJava, m.generation, Optional.empty[String]())
  s.setGroupInstanceId(Optional.ofNullable(m.instance.orNull))
  s

/// The user data the eager sticky assignor sends for `m` (its previous assignment and generation).
def stickyData(m: M): java.nio.ByteBuffer =
  if m.owned.isEmpty then null
  else
    val a = new StickyAssignor()
    a.onAssignment(new ConsumerPartitionAssignor.Assignment(m.owned.map((t, p) => new TopicPartition(t, p)).asJava),
      new org.apache.kafka.clients.consumer.ConsumerGroupMetadata("g", m.generation, "m", Optional.empty[String]()))
    a.subscriptionUserData(m.topics.toSet.asJava)

def run(name: String, label: String, members: Map[String, M], counts: Map[String, Int]): Unit =
  val jcounts = counts.map((t, n) => t -> Integer.valueOf(n)).asJava
  val result = name match
    case "range" => new RangeAssignor().assign(jcounts, members.map((id, m) => id -> subscription(m, null)).asJava)
    case "roundrobin" => new RoundRobinAssignor().assign(jcounts, members.map((id, m) => id -> subscription(m, null)).asJava)
    case "sticky" => new StickyAssignor().assign(jcounts, members.map((id, m) => id -> subscription(m.copy(owned = Nil), stickyData(m)).tap(_ => ())).asJava)
    case "cooperative-sticky" => new CooperativeStickyAssignor().assign(jcounts, members.map((id, m) => id -> subscription(m, null)).asJava)
  for (id, tps) <- result.asScala.toList.sortBy(_._1) do
    val byTopic = tps.asScala.groupBy(_.topic).toList.sortBy(_._1)
      .map((t, ps) => s"$t:${ps.map(_.partition).sorted.mkString(",")}")
    println(s"$name $label $id ${byTopic.mkString(" ")}".trim)

extension [A](a: A) def tap(f: A => Unit): A = { f(a); a }

@main def assignor(): Unit =
  val mixed = Map(
    "m-b" -> M(Seq("orders", "users")),
    "m-a" -> M(Seq("orders", "users")),
    "s-1" -> M(Seq("orders"), Some("i-1")),
  )
  val mixedCounts = Map("orders" -> 7, "users" -> 2)
  run("range", "mixed", mixed, mixedCounts)
  run("roundrobin", "mixed", mixed, mixedCounts)
  // RoundRobinAssignorTest.testMultipleConsumersMixedTopics
  val rr = Map("c1" -> M(Seq("t1")), "c2" -> M(Seq("t1", "t2")), "c3" -> M(Seq("t1")))
  run("roundrobin", "mixed-topics", rr, Map("t1" -> 3, "t2" -> 2))
  // A third member joins two that own three partitions each (generation 1).
  val joins = Map(
    "c1" -> M(Seq("t"), owned = Seq("t" -> 0, "t" -> 1, "t" -> 2), generation = 1),
    "c2" -> M(Seq("t"), owned = Seq("t" -> 3, "t" -> 4, "t" -> 5), generation = 1),
    "c3" -> M(Seq("t")),
  )
  run("sticky", "third-joins", joins, Map("t" -> 6))
  run("cooperative-sticky", "third-joins", joins, Map("t" -> 6))
  // The second round: the first two gave up what moved and rejoined in generation 2.
  val second = Map(
    "c1" -> M(Seq("t"), owned = Seq("t" -> 0, "t" -> 1), generation = 2),
    "c2" -> M(Seq("t"), owned = Seq("t" -> 3, "t" -> 4), generation = 2),
    "c3" -> M(Seq("t"), generation = 2),
  )
  run("cooperative-sticky", "third-joins-round-2", second, Map("t" -> 6))
  // A member leaves: the other two keep theirs and split its partitions.
  val leaves = Map(
    "c1" -> M(Seq("t"), owned = Seq("t" -> 0, "t" -> 1), generation = 3),
    "c3" -> M(Seq("t"), owned = Seq("t" -> 4, "t" -> 5), generation = 3),
  )
  run("sticky", "one-leaves", leaves, Map("t" -> 6))
  run("cooperative-sticky", "one-leaves", leaves, Map("t" -> 6))
  // Different subscriptions: c1 owns all of t1 and t2, c2 joins for t2 only.
  val general = Map(
    "c1" -> M(Seq("t1", "t2"), owned = Seq("t1" -> 0, "t1" -> 1, "t1" -> 2, "t2" -> 0, "t2" -> 1, "t2" -> 2), generation = 1),
    "c2" -> M(Seq("t2")),
  )
  run("sticky", "general", general, Map("t1" -> 3, "t2" -> 3))
  run("cooperative-sticky", "general", general, Map("t1" -> 3, "t2" -> 3))
  // Two claims of one partition: the newer generation keeps it; one generation's double claim cancels.
  val claims = Map(
    "c1" -> M(Seq("t"), owned = Seq("t" -> 0, "t" -> 1), generation = 4),
    "c2" -> M(Seq("t"), owned = Seq("t" -> 1, "t" -> 2), generation = 3),
  )
  run("cooperative-sticky", "newer-claim", claims, Map("t" -> 4))
  // AbstractStickyAssignorTest.testOneConsumerMultipleTopics and testTwoConsumersOneTopicOnePartition.
  run("sticky", "one-consumer", Map("c" -> M(Seq("t1", "t2"))), Map("t1" -> 1, "t2" -> 2))
  run("sticky", "one-partition", Map("c1" -> M(Seq("t")), "c2" -> M(Seq("t"))), Map("t" -> 1))
