//> using scala 3.6.4
// One Kafka release's ApiVersions ranges, from the ApiKeys of its kafka-clients jar (the broker of the same
// release offers the same ranges, without unstable versions). There is no `using dep`: tools/java-reference/
// api-ranges.sh runs this once per release with `--dep org.apache.kafka:kafka-clients:VERSION` and writes
// kafka/memory/kafka_versions.blood from the output. Prints a Blood function `kafka_<major>_<minor>_versions`.
import org.apache.kafka.common.protocol.ApiKeys
import org.apache.kafka.common.utils.AppInfoParser

// The APIs the memory broker serves (memory_versions in kafka/memory/broker.blood), as its constants.
val served = List(
  0 -> "PRODUCE", 1 -> "FETCH", 2 -> "LIST_OFFSETS", 3 -> "METADATA", 8 -> "OFFSET_COMMIT", 9 -> "OFFSET_FETCH",
  10 -> "FIND_COORDINATOR", 11 -> "JOIN_GROUP", 12 -> "HEARTBEAT", 13 -> "LEAVE_GROUP", 14 -> "SYNC_GROUP",
  18 -> "API_VERSIONS", 19 -> "CREATE_TOPICS", 20 -> "DELETE_TOPICS", 22 -> "INIT_PRODUCER_ID",
  24 -> "ADD_PARTITIONS_TO_TXN", 25 -> "ADD_OFFSETS_TO_TXN", 26 -> "END_TXN", 28 -> "TXN_OFFSET_COMMIT",
  15 -> "DESCRIBE_GROUPS", 16 -> "LIST_GROUPS", 29 -> "DESCRIBE_ACLS", 30 -> "CREATE_ACLS", 31 -> "DELETE_ACLS",
  32 -> "DESCRIBE_CONFIGS", 37 -> "CREATE_PARTITIONS", 42 -> "DELETE_GROUPS", 44 -> "INCREMENTAL_ALTER_CONFIGS",
  47 -> "OFFSET_DELETE",
  68 -> "CONSUMER_GROUP_HEARTBEAT", 69 -> "CONSUMER_GROUP_DESCRIBE",
)

// The newest stable version: latestVersion(false) where unstable versions exist (3.x), else latestVersion().
def latest(k: ApiKeys): Short =
  try k.getClass.getMethod("latestVersion", classOf[Boolean]).invoke(k, java.lang.Boolean.FALSE).asInstanceOf[Short]
  catch case _: NoSuchMethodException => k.latestVersion()

@main def apiRanges(): Unit =
  val version = AppInfoParser.getVersion
  val Array(major, minor) = version.split('.').take(2)
  println(s"/// Kafka $version: the ranges its broker offers for the APIs the memory broker serves.")
  println(s"pub fn kafka_${major}_${minor}_versions() -> Vec<kafka.protocol.ApiVersionRange> {")
  println("    [")
  // A release without the API (IncrementalAlterConfigs before 2.3, OffsetDelete before 2.4, 68 and 69 before 3.x),
  // or with only unstable versions of it, leaves it out.
  for (id, name) <- served if ApiKeys.hasId(id) && latest(ApiKeys.forId(id)) >= ApiKeys.forId(id).oldestVersion do
    val k = ApiKeys.forId(id)
    println(s"        kafka.protocol.ApiVersionRange { key: kafka.protocol.$name.key, min: ${k.oldestVersion}, max: ${latest(k)} },")
  println("    ]")
  println("}")
