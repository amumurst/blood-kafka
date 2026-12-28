//> using scala 3.6.4
//> using dep org.apache.kafka:kafka-clients:3.9.0
import org.apache.kafka.common.message.*
import org.apache.kafka.common.protocol.*
import java.nio.ByteBuffer
import scala.jdk.CollectionConverters.*

def ser(m: Message, v: Short): Array[Byte] =
  val cache = new ObjectSerializationCache
  val size = m.size(cache, v)
  val buf = ByteBuffer.allocate(size)
  m.write(new ByteBufferAccessor(buf), cache, v)
  buf.array
def hex(a: Array[Byte]) = a.map(b => f"${b & 0xff}%02x").mkString
def header(key: Short, v: Short, corr: Int) =
  ser(new RequestHeaderData().setRequestApiKey(key).setRequestApiVersion(v).setCorrelationId(corr).setClientId("app"), 2.toShort)
def req(key: Short, v: Short, corr: Int, body: Message) =
  val b = header(key, v, corr) ++ ser(body, v)
  ByteBuffer.allocate(4).putInt(b.length).array ++ b
def out(name: String, a: Array[Byte]) = println(s"$name ${hex(a)}")

@main def msgs(): Unit =
  out("api_versions_req", req(18, 3, 7, new ApiVersionsRequestData().setClientSoftwareName("blood-kafka").setClientSoftwareVersion("0.1.0")))
  val keys = new ApiVersionsResponseData.ApiVersionCollection()
  keys.add(new ApiVersionsResponseData.ApiVersion().setApiKey(0).setMinVersion(0).setMaxVersion(9))
  keys.add(new ApiVersionsResponseData.ApiVersion().setApiKey(3).setMinVersion(0).setMaxVersion(12))
  out("api_versions_resp", ser(new ApiVersionsResponseData().setErrorCode(0).setApiKeys(keys).setThrottleTimeMs(0), 3))

  out("metadata_req", req(3, 9, 8, new MetadataRequestData()
    .setTopics(List(new MetadataRequestData.MetadataRequestTopic().setName("orders")).asJava)
    .setAllowAutoTopicCreation(false)))
  val brokers = new MetadataResponseData.MetadataResponseBrokerCollection()
  brokers.add(new MetadataResponseData.MetadataResponseBroker().setNodeId(1).setHost("b1").setPort(9092).setRack(null))
  brokers.add(new MetadataResponseData.MetadataResponseBroker().setNodeId(2).setHost("b2").setPort(9093).setRack("rack-a"))
  def ints(xs: Int*) = xs.map(Integer.valueOf).asJava
  val parts = List(
    new MetadataResponseData.MetadataResponsePartition().setErrorCode(0).setPartitionIndex(0).setLeaderId(1).setLeaderEpoch(5)
      .setReplicaNodes(ints(1, 2)).setIsrNodes(ints(1, 2)).setOfflineReplicas(ints()),
    new MetadataResponseData.MetadataResponsePartition().setErrorCode(0).setPartitionIndex(1).setLeaderId(2).setLeaderEpoch(7)
      .setReplicaNodes(ints(2, 1)).setIsrNodes(ints(2)).setOfflineReplicas(ints(1)),
  ).asJava
  val topics = new MetadataResponseData.MetadataResponseTopicCollection()
  topics.add(new MetadataResponseData.MetadataResponseTopic().setErrorCode(0).setName("orders").setIsInternal(false).setPartitions(parts))
  out("metadata_resp", ser(new MetadataResponseData().setThrottleTimeMs(0).setBrokers(brokers).setClusterId("c1").setControllerId(1).setTopics(topics), 9))
