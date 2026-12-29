//> using scala 3.6.4
//> using dep org.apache.kafka:kafka-clients:3.9.0
// Protocol requests and responses at the newest versions, printed as `name hex`, for the hand-written
// tests in kafka/protocol/*_tests.blood. Several mains, one per group of messages:
//   scala tools/java-reference/messages.scala --main-class msgs   (also messages2, messages3, admin, producerId, txn)
// Paste a changed value into the test that uses it; tools/check-vectors.sh finds the ones missing.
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
// Header v1 or v2, as the API and version want (SaslHandshake, for one, is never flexible).
def header(key: Short, v: Short, corr: Int) =
  ser(new RequestHeaderData().setRequestApiKey(key).setRequestApiVersion(v).setCorrelationId(corr).setClientId("app"), ApiKeys.forId(key).requestHeaderVersion(v))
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

@main def messages2(): Unit =
  val recs = Array[Byte](1, 2, 3)
  out("produce_req", req(0, 9, 9, new ProduceRequestData().setAcks(-1).setTimeoutMs(30000).setTransactionalId(null)
    .setTopicData(new ProduceRequestData.TopicProduceDataCollection(List(
      new ProduceRequestData.TopicProduceData().setName("orders").setPartitionData(List(
        new ProduceRequestData.PartitionProduceData().setIndex(2).setRecords(org.apache.kafka.common.record.MemoryRecords.readableRecords(ByteBuffer.wrap(recs)))
      ).asJava)).asJava.iterator()))))
  val presp = new ProduceResponseData().setThrottleTimeMs(0)
  presp.responses().add(new ProduceResponseData.TopicProduceResponse().setName("orders").setPartitionResponses(List(
    new ProduceResponseData.PartitionProduceResponse().setIndex(2).setErrorCode(0).setBaseOffset(42).setLogAppendTimeMs(-1).setLogStartOffset(0),
    new ProduceResponseData.PartitionProduceResponse().setIndex(3).setErrorCode(6).setBaseOffset(-1).setErrorMessage("not leader")
      .setRecordErrors(List(new ProduceResponseData.BatchIndexAndErrorMessage().setBatchIndex(1).setBatchIndexErrorMessage("bad")).asJava),
  ).asJava))
  out("produce_resp", ser(presp, 9))

  out("list_offsets_req", req(2, 6, 10, new ListOffsetsRequestData().setReplicaId(-1).setIsolationLevel(0).setTopics(List(
    new ListOffsetsRequestData.ListOffsetsTopic().setName("orders").setPartitions(List(
      new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(0).setTimestamp(-2),
      new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(1).setTimestamp(-1),
    ).asJava)).asJava)))
  out("list_offsets_resp", ser(new ListOffsetsResponseData().setThrottleTimeMs(0).setTopics(List(
    new ListOffsetsResponseData.ListOffsetsTopicResponse().setName("orders").setPartitions(List(
      new ListOffsetsResponseData.ListOffsetsPartitionResponse().setPartitionIndex(0).setErrorCode(0).setTimestamp(-1).setOffset(5).setLeaderEpoch(3),
    ).asJava)).asJava), 6))

  out("fetch_req", req(1, 12, 11, new FetchRequestData().setReplicaId(-1).setMaxWaitMs(500).setMinBytes(1).setMaxBytes(52428800)
    .setIsolationLevel(0).setSessionId(0).setSessionEpoch(-1).setRackId("").setTopics(List(
      new FetchRequestData.FetchTopic().setTopic("orders").setPartitions(List(
        new FetchRequestData.FetchPartition().setPartition(0).setFetchOffset(7).setPartitionMaxBytes(1048576)
      ).asJava)).asJava)))
  out("fetch_resp", ser(new FetchResponseData().setThrottleTimeMs(0).setErrorCode(0).setSessionId(0).setResponses(List(
    new FetchResponseData.FetchableTopicResponse().setTopic("orders").setPartitions(List(
      new FetchResponseData.PartitionData().setPartitionIndex(0).setErrorCode(0).setHighWatermark(10).setLastStableOffset(10)
        .setLogStartOffset(0).setAbortedTransactions(null).setPreferredReadReplica(-1)
        .setRecords(org.apache.kafka.common.record.MemoryRecords.readableRecords(ByteBuffer.wrap(recs)))
    ).asJava)).asJava), 12))

@main def messages3(): Unit =
  import org.apache.kafka.clients.consumer.internals.ConsumerProtocol
  import org.apache.kafka.clients.consumer.ConsumerPartitionAssignor
  import org.apache.kafka.common.TopicPartition
  def bytes(bb: ByteBuffer) = { val a = new Array[Byte](bb.remaining()); bb.get(a); a }
  out("find_coordinator_req", req(10, 3, 12, new FindCoordinatorRequestData().setKey("my-group").setKeyType(0)))
  out("find_coordinator_resp", ser(new FindCoordinatorResponseData().setThrottleTimeMs(0).setErrorCode(0).setErrorMessage(null)
    .setNodeId(1).setHost("b1").setPort(9092), 3))
  val sub = Array[Byte](0, 0, 0, 0, 0, 1, 0, 6, 'o', 'r', 'd', 'e', 'r', 's', -1, -1, -1, -1)
  out("join_group_req", req(11, 6, 13, new JoinGroupRequestData().setGroupId("my-group").setSessionTimeoutMs(45000)
    .setRebalanceTimeoutMs(300000).setMemberId("").setGroupInstanceId(null).setProtocolType("consumer")
    .setProtocols(new JoinGroupRequestData.JoinGroupRequestProtocolCollection(List(
      new JoinGroupRequestData.JoinGroupRequestProtocol().setName("range").setMetadata(sub)).asJava.iterator()))))
  out("join_group_resp", ser(new JoinGroupResponseData().setThrottleTimeMs(0).setErrorCode(0).setGenerationId(3)
    .setProtocolName("range").setLeader("m-1").setMemberId("m-1").setMembers(List(
      new JoinGroupResponseData.JoinGroupResponseMember().setMemberId("m-1").setMetadata(sub),
      new JoinGroupResponseData.JoinGroupResponseMember().setMemberId("m-2").setGroupInstanceId("i-2").setMetadata(sub),
    ).asJava), 6))
  out("sync_group_req", req(14, 4, 14, new SyncGroupRequestData().setGroupId("my-group").setGenerationId(3).setMemberId("m-1")
    .setAssignments(List(new SyncGroupRequestData.SyncGroupRequestAssignment().setMemberId("m-1").setAssignment(Array[Byte](9))).asJava)))
  out("sync_group_resp", ser(new SyncGroupResponseData().setThrottleTimeMs(0).setErrorCode(0).setAssignment(Array[Byte](9, 8)), 4))
  out("heartbeat_req", req(12, 4, 15, new HeartbeatRequestData().setGroupId("my-group").setGenerationId(3).setMemberId("m-1")))
  out("heartbeat_resp", ser(new HeartbeatResponseData().setThrottleTimeMs(0).setErrorCode(27), 4))
  out("leave_group_req", req(13, 4, 16, new LeaveGroupRequestData().setGroupId("my-group").setMembers(List(
    new LeaveGroupRequestData.MemberIdentity().setMemberId("m-1")).asJava)))
  out("leave_group_resp", ser(new LeaveGroupResponseData().setThrottleTimeMs(0).setErrorCode(0).setMembers(List(
    new LeaveGroupResponseData.MemberResponse().setMemberId("m-1").setErrorCode(25)).asJava), 4))
  out("offset_commit_req", req(8, 8, 17, new OffsetCommitRequestData().setGroupId("my-group").setGenerationIdOrMemberEpoch(3)
    .setMemberId("m-1").setTopics(List(new OffsetCommitRequestData.OffsetCommitRequestTopic().setName("orders").setPartitions(List(
      new OffsetCommitRequestData.OffsetCommitRequestPartition().setPartitionIndex(0).setCommittedOffset(100).setCommittedMetadata(null)
    ).asJava)).asJava)))
  out("offset_commit_resp", ser(new OffsetCommitResponseData().setThrottleTimeMs(0).setTopics(List(
    new OffsetCommitResponseData.OffsetCommitResponseTopic().setName("orders").setPartitions(List(
      new OffsetCommitResponseData.OffsetCommitResponsePartition().setPartitionIndex(0).setErrorCode(0)).asJava)).asJava), 8))
  out("offset_fetch_req", req(9, 6, 18, new OffsetFetchRequestData().setGroupId("my-group").setTopics(List(
    new OffsetFetchRequestData.OffsetFetchRequestTopic().setName("orders").setPartitionIndexes(List(Integer.valueOf(0), Integer.valueOf(1)).asJava)).asJava)))
  out("offset_fetch_resp", ser(new OffsetFetchResponseData().setThrottleTimeMs(0).setErrorCode(0).setTopics(List(
    new OffsetFetchResponseData.OffsetFetchResponseTopic().setName("orders").setPartitions(List(
      new OffsetFetchResponseData.OffsetFetchResponsePartition().setPartitionIndex(0).setCommittedOffset(100).setMetadata(""),
      new OffsetFetchResponseData.OffsetFetchResponsePartition().setPartitionIndex(1).setCommittedOffset(-1).setMetadata(""),
    ).asJava)).asJava), 6))
  out("sasl_handshake_req", req(17, 1, 19, new SaslHandshakeRequestData().setMechanism("PLAIN")).patch(10, Nil, 0))
  out("sasl_handshake_resp", ser(new SaslHandshakeResponseData().setErrorCode(0).setMechanisms(List("PLAIN", "SCRAM-SHA-256").asJava), 1))
  out("sasl_auth_req", req(36, 2, 20, new SaslAuthenticateRequestData().setAuthBytes("\u0000u\u0000p".getBytes)))
  out("sasl_auth_resp", ser(new SaslAuthenticateResponseData().setErrorCode(0).setErrorMessage(null).setAuthBytes(Array[Byte]()).setSessionLifetimeMs(3600000), 2))
  val jsub = new ConsumerPartitionAssignor.Subscription(List("orders", "users").asJava, null,
    List(new TopicPartition("orders", 1)).asJava, 4, java.util.Optional.of("rack-a"))
  out("java_subscription_v3", bytes(ConsumerProtocol.serializeSubscription(jsub, 3.toShort)))
  out("java_assignment_v3", bytes(ConsumerProtocol.serializeAssignment(new ConsumerPartitionAssignor.Assignment(
    List(new TopicPartition("orders", 0), new TopicPartition("orders", 2)).asJava), 3.toShort)))
  out("java_subscription_v0", bytes(ConsumerProtocol.serializeSubscription(new ConsumerPartitionAssignor.Subscription(List("orders").asJava), 0.toShort)))
  out("java_assignment_v0", bytes(ConsumerProtocol.serializeAssignment(new ConsumerPartitionAssignor.Assignment(
    List(new TopicPartition("orders", 0), new TopicPartition("orders", 2)).asJava), 0.toShort)))
  // The assignors' user data after an assignment of orders 0 and 2 in generation 5.
  val handed = new ConsumerPartitionAssignor.Assignment(List(new TopicPartition("orders", 0), new TopicPartition("orders", 2)).asJava)
  val groupMeta = new org.apache.kafka.clients.consumer.ConsumerGroupMetadata("g", 5, "m-1", java.util.Optional.empty[String]())
  val sticky = new org.apache.kafka.clients.consumer.StickyAssignor()
  sticky.onAssignment(handed, groupMeta)
  out("java_sticky_user_data", bytes(sticky.subscriptionUserData(Set("orders").asJava)))
  val coop = new org.apache.kafka.clients.consumer.CooperativeStickyAssignor()
  coop.onAssignment(handed, groupMeta)
  out("java_cooperative_user_data", bytes(coop.subscriptionUserData(Set("orders").asJava)))
  // What a cooperative-sticky member owning orders 0 and 2 in generation 5 sends (version 3, no rack).
  out("java_cooperative_subscription", bytes(ConsumerProtocol.serializeSubscription(new ConsumerPartitionAssignor.Subscription(
    List("orders").asJava, coop.subscriptionUserData(Set("orders").asJava), handed.partitions(), 5, java.util.Optional.empty[String]()))))

@main def admin(): Unit =
  val topics = new CreateTopicsRequestData.CreatableTopicCollection()
  val configs = new CreateTopicsRequestData.CreatableTopicConfigCollection()
  configs.add(new CreateTopicsRequestData.CreatableTopicConfig().setName("cleanup.policy").setValue("compact"))
  topics.add(new CreateTopicsRequestData.CreatableTopic().setName("orders").setNumPartitions(3).setReplicationFactor(-1).setConfigs(configs))
  topics.add(new CreateTopicsRequestData.CreatableTopic().setName("users").setNumPartitions(-1).setReplicationFactor(2))
  out("create_topics_req", req(19, 7, 11, new CreateTopicsRequestData().setTopics(topics).setTimeoutMs(10000).setValidateOnly(false)))
  val results = new CreateTopicsResponseData.CreatableTopicResultCollection()
  results.add(new CreateTopicsResponseData.CreatableTopicResult().setName("orders")
    .setTopicId(new org.apache.kafka.common.Uuid(0x0102030405060708L, 0x090a0b0c0d0e0f10L)).setErrorCode(0).setErrorMessage(null)
    .setNumPartitions(3).setReplicationFactor(1)
    .setConfigs(List(new CreateTopicsResponseData.CreatableTopicConfigs().setName("cleanup.policy").setValue("compact")
      .setReadOnly(false).setConfigSource(1).setIsSensitive(false)).asJava))
  results.add(new CreateTopicsResponseData.CreatableTopicResult().setName("users")
    .setTopicId(org.apache.kafka.common.Uuid.ZERO_UUID).setErrorCode(36).setErrorMessage("Topic 'users' already exists.")
    .setNumPartitions(-1).setReplicationFactor(-1).setConfigs(null))
  out("create_topics_resp", ser(new CreateTopicsResponseData().setThrottleTimeMs(0).setTopics(results), 7))
  out("delete_topics_req", req(20, 6, 12, new DeleteTopicsRequestData()
    .setTopics(List(new DeleteTopicsRequestData.DeleteTopicState().setName("orders")).asJava).setTimeoutMs(5000)))
  val deleted = new DeleteTopicsResponseData.DeletableTopicResultCollection()
  deleted.add(new DeleteTopicsResponseData.DeletableTopicResult().setName("orders")
    .setTopicId(org.apache.kafka.common.Uuid.ZERO_UUID).setErrorCode(0).setErrorMessage(null))
  deleted.add(new DeleteTopicsResponseData.DeletableTopicResult().setName("gone")
    .setTopicId(org.apache.kafka.common.Uuid.ZERO_UUID).setErrorCode(3).setErrorMessage("unknown"))
  out("delete_topics_resp", ser(new DeleteTopicsResponseData().setThrottleTimeMs(0).setResponses(deleted), 6))

@main def producerId(): Unit =
  out("init_pid_req", req(22, 4, 13, new InitProducerIdRequestData().setTransactionalId(null).setTransactionTimeoutMs(2147483647).setProducerId(-1L).setProducerEpoch(-1)))
  out("init_pid_resp", ser(new InitProducerIdResponseData().setThrottleTimeMs(0).setErrorCode(0).setProducerId(4242L).setProducerEpoch(3), 4))

@main def txn(): Unit =
  val apt = new AddPartitionsToTxnRequestData.AddPartitionsToTxnTopicCollection()
  apt.add(new AddPartitionsToTxnRequestData.AddPartitionsToTxnTopic().setName("orders").setPartitions(java.util.List.of(0, 2)))
  out("add_parts_req", req(24, 3, 14, new AddPartitionsToTxnRequestData().setV3AndBelowTransactionalId("tx").setV3AndBelowProducerId(4242L).setV3AndBelowProducerEpoch(3).setV3AndBelowTopics(apt)))
  val prs = new AddPartitionsToTxnResponseData.AddPartitionsToTxnPartitionResultCollection()
  prs.add(new AddPartitionsToTxnResponseData.AddPartitionsToTxnPartitionResult().setPartitionIndex(0).setPartitionErrorCode(0))
  prs.add(new AddPartitionsToTxnResponseData.AddPartitionsToTxnPartitionResult().setPartitionIndex(2).setPartitionErrorCode(51))
  val trs = new AddPartitionsToTxnResponseData.AddPartitionsToTxnTopicResultCollection()
  trs.add(new AddPartitionsToTxnResponseData.AddPartitionsToTxnTopicResult().setName("orders").setResultsByPartition(prs))
  out("add_parts_resp", ser(new AddPartitionsToTxnResponseData().setThrottleTimeMs(0).setResultsByTopicV3AndBelow(trs), 3))
  out("add_offsets_req", req(25, 3, 15, new AddOffsetsToTxnRequestData().setTransactionalId("tx").setProducerId(4242L).setProducerEpoch(3).setGroupId("g")))
  out("add_offsets_resp", ser(new AddOffsetsToTxnResponseData().setThrottleTimeMs(0).setErrorCode(51), 3))
  out("end_txn_req", req(26, 3, 16, new EndTxnRequestData().setTransactionalId("tx").setProducerId(4242L).setProducerEpoch(3).setCommitted(true)))
  out("end_txn_resp", ser(new EndTxnResponseData().setThrottleTimeMs(0).setErrorCode(0), 3))
  val parts = java.util.List.of(new TxnOffsetCommitRequestData.TxnOffsetCommitRequestPartition().setPartitionIndex(1).setCommittedOffset(99L).setCommittedLeaderEpoch(-1).setCommittedMetadata(null))
  val topics = java.util.List.of(new TxnOffsetCommitRequestData.TxnOffsetCommitRequestTopic().setName("orders").setPartitions(parts))
  out("txn_offset_req", req(28, 3, 17, new TxnOffsetCommitRequestData().setTransactionalId("tx").setGroupId("g").setProducerId(4242L).setProducerEpoch(3).setGenerationId(5).setMemberId("m-1").setGroupInstanceId(null).setTopics(topics)))
