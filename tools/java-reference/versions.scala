//> using scala 3.6.4
//> using dep org.apache.kafka:kafka-clients:4.0.0
// Every version of every request and response this client speaks, as the Java client writes them.
// Writes kafka/protocol/java_vectors_tests.blood: one function per message, version `min` first.
//   scala tools/java-reference/versions.scala -- kafka/protocol/java_vectors_tests.blood
import org.apache.kafka.common.message.*
import org.apache.kafka.common.protocol.*
import org.apache.kafka.common.record.MemoryRecords
import org.apache.kafka.common.Uuid
import java.nio.ByteBuffer
import scala.jdk.CollectionConverters.*

def ser(m: Message, v: Short): Array[Byte] =
  val cache = new ObjectSerializationCache
  val size = m.size(cache, v)
  val buf = ByteBuffer.allocate(size)
  m.write(new ByteBufferAccessor(buf), cache, v)
  buf.array
def hex(a: Array[Byte]) = a.map(b => f"${b & 0xff}%02x").mkString

/// A whole request frame: size, header (v1 or v2, as the API and version want) and body.
def req(key: ApiKeys, v: Int, body: Message): Array[Byte] =
  val h = new RequestHeaderData().setRequestApiKey(key.id).setRequestApiVersion(v.toShort).setCorrelationId(7).setClientId("app")
  val b = ser(h, key.requestHeaderVersion(v.toShort)) ++ ser(body, v.toShort)
  ByteBuffer.allocate(4).putInt(b.length).array ++ b

/// A response body, without its header.
def resp(v: Int, body: Message): Array[Byte] = ser(body, v.toShort)

val out = new StringBuilder
def emit(name: String, versions: Range)(f: Int => Array[Byte]): Unit =
  out ++= s"/// $name, versions ${versions.head} to ${versions.last}.\nfn java_$name() -> Vec<str> {\n    [\n"
  for v <- versions do out ++= s"        \"${hex(f(v))}\",\n"
  out ++= "    ]\n}\n\n"

def ints(xs: Int*) = xs.map(Integer.valueOf).asJava
val recs = Array[Byte](1, 2, 3)
def records = MemoryRecords.readableRecords(ByteBuffer.wrap(recs))
val topicId = new Uuid(0x0102030405060708L, 0x090a0b0c0d0e0f10L)
val sub = Array[Byte](0, 0, 0, 0, 0, 1, 0, 6, 'o', 'r', 'd', 'e', 'r', 's', -1, -1, -1, -1)
// A consumer assignment: version 0, orders partitions 0 and 1, no user data.
val asg = Array[Byte](0, 0, 0, 0, 0, 1, 0, 6, 'o', 'r', 'd', 'e', 'r', 's', 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 1, -1, -1, -1, -1)

@main def versions(path: String): Unit =
  emit("api_versions_req", 0 to 3) { v =>
    val d = new ApiVersionsRequestData()
    if v >= 3 then d.setClientSoftwareName("blood-kafka").setClientSoftwareVersion("0.1.0")
    req(ApiKeys.API_VERSIONS, v, d)
  }
  emit("api_versions_resp", 0 to 3) { v =>
    val keys = new ApiVersionsResponseData.ApiVersionCollection()
    keys.add(new ApiVersionsResponseData.ApiVersion().setApiKey(0).setMinVersion(3).setMaxVersion(9))
    keys.add(new ApiVersionsResponseData.ApiVersion().setApiKey(18).setMinVersion(0).setMaxVersion(3))
    val d = new ApiVersionsResponseData().setErrorCode(0).setApiKeys(keys)
    if v >= 1 then d.setThrottleTimeMs(4)
    resp(v, d)
  }

  emit("metadata_req", 7 to 10) { v =>
    req(ApiKeys.METADATA, v, new MetadataRequestData()
      .setTopics(List(new MetadataRequestData.MetadataRequestTopic().setName("orders")).asJava)
      .setAllowAutoTopicCreation(true))
  }
  emit("metadata_resp", 7 to 10) { v =>
    val brokers = new MetadataResponseData.MetadataResponseBrokerCollection()
    brokers.add(new MetadataResponseData.MetadataResponseBroker().setNodeId(1).setHost("b1").setPort(9092).setRack(null))
    brokers.add(new MetadataResponseData.MetadataResponseBroker().setNodeId(2).setHost("b2").setPort(9093).setRack("rack-a"))
    val parts = List(
      new MetadataResponseData.MetadataResponsePartition().setErrorCode(0).setPartitionIndex(0).setLeaderId(1).setLeaderEpoch(5)
        .setReplicaNodes(ints(1, 2)).setIsrNodes(ints(1, 2)).setOfflineReplicas(ints()),
      new MetadataResponseData.MetadataResponsePartition().setErrorCode(0).setPartitionIndex(1).setLeaderId(2).setLeaderEpoch(7)
        .setReplicaNodes(ints(2, 1)).setIsrNodes(ints(2)).setOfflineReplicas(ints(1)),
    ).asJava
    val topics = new MetadataResponseData.MetadataResponseTopicCollection()
    topics.add(new MetadataResponseData.MetadataResponseTopic().setErrorCode(0).setName("orders").setTopicId(topicId).setIsInternal(false).setPartitions(parts))
    resp(v, new MetadataResponseData().setThrottleTimeMs(0).setBrokers(brokers).setClusterId("c1").setControllerId(1).setTopics(topics))
  }

  emit("produce_req", 7 to 9) { v =>
    req(ApiKeys.PRODUCE, v, new ProduceRequestData().setAcks(-1).setTimeoutMs(30000).setTransactionalId("tx")
      .setTopicData(new ProduceRequestData.TopicProduceDataCollection(List(
        new ProduceRequestData.TopicProduceData().setName("orders").setPartitionData(List(
          new ProduceRequestData.PartitionProduceData().setIndex(2).setRecords(records)).asJava)).asJava.iterator())))
  }
  emit("produce_resp", 7 to 9) { v =>
    val failed = new ProduceResponseData.PartitionProduceResponse().setIndex(3).setErrorCode(6).setBaseOffset(-1).setLogStartOffset(-1)
    if v >= 8 then failed.setErrorMessage("not leader")
      .setRecordErrors(List(new ProduceResponseData.BatchIndexAndErrorMessage().setBatchIndex(1).setBatchIndexErrorMessage("bad")).asJava)
    val d = new ProduceResponseData().setThrottleTimeMs(5)
    d.responses().add(new ProduceResponseData.TopicProduceResponse().setName("orders").setPartitionResponses(List(
      new ProduceResponseData.PartitionProduceResponse().setIndex(2).setErrorCode(0).setBaseOffset(42).setLogAppendTimeMs(-1).setLogStartOffset(0),
      failed,
    ).asJava))
    resp(v, d)
  }

  emit("list_offsets_req", 4 to 6) { v =>
    req(ApiKeys.LIST_OFFSETS, v, new ListOffsetsRequestData().setReplicaId(-1).setIsolationLevel(1).setTopics(List(
      new ListOffsetsRequestData.ListOffsetsTopic().setName("orders").setPartitions(List(
        new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(0).setCurrentLeaderEpoch(-1).setTimestamp(-2),
        new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(1).setCurrentLeaderEpoch(4).setTimestamp(-1),
      ).asJava)).asJava))
  }
  emit("list_offsets_resp", 4 to 6) { v =>
    resp(v, new ListOffsetsResponseData().setThrottleTimeMs(0).setTopics(List(
      new ListOffsetsResponseData.ListOffsetsTopicResponse().setName("orders").setPartitions(List(
        new ListOffsetsResponseData.ListOffsetsPartitionResponse().setPartitionIndex(0).setErrorCode(0).setTimestamp(-1).setOffset(5).setLeaderEpoch(3),
      ).asJava)).asJava))
  }

  emit("fetch_req", 10 to 12) { v =>
    val d = new FetchRequestData().setReplicaId(-1).setMaxWaitMs(500).setMinBytes(1).setMaxBytes(52428800)
      .setIsolationLevel(1).setSessionId(0).setSessionEpoch(-1).setTopics(List(
        new FetchRequestData.FetchTopic().setTopic("orders").setPartitions(List(
          new FetchRequestData.FetchPartition().setPartition(0).setCurrentLeaderEpoch(2).setFetchOffset(7)
            .setLogStartOffset(-1).setPartitionMaxBytes(1048576)
        ).asJava)).asJava)
    if v >= 11 then d.setRackId("")
    req(ApiKeys.FETCH, v, d)
  }
  emit("fetch_resp", 10 to 12) { v =>
    val p = new FetchResponseData.PartitionData().setPartitionIndex(0).setErrorCode(0).setHighWatermark(10).setLastStableOffset(8)
      .setLogStartOffset(0).setAbortedTransactions(List(new FetchResponseData.AbortedTransaction().setProducerId(4242).setFirstOffset(6)).asJava)
      .setRecords(records)
    if v >= 11 then p.setPreferredReadReplica(-1)
    resp(v, new FetchResponseData().setThrottleTimeMs(0).setErrorCode(0).setSessionId(0).setResponses(List(
      new FetchResponseData.FetchableTopicResponse().setTopic("orders").setPartitions(List(p).asJava)).asJava))
  }

  emit("offset_commit_req", 6 to 9) { v =>
    val d = new OffsetCommitRequestData().setGroupId("my-group").setGenerationIdOrMemberEpoch(3)
      .setMemberId("m-1").setTopics(List(new OffsetCommitRequestData.OffsetCommitRequestTopic().setName("orders").setPartitions(List(
        new OffsetCommitRequestData.OffsetCommitRequestPartition().setPartitionIndex(0).setCommittedOffset(100).setCommittedLeaderEpoch(-1).setCommittedMetadata(null)
      ).asJava)).asJava)
    if v >= 7 then d.setGroupInstanceId("i-1")
    req(ApiKeys.OFFSET_COMMIT, v, d)
  }
  emit("offset_commit_resp", 6 to 9) { v =>
    resp(v, new OffsetCommitResponseData().setThrottleTimeMs(0).setTopics(List(
      new OffsetCommitResponseData.OffsetCommitResponseTopic().setName("orders").setPartitions(List(
        new OffsetCommitResponseData.OffsetCommitResponsePartition().setPartitionIndex(0).setErrorCode(0),
        new OffsetCommitResponseData.OffsetCommitResponsePartition().setPartitionIndex(1).setErrorCode(22)).asJava)).asJava))
  }

  emit("offset_fetch_req", 5 to 6) { v =>
    req(ApiKeys.OFFSET_FETCH, v, new OffsetFetchRequestData().setGroupId("my-group").setTopics(List(
      new OffsetFetchRequestData.OffsetFetchRequestTopic().setName("orders").setPartitionIndexes(ints(0, 1))).asJava))
  }
  emit("offset_fetch_resp", 5 to 6) { v =>
    resp(v, new OffsetFetchResponseData().setThrottleTimeMs(0).setErrorCode(0).setTopics(List(
      new OffsetFetchResponseData.OffsetFetchResponseTopic().setName("orders").setPartitions(List(
        new OffsetFetchResponseData.OffsetFetchResponsePartition().setPartitionIndex(0).setCommittedOffset(100).setCommittedLeaderEpoch(2).setMetadata("m"),
        new OffsetFetchResponseData.OffsetFetchResponsePartition().setPartitionIndex(1).setCommittedOffset(-1).setCommittedLeaderEpoch(-1).setMetadata(null),
      ).asJava)).asJava))
  }

  emit("find_coordinator_req", 2 to 3) { v =>
    req(ApiKeys.FIND_COORDINATOR, v, new FindCoordinatorRequestData().setKey("my-group").setKeyType(1))
  }
  emit("find_coordinator_resp", 2 to 3) { v =>
    resp(v, new FindCoordinatorResponseData().setThrottleTimeMs(0).setErrorCode(15).setErrorMessage("loading")
      .setNodeId(1).setHost("b1").setPort(9092))
  }

  emit("join_group_req", 3 to 6) { v =>
    val d = new JoinGroupRequestData().setGroupId("my-group").setSessionTimeoutMs(45000)
      .setRebalanceTimeoutMs(300000).setMemberId("").setProtocolType("consumer")
      .setProtocols(new JoinGroupRequestData.JoinGroupRequestProtocolCollection(List(
        new JoinGroupRequestData.JoinGroupRequestProtocol().setName("range").setMetadata(sub)).asJava.iterator()))
    if v >= 5 then d.setGroupInstanceId("i-1")
    req(ApiKeys.JOIN_GROUP, v, d)
  }
  emit("join_group_resp", 3 to 6) { v =>
    val second = new JoinGroupResponseData.JoinGroupResponseMember().setMemberId("m-2").setMetadata(sub)
    if v >= 5 then second.setGroupInstanceId("i-2")
    resp(v, new JoinGroupResponseData().setThrottleTimeMs(0).setErrorCode(0).setGenerationId(3)
      .setProtocolName("range").setLeader("m-1").setMemberId("m-1").setMembers(List(
        new JoinGroupResponseData.JoinGroupResponseMember().setMemberId("m-1").setMetadata(sub), second).asJava))
  }

  emit("sync_group_req", 2 to 5) { v =>
    val d = new SyncGroupRequestData().setGroupId("my-group").setGenerationId(3).setMemberId("m-1")
      .setAssignments(List(new SyncGroupRequestData.SyncGroupRequestAssignment().setMemberId("m-1").setAssignment(Array[Byte](9))).asJava)
    if v >= 3 then d.setGroupInstanceId("i-1")
    if v >= 5 then d.setProtocolType("consumer").setProtocolName("range")
    req(ApiKeys.SYNC_GROUP, v, d)
  }
  emit("sync_group_resp", 2 to 5) { v =>
    val d = new SyncGroupResponseData().setThrottleTimeMs(0).setErrorCode(0).setAssignment(Array[Byte](9, 8))
    if v >= 5 then d.setProtocolType("consumer").setProtocolName("range")
    resp(v, d)
  }

  emit("heartbeat_req", 2 to 4) { v =>
    val d = new HeartbeatRequestData().setGroupId("my-group").setGenerationId(3).setMemberId("m-1")
    if v >= 3 then d.setGroupInstanceId("i-1")
    req(ApiKeys.HEARTBEAT, v, d)
  }
  emit("heartbeat_resp", 2 to 4) { v => resp(v, new HeartbeatResponseData().setThrottleTimeMs(0).setErrorCode(27)) }

  emit("leave_group_req", 2 to 5) { v =>
    val d = new LeaveGroupRequestData().setGroupId("my-group")
    if v < 3 then d.setMemberId("m-1")
    else
      val m = new LeaveGroupRequestData.MemberIdentity().setMemberId("m-1").setGroupInstanceId("i-1")
      if v >= 5 then m.setReason("the consumer is closing")
      d.setMembers(List(m).asJava)
    req(ApiKeys.LEAVE_GROUP, v, d)
  }
  emit("leave_group_resp", 2 to 5) { v =>
    val d = new LeaveGroupResponseData().setThrottleTimeMs(0).setErrorCode(0)
    if v >= 3 then d.setMembers(List(new LeaveGroupResponseData.MemberResponse().setMemberId("m-1").setErrorCode(25)).asJava)
    resp(v, d)
  }
  // What the memory broker answers: no per-member results.
  emit("leave_group_resp_plain", 2 to 5) { v => resp(v, new LeaveGroupResponseData().setThrottleTimeMs(0).setErrorCode(0)) }

  emit("sasl_handshake_req", 1 to 1) { v => req(ApiKeys.SASL_HANDSHAKE, v, new SaslHandshakeRequestData().setMechanism("PLAIN")) }
  emit("sasl_handshake_resp", 1 to 1) { v =>
    resp(v, new SaslHandshakeResponseData().setErrorCode(0).setMechanisms(List("PLAIN", "SCRAM-SHA-256").asJava))
  }
  emit("sasl_authenticate_req", 0 to 2) { v =>
    req(ApiKeys.SASL_AUTHENTICATE, v, new SaslAuthenticateRequestData().setAuthBytes("\u0000u\u0000p".getBytes))
  }
  emit("sasl_authenticate_resp", 0 to 2) { v =>
    val d = new SaslAuthenticateResponseData().setErrorCode(58).setErrorMessage("bad password").setAuthBytes(Array[Byte](1))
    if v >= 1 then d.setSessionLifetimeMs(3600000)
    resp(v, d)
  }

  emit("create_topics_req", 3 to 7) { v =>
    val topics = new CreateTopicsRequestData.CreatableTopicCollection()
    val configs = new CreateTopicsRequestData.CreatableTopicConfigCollection()
    configs.add(new CreateTopicsRequestData.CreatableTopicConfig().setName("cleanup.policy").setValue("compact"))
    topics.add(new CreateTopicsRequestData.CreatableTopic().setName("orders").setNumPartitions(3).setReplicationFactor(1).setConfigs(configs))
    topics.add(new CreateTopicsRequestData.CreatableTopic().setName("users").setNumPartitions(2).setReplicationFactor(2))
    req(ApiKeys.CREATE_TOPICS, v, new CreateTopicsRequestData().setTopics(topics).setTimeoutMs(10000).setValidateOnly(true))
  }
  emit("create_topics_resp", 3 to 7) { v =>
    val results = new CreateTopicsResponseData.CreatableTopicResultCollection()
    val orders = new CreateTopicsResponseData.CreatableTopicResult().setName("orders").setErrorCode(0).setErrorMessage(null)
    val users = new CreateTopicsResponseData.CreatableTopicResult().setName("users").setErrorCode(36).setErrorMessage("Topic 'users' already exists.")
    if v >= 5 then
      orders.setNumPartitions(3).setReplicationFactor(1)
        .setConfigs(List(new CreateTopicsResponseData.CreatableTopicConfigs().setName("cleanup.policy").setValue("compact")
          .setReadOnly(false).setConfigSource(1).setIsSensitive(false)).asJava)
      users.setNumPartitions(-1).setReplicationFactor(-1).setConfigs(null)
    if v >= 7 then orders.setTopicId(new Uuid(0x0102030405060708L, 0x090a0b0c0d0e0f10L))
    results.add(orders)
    results.add(users)
    resp(v, new CreateTopicsResponseData().setThrottleTimeMs(0).setTopics(results))
  }
  // As the memory broker answers: no configs reported back.
  emit("create_topics_resp_served", 3 to 7) { v =>
    val results = new CreateTopicsResponseData.CreatableTopicResultCollection()
    val orders = new CreateTopicsResponseData.CreatableTopicResult().setName("orders").setErrorCode(0).setErrorMessage(null)
    val users = new CreateTopicsResponseData.CreatableTopicResult().setName("users").setErrorCode(36).setErrorMessage("Topic 'users' already exists.")
    if v >= 5 then
      orders.setNumPartitions(3).setReplicationFactor(1).setConfigs(List().asJava)
      users.setNumPartitions(-1).setReplicationFactor(-1).setConfigs(List().asJava)
    if v >= 7 then orders.setTopicId(new Uuid(0x0102030405060708L, 0x090a0b0c0d0e0f10L))
    results.add(orders)
    results.add(users)
    resp(v, new CreateTopicsResponseData().setThrottleTimeMs(0).setTopics(results))
  }

  emit("delete_topics_req", 3 to 6) { v =>
    val d = new DeleteTopicsRequestData().setTimeoutMs(5000)
    if v >= 6 then d.setTopics(List(new DeleteTopicsRequestData.DeleteTopicState().setName("orders")).asJava)
    else d.setTopicNames(List("orders").asJava)
    req(ApiKeys.DELETE_TOPICS, v, d)
  }
  // By id, which only v6 can say.
  emit("delete_topics_by_id_req", 6 to 6) { v =>
    val d = new DeleteTopicsRequestData().setTimeoutMs(5000)
      .setTopics(List(new DeleteTopicsRequestData.DeleteTopicState().setName(null).setTopicId(new Uuid(0x0102030405060708L, 0x090a0b0c0d0e0f10L))).asJava)
    req(ApiKeys.DELETE_TOPICS, v, d)
  }
  emit("delete_topics_resp", 3 to 6) { v =>
    val deleted = new DeleteTopicsResponseData.DeletableTopicResultCollection()
    deleted.add(new DeleteTopicsResponseData.DeletableTopicResult().setName("orders").setErrorCode(0))
    val gone = new DeleteTopicsResponseData.DeletableTopicResult().setName("gone").setErrorCode(3)
    if v >= 5 then gone.setErrorMessage("unknown")
    deleted.add(gone)
    resp(v, new DeleteTopicsResponseData().setThrottleTimeMs(0).setResponses(deleted))
  }

  emit("init_producer_id_req", 1 to 4) { v =>
    val d = new InitProducerIdRequestData().setTransactionalId("tx").setTransactionTimeoutMs(60000)
    if v >= 3 then d.setProducerId(4242L).setProducerEpoch(3)
    req(ApiKeys.INIT_PRODUCER_ID, v, d)
  }
  emit("init_producer_id_resp", 1 to 4) { v =>
    resp(v, new InitProducerIdResponseData().setThrottleTimeMs(0).setErrorCode(0).setProducerId(4242L).setProducerEpoch(4))
  }

  emit("add_partitions_to_txn_req", 1 to 3) { v =>
    val apt = new AddPartitionsToTxnRequestData.AddPartitionsToTxnTopicCollection()
    apt.add(new AddPartitionsToTxnRequestData.AddPartitionsToTxnTopic().setName("orders").setPartitions(java.util.List.of(0, 2)))
    req(ApiKeys.ADD_PARTITIONS_TO_TXN, v, new AddPartitionsToTxnRequestData().setV3AndBelowTransactionalId("tx")
      .setV3AndBelowProducerId(4242L).setV3AndBelowProducerEpoch(3).setV3AndBelowTopics(apt))
  }
  emit("add_partitions_to_txn_resp", 1 to 3) { v =>
    val prs = new AddPartitionsToTxnResponseData.AddPartitionsToTxnPartitionResultCollection()
    prs.add(new AddPartitionsToTxnResponseData.AddPartitionsToTxnPartitionResult().setPartitionIndex(0).setPartitionErrorCode(0))
    prs.add(new AddPartitionsToTxnResponseData.AddPartitionsToTxnPartitionResult().setPartitionIndex(2).setPartitionErrorCode(51))
    val trs = new AddPartitionsToTxnResponseData.AddPartitionsToTxnTopicResultCollection()
    trs.add(new AddPartitionsToTxnResponseData.AddPartitionsToTxnTopicResult().setName("orders").setResultsByPartition(prs))
    resp(v, new AddPartitionsToTxnResponseData().setThrottleTimeMs(0).setResultsByTopicV3AndBelow(trs))
  }
  emit("add_offsets_to_txn_req", 1 to 3) { v =>
    req(ApiKeys.ADD_OFFSETS_TO_TXN, v, new AddOffsetsToTxnRequestData().setTransactionalId("tx").setProducerId(4242L).setProducerEpoch(3).setGroupId("g"))
  }
  emit("add_offsets_to_txn_resp", 1 to 3) { v => resp(v, new AddOffsetsToTxnResponseData().setThrottleTimeMs(0).setErrorCode(51)) }
  emit("end_txn_req", 1 to 3) { v =>
    req(ApiKeys.END_TXN, v, new EndTxnRequestData().setTransactionalId("tx").setProducerId(4242L).setProducerEpoch(3).setCommitted(true))
  }
  emit("end_txn_resp", 1 to 3) { v => resp(v, new EndTxnResponseData().setThrottleTimeMs(0).setErrorCode(47)) }
  emit("txn_offset_commit_req", 2 to 3) { v =>
    val parts = java.util.List.of(new TxnOffsetCommitRequestData.TxnOffsetCommitRequestPartition().setPartitionIndex(1)
      .setCommittedOffset(99L).setCommittedLeaderEpoch(-1).setCommittedMetadata(null))
    val topics = java.util.List.of(new TxnOffsetCommitRequestData.TxnOffsetCommitRequestTopic().setName("orders").setPartitions(parts))
    val d = new TxnOffsetCommitRequestData().setTransactionalId("tx").setGroupId("g").setProducerId(4242L).setProducerEpoch(3).setTopics(topics)
    if v >= 3 then d.setGenerationId(5).setMemberId("m-1").setGroupInstanceId(null)
    req(ApiKeys.TXN_OFFSET_COMMIT, v, d)
  }
  emit("txn_offset_commit_resp", 2 to 3) { v =>
    resp(v, new TxnOffsetCommitResponseData().setThrottleTimeMs(0).setTopics(List(
      new TxnOffsetCommitResponseData.TxnOffsetCommitResponseTopic().setName("orders").setPartitions(List(
        new TxnOffsetCommitResponseData.TxnOffsetCommitResponsePartition().setPartitionIndex(1).setErrorCode(0)).asJava)).asJava))
  }


  // ---- configs and partitions
  emit("describe_configs_req", 2 to 4) { v =>
    val d = new DescribeConfigsRequestData().setIncludeSynonyms(true).setResources(List(
      new DescribeConfigsRequestData.DescribeConfigsResource().setResourceType(2).setResourceName("orders")
        .setConfigurationKeys(List("cleanup.policy", "retention.ms").asJava),
      new DescribeConfigsRequestData.DescribeConfigsResource().setResourceType(4).setResourceName("1").setConfigurationKeys(null),
    ).asJava)
    if v >= 3 then d.setIncludeDocumentation(true)
    req(ApiKeys.DESCRIBE_CONFIGS, v, d)
  }
  emit("describe_configs_resp", 2 to 4) { v =>
    val policy = new DescribeConfigsResponseData.DescribeConfigsResourceResult().setName("cleanup.policy").setValue("compact")
      .setReadOnly(false).setConfigSource(1).setIsSensitive(false).setSynonyms(List(
        new DescribeConfigsResponseData.DescribeConfigsSynonym().setName("cleanup.policy").setValue("compact").setSource(1),
        new DescribeConfigsResponseData.DescribeConfigsSynonym().setName("log.cleanup.policy").setValue("delete").setSource(5),
      ).asJava)
    val retention = new DescribeConfigsResponseData.DescribeConfigsResourceResult().setName("retention.ms").setValue("604800000")
      .setReadOnly(false).setConfigSource(5).setIsSensitive(false).setSynonyms(List().asJava)
    val jaas = new DescribeConfigsResponseData.DescribeConfigsResourceResult().setName("sasl.jaas.config").setValue(null)
      .setReadOnly(true).setConfigSource(4).setIsSensitive(true).setSynonyms(List().asJava)
    if v >= 3 then
      policy.setConfigType(7).setDocumentation("Designates the retention policy to use on old log segments.")
      retention.setConfigType(5).setDocumentation(null)
      jaas.setConfigType(9).setDocumentation(null)
    resp(v, new DescribeConfigsResponseData().setThrottleTimeMs(0).setResults(List(
      new DescribeConfigsResponseData.DescribeConfigsResult().setErrorCode(0).setErrorMessage(null).setResourceType(2)
        .setResourceName("orders").setConfigs(List(policy, retention).asJava),
      new DescribeConfigsResponseData.DescribeConfigsResult().setErrorCode(0).setErrorMessage(null).setResourceType(4)
        .setResourceName("1").setConfigs(List(jaas).asJava),
      new DescribeConfigsResponseData.DescribeConfigsResult().setErrorCode(3).setErrorMessage("unknown").setResourceType(2)
        .setResourceName("gone").setConfigs(List().asJava),
    ).asJava))
  }

  emit("incremental_alter_configs_req", 0 to 1) { v =>
    val orders = new IncrementalAlterConfigsRequestData.AlterableConfigCollection()
    orders.add(new IncrementalAlterConfigsRequestData.AlterableConfig().setName("cleanup.policy").setConfigOperation(0).setValue("compact,delete"))
    orders.add(new IncrementalAlterConfigsRequestData.AlterableConfig().setName("retention.ms").setConfigOperation(1).setValue(null))
    val broker = new IncrementalAlterConfigsRequestData.AlterableConfigCollection()
    broker.add(new IncrementalAlterConfigsRequestData.AlterableConfig().setName("log.cleaner.threads").setConfigOperation(0).setValue("2"))
    val rs = new IncrementalAlterConfigsRequestData.AlterConfigsResourceCollection()
    rs.add(new IncrementalAlterConfigsRequestData.AlterConfigsResource().setResourceType(2).setResourceName("orders").setConfigs(orders))
    rs.add(new IncrementalAlterConfigsRequestData.AlterConfigsResource().setResourceType(4).setResourceName("1").setConfigs(broker))
    req(ApiKeys.INCREMENTAL_ALTER_CONFIGS, v, new IncrementalAlterConfigsRequestData().setResources(rs).setValidateOnly(true))
  }
  emit("incremental_alter_configs_resp", 0 to 1) { v =>
    resp(v, new IncrementalAlterConfigsResponseData().setThrottleTimeMs(0).setResponses(List(
      new IncrementalAlterConfigsResponseData.AlterConfigsResourceResponse().setErrorCode(0).setErrorMessage(null).setResourceType(2).setResourceName("orders"),
      new IncrementalAlterConfigsResponseData.AlterConfigsResourceResponse().setErrorCode(40).setErrorMessage("bad value").setResourceType(4).setResourceName("1"),
    ).asJava))
  }

  emit("create_partitions_req", 1 to 3) { v =>
    val ts = new CreatePartitionsRequestData.CreatePartitionsTopicCollection()
    ts.add(new CreatePartitionsRequestData.CreatePartitionsTopic().setName("orders").setCount(6).setAssignments(null))
    ts.add(new CreatePartitionsRequestData.CreatePartitionsTopic().setName("users").setCount(4).setAssignments(List(
      new CreatePartitionsRequestData.CreatePartitionsAssignment().setBrokerIds(ints(1, 2)),
      new CreatePartitionsRequestData.CreatePartitionsAssignment().setBrokerIds(ints(2, 3)),
    ).asJava))
    req(ApiKeys.CREATE_PARTITIONS, v, new CreatePartitionsRequestData().setTopics(ts).setTimeoutMs(10000).setValidateOnly(false))
  }
  emit("create_partitions_resp", 1 to 3) { v =>
    resp(v, new CreatePartitionsResponseData().setThrottleTimeMs(0).setResults(List(
      new CreatePartitionsResponseData.CreatePartitionsTopicResult().setName("orders").setErrorCode(0).setErrorMessage(null),
      new CreatePartitionsResponseData.CreatePartitionsTopicResult().setName("users").setErrorCode(37).setErrorMessage("bad count"),
    ).asJava))
  }

  // ---- consumer groups
  emit("list_groups_req", 2 to 4) { v =>
    val d = new ListGroupsRequestData()
    if v >= 4 then d.setStatesFilter(List("Stable", "Empty").asJava)
    req(ApiKeys.LIST_GROUPS, v, d)
  }
  emit("list_groups_resp", 2 to 4) { v =>
    val a = new ListGroupsResponseData.ListedGroup().setGroupId("g1").setProtocolType("consumer")
    val b = new ListGroupsResponseData.ListedGroup().setGroupId("connect-x").setProtocolType("connect")
    if v >= 4 then
      a.setGroupState("Stable")
      b.setGroupState("Empty")
    resp(v, new ListGroupsResponseData().setThrottleTimeMs(0).setErrorCode(0).setGroups(List(a, b).asJava))
  }

  emit("describe_groups_req", 2 to 5) { v =>
    val d = new DescribeGroupsRequestData().setGroups(List("g1", "g2").asJava)
    if v >= 3 then d.setIncludeAuthorizedOperations(true)
    req(ApiKeys.DESCRIBE_GROUPS, v, d)
  }
  emit("describe_groups_resp", 2 to 5) { v =>
    val m = new DescribeGroupsResponseData.DescribedGroupMember().setMemberId("m-1").setClientId("app").setClientHost("/10.0.0.1")
      .setMemberMetadata(sub).setMemberAssignment(asg)
    if v >= 4 then m.setGroupInstanceId("i-1")
    val g1 = new DescribeGroupsResponseData.DescribedGroup().setErrorCode(0).setGroupId("g1").setGroupState("Stable")
      .setProtocolType("consumer").setProtocolData("range").setMembers(List(m).asJava)
    if v >= 3 then g1.setAuthorizedOperations(2296)
    val g2 = new DescribeGroupsResponseData.DescribedGroup().setErrorCode(69).setGroupId("g2").setGroupState("Dead")
      .setProtocolType("").setProtocolData("").setMembers(List().asJava)
    resp(v, new DescribeGroupsResponseData().setThrottleTimeMs(0).setGroups(List(g1, g2).asJava))
  }

  emit("delete_groups_req", 1 to 2) { v =>
    req(ApiKeys.DELETE_GROUPS, v, new DeleteGroupsRequestData().setGroupsNames(List("g1", "g2").asJava))
  }
  emit("delete_groups_resp", 1 to 2) { v =>
    val rs = new DeleteGroupsResponseData.DeletableGroupResultCollection()
    rs.add(new DeleteGroupsResponseData.DeletableGroupResult().setGroupId("g1").setErrorCode(0))
    rs.add(new DeleteGroupsResponseData.DeletableGroupResult().setGroupId("g2").setErrorCode(68))
    resp(v, new DeleteGroupsResponseData().setThrottleTimeMs(0).setResults(rs))
  }

  emit("offset_delete_req", 0 to 0) { v =>
    val ts = new OffsetDeleteRequestData.OffsetDeleteRequestTopicCollection()
    ts.add(new OffsetDeleteRequestData.OffsetDeleteRequestTopic().setName("orders").setPartitions(List(
      new OffsetDeleteRequestData.OffsetDeleteRequestPartition().setPartitionIndex(0),
      new OffsetDeleteRequestData.OffsetDeleteRequestPartition().setPartitionIndex(1),
    ).asJava))
    req(ApiKeys.OFFSET_DELETE, v, new OffsetDeleteRequestData().setGroupId("g1").setTopics(ts))
  }
  emit("offset_delete_resp", 0 to 0) { v =>
    val ps = new OffsetDeleteResponseData.OffsetDeleteResponsePartitionCollection()
    ps.add(new OffsetDeleteResponseData.OffsetDeleteResponsePartition().setPartitionIndex(0).setErrorCode(0))
    ps.add(new OffsetDeleteResponseData.OffsetDeleteResponsePartition().setPartitionIndex(1).setErrorCode(86))
    val ts = new OffsetDeleteResponseData.OffsetDeleteResponseTopicCollection()
    ts.add(new OffsetDeleteResponseData.OffsetDeleteResponseTopic().setName("orders").setPartitions(ps))
    resp(v, new OffsetDeleteResponseData().setErrorCode(0).setThrottleTimeMs(0).setTopics(ts))
  }

  // ---- ACLs
  emit("describe_acls_req", 1 to 3) { v =>
    req(ApiKeys.DESCRIBE_ACLS, v, new DescribeAclsRequestData().setResourceTypeFilter(2).setResourceNameFilter("orders")
      .setPatternTypeFilter(1).setPrincipalFilter("User:alice").setHostFilter(null).setOperation(1).setPermissionType(3))
  }
  emit("describe_acls_resp", 1 to 3) { v =>
    resp(v, new DescribeAclsResponseData().setThrottleTimeMs(0).setErrorCode(0).setErrorMessage(null).setResources(List(
      new DescribeAclsResponseData.DescribeAclsResource().setResourceType(2).setResourceName("orders").setPatternType(3).setAcls(List(
        new DescribeAclsResponseData.AclDescription().setPrincipal("User:alice").setHost("*").setOperation(3).setPermissionType(3),
        new DescribeAclsResponseData.AclDescription().setPrincipal("User:bob").setHost("10.0.0.1").setOperation(4).setPermissionType(2),
      ).asJava),
      new DescribeAclsResponseData.DescribeAclsResource().setResourceType(3).setResourceName("app-").setPatternType(4).setAcls(List(
        new DescribeAclsResponseData.AclDescription().setPrincipal("User:alice").setHost("*").setOperation(3).setPermissionType(3),
      ).asJava),
    ).asJava))
  }
  emit("create_acls_req", 1 to 3) { v =>
    req(ApiKeys.CREATE_ACLS, v, new CreateAclsRequestData().setCreations(List(
      new CreateAclsRequestData.AclCreation().setResourceType(2).setResourceName("orders").setResourcePatternType(3)
        .setPrincipal("User:alice").setHost("*").setOperation(3).setPermissionType(3),
      new CreateAclsRequestData.AclCreation().setResourceType(3).setResourceName("app-").setResourcePatternType(4)
        .setPrincipal("User:alice").setHost("*").setOperation(3).setPermissionType(3),
    ).asJava))
  }
  emit("create_acls_resp", 1 to 3) { v =>
    resp(v, new CreateAclsResponseData().setThrottleTimeMs(0).setResults(List(
      new CreateAclsResponseData.AclCreationResult().setErrorCode(0).setErrorMessage(null),
      new CreateAclsResponseData.AclCreationResult().setErrorCode(54).setErrorMessage("No Authorizer is configured."),
    ).asJava))
  }
  emit("delete_acls_req", 1 to 3) { v =>
    req(ApiKeys.DELETE_ACLS, v, new DeleteAclsRequestData().setFilters(List(
      new DeleteAclsRequestData.DeleteAclsFilter().setResourceTypeFilter(2).setResourceNameFilter("orders").setPatternTypeFilter(3)
        .setPrincipalFilter("User:alice").setHostFilter(null).setOperation(1).setPermissionType(1),
      new DeleteAclsRequestData.DeleteAclsFilter().setResourceTypeFilter(1).setResourceNameFilter(null).setPatternTypeFilter(1)
        .setPrincipalFilter(null).setHostFilter(null).setOperation(1).setPermissionType(1),
    ).asJava))
  }
  emit("delete_acls_resp", 1 to 3) { v =>
    resp(v, new DeleteAclsResponseData().setThrottleTimeMs(0).setFilterResults(List(
      new DeleteAclsResponseData.DeleteAclsFilterResult().setErrorCode(0).setErrorMessage(null).setMatchingAcls(List(
        new DeleteAclsResponseData.DeleteAclsMatchingAcl().setErrorCode(0).setErrorMessage(null).setResourceType(2)
          .setResourceName("orders").setPatternType(3).setPrincipal("User:alice").setHost("*").setOperation(3).setPermissionType(3),
      ).asJava),
      new DeleteAclsResponseData.DeleteAclsFilterResult().setErrorCode(54).setErrorMessage("No Authorizer is configured.").setMatchingAcls(List().asJava),
    ).asJava))
  }

  emit("consumer_group_heartbeat_req", 1 to 1) { v =>
    val tps = List(new ConsumerGroupHeartbeatRequestData.TopicPartitions().setTopicId(topicId).setPartitions(ints(0, 2))).asJava
    req(ApiKeys.CONSUMER_GROUP_HEARTBEAT, v, new ConsumerGroupHeartbeatRequestData().setGroupId("my-group").setMemberId("m-1")
      .setMemberEpoch(4).setInstanceId("i-1").setRackId("rack-a").setRebalanceTimeoutMs(300000)
      .setSubscribedTopicNames(List("orders").asJava).setSubscribedTopicRegex("ord.*").setServerAssignor("uniform").setTopicPartitions(tps))
  }
  emit("consumer_group_heartbeat_join_req", 1 to 1) { v =>
    req(ApiKeys.CONSUMER_GROUP_HEARTBEAT, v, new ConsumerGroupHeartbeatRequestData().setGroupId("my-group").setMemberId("m-1")
      .setMemberEpoch(0).setRebalanceTimeoutMs(300000).setSubscribedTopicNames(List("orders").asJava)
      .setTopicPartitions(java.util.List.of()))
  }
  emit("consumer_group_heartbeat_resp", 1 to 1) { v =>
    val tps = List(new ConsumerGroupHeartbeatResponseData.TopicPartitions().setTopicId(topicId).setPartitions(ints(1, 3))).asJava
    resp(v, new ConsumerGroupHeartbeatResponseData().setThrottleTimeMs(0).setErrorCode(0).setMemberId("m-1").setMemberEpoch(5)
      .setHeartbeatIntervalMs(5000).setAssignment(new ConsumerGroupHeartbeatResponseData.Assignment().setTopicPartitions(tps)))
  }
  emit("consumer_group_heartbeat_fenced_resp", 1 to 1) { v =>
    resp(v, new ConsumerGroupHeartbeatResponseData().setThrottleTimeMs(0).setErrorCode(110).setErrorMessage("fenced")
      .setMemberEpoch(-1).setHeartbeatIntervalMs(0))
  }
  emit("consumer_group_describe_req", 0 to 1) { v =>
    req(ApiKeys.CONSUMER_GROUP_DESCRIBE, v, new ConsumerGroupDescribeRequestData().setGroupIds(List("my-group").asJava).setIncludeAuthorizedOperations(false))
  }
  emit("consumer_group_describe_resp", 0 to 1) { v =>
    def tps(ps: Int*) = new ConsumerGroupDescribeResponseData.Assignment().setTopicPartitions(List(
      new ConsumerGroupDescribeResponseData.TopicPartitions().setTopicId(topicId).setTopicName("orders").setPartitions(ints(ps*))).asJava)
    val m = new ConsumerGroupDescribeResponseData.Member().setMemberId("m-1").setInstanceId(null).setRackId("rack-a").setMemberEpoch(5)
      .setClientId("app").setClientHost("/127.0.0.1").setSubscribedTopicNames(List("orders").asJava).setSubscribedTopicRegex(null)
      .setAssignment(tps(0, 1)).setTargetAssignment(tps(1))
    if v >= 1 then m.setMemberType(1)
    resp(v, new ConsumerGroupDescribeResponseData().setThrottleTimeMs(0).setGroups(List(
      new ConsumerGroupDescribeResponseData.DescribedGroup().setErrorCode(0).setGroupId("my-group").setGroupState("Reconciling")
        .setGroupEpoch(6).setAssignmentEpoch(6).setAssignorName("uniform").setMembers(List(m).asJava)).asJava))
  }

  val header = "namespace kafka.protocol\n\n// Generated by tools/java-reference/versions.scala from org.apache.kafka:kafka-clients 4.0.0: every\n// version of every message this client speaks, as hex, the oldest version first. Don't edit by hand.\n\n"
  java.nio.file.Files.writeString(java.nio.file.Path.of(path), header + out.toString.stripSuffix("\n"))
