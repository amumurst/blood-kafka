//> using scala 3.6.4
//> using dep org.apache.kafka:kafka-clients:3.9.0
//> using dep com.github.luben:zstd-jni:1.5.6-4
//> using dep org.xerial.snappy:snappy-java:1.1.10.5
//> using dep org.lz4:lz4-java:1.8.0
import org.apache.kafka.common.utils.Utils
import org.apache.kafka.common.record.*
import org.apache.kafka.common.header.internals.RecordHeader
import org.apache.kafka.common.compress.Compression
import java.nio.ByteBuffer

@main def records(): Unit =
  for k <- List("21", "foobar", "a-little-bit-long-string", "abc", "", "k", "key-123") do
    val h = Utils.murmur2(k.getBytes("UTF-8"))
    println(s"murmur2 \"$k\" $h partition12=${Utils.toPositive(h) % 12}")

  def batch(c: Compression): Array[Byte] =
    val buf = ByteBuffer.allocate(4096)
    val b = MemoryRecords.builder(buf, RecordBatch.MAGIC_VALUE_V2, c, TimestampType.CREATE_TIME, 100L, 1700000000000L)
    b.append(1700000000000L, "k1".getBytes, "v1".getBytes)
    b.append(new SimpleRecord(1700000000005L, null: Array[Byte], "v2".getBytes, Array[org.apache.kafka.common.header.Header](new RecordHeader("traceparent", "00-abc".getBytes))))
    b.append(1700000000003L, "k3".getBytes, null)
    val recs = b.build()
    val out = new Array[Byte](recs.sizeInBytes())
    recs.buffer().get(out)
    out
  for (name, c) <- List("none" -> Compression.NONE, "gzip" -> Compression.gzip().build(), "snappy" -> Compression.snappy().build(), "lz4" -> Compression.lz4().build(), "zstd" -> Compression.zstd().build()) do
    println(s"batch-$name " + batch(c).map(b => f"${b & 0xff}%02x").mkString)
