//> using scala 3.6.4
//> using dep org.apache.kafka:kafka-clients:3.9.0
//> using dep com.github.luben:zstd-jni:1.5.6-4
//> using dep org.xerial.snappy:snappy-java:1.1.10.5
//> using dep org.lz4:lz4-java:1.8.0
import org.apache.kafka.common.record.*
import java.nio.ByteBuffer
import scala.jdk.CollectionConverters.*

@main def readOurs(): Unit =
  for line <- scala.io.Source.fromFile("ours.txt").getLines() do
    val Array(_, codec, hex) = line.split(" ")
    val bytes = hex.grouped(2).map(Integer.parseInt(_, 16).toByte).toArray
    val recs = MemoryRecords.readableRecords(ByteBuffer.wrap(bytes))
    for b <- recs.batches().asScala do
      b.ensureValid()
      val rs = b.asScala.map { r =>
        def s(bb: ByteBuffer) = if bb == null then "null" else { val a = new Array[Byte](bb.remaining()); bb.duplicate().get(a); new String(a) }
        s"${r.offset()}@${r.timestamp()} ${s(r.key())}=${s(r.value())} h=${r.headers().map(h => h.key() + ":" + new String(h.value())).mkString(",")}"
      }
      println(s"$codec ok compression=${b.compressionType()} ${rs.mkString(" | ")}")
