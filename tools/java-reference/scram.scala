//> using scala 3.6.4
//> using dep org.apache.kafka:kafka-clients:3.9.0
// SCRAM-SHA-512 vector from Kafka's own formatter, for kafka/client/scram_tests.blood.
import org.apache.kafka.common.security.scram.internals.{ScramFormatter, ScramMechanism}
import org.apache.kafka.common.security.scram.internals.ScramMessages.*
import java.util.Base64

@main def scram() =
  val f = new ScramFormatter(ScramMechanism.SCRAM_SHA_512)
  val clientFirst = new ClientFirstMessage("alice", "fyko+d2lbbFgONRv9qkxdawL", java.util.Map.of())
  val salt = Base64.getDecoder.decode("QSXCR+Q6sek8bf92")
  val serverFirst = new ServerFirstMessage("fyko+d2lbbFgONRv9qkxdawL", "3rfcNHYJY1ZVvWVs7j", salt, 4096)
  val salted = f.saltedPassword("alice-secret", salt, 4096)
  val clientFinal = new ClientFinalMessage("n,,".getBytes, serverFirst.nonce)
  clientFinal.proof(f.clientProof(salted, clientFirst, serverFirst, clientFinal))
  val serverKey = f.serverKey(salted)
  val serverFinal = new ServerFinalMessage(null, f.serverSignature(serverKey, clientFirst, serverFirst, clientFinal))
  println(s"client-first ${new String(clientFirst.toBytes)}")
  println(s"server-first ${new String(serverFirst.toBytes)}")
  println(s"client-final ${new String(clientFinal.toBytes)}")
  println(s"server-final ${new String(serverFinal.toBytes)}")
