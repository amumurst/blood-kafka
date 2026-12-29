//> using scala 3.6.4
//> using dep org.apache.kafka:kafka-clients:3.9.0
// SASL/OAUTHBEARER initial responses from Kafka's own formatter, for kafka/client/oauth_tests.blood.
// Prints `name hex` lines.
import org.apache.kafka.common.security.auth.SaslExtensions
import org.apache.kafka.common.security.oauthbearer.internals.OAuthBearerClientInitialResponse

def hex(b: Array[Byte]) = b.map(x => f"${x & 0xff}%02x").mkString

@main def oauth() =
  val token = "eyJhbGciOiJub25lIn0.eyJzdWIiOiJhbGljZSJ9."
  val none = new OAuthBearerClientInitialResponse(token, SaslExtensions.empty())
  println(s"oauth-plain ${hex(none.toBytes)}")
  // SaslExtensions keeps them in a HashMap, so Java sends them in hash order: the test lists them so.
  val m = new java.util.LinkedHashMap[String, String]()
  m.put("logicalCluster", "lkc-1")
  m.put("identityPoolId", "pool-2")
  val two = new OAuthBearerClientInitialResponse(token, new SaslExtensions(m))
  println(s"oauth-extensions ${hex(two.toBytes)}")
