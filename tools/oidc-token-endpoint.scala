//> using scala 3.6.4
// A mock OAuth 2.0 token endpoint for the sasl integration tests (tools/it.sh sasl): plain HTTP on
// localhost, the client credentials grant only, for one test client. It hands out Kafka's unsecured
// tokens (an unsigned JWT, alg none, with `sub`, `iat` and `exp`), which the SASL broker's unsecured
// OAUTHBEARER validator accepts. Never use it for anything but tests.
//
//   scala tools/oidc-token-endpoint.scala -- PORT
//
// POST /token with `grant_type=client_credentials`, and the client `blood-it` / `blood-it-secret`
// either as HTTP Basic (client_secret_basic) or in the form (client_secret_post). Answers
// `{"access_token", "token_type": "Bearer", "expires_in": 3600, "scope"}`, or an OAuth error
// (RFC 6749 §5.2): 401 `invalid_client` for other credentials, 400 `unsupported_grant_type`.
// GET /health answers 200 once it listens.
import com.sun.net.httpserver.{HttpExchange, HttpServer}
import java.net.{InetSocketAddress, URLDecoder}
import java.nio.charset.StandardCharsets.UTF_8
import java.util.Base64

val ClientId = "blood-it"
val ClientSecret = "blood-it-secret"
val Lifetime = 3600L

def b64url(s: String): String = Base64.getUrlEncoder.withoutPadding.encodeToString(s.getBytes(UTF_8))

/** `iat` is a minute back: the broker's unsecured validator allows no clock skew by default, and the podman VM's
  * clock may be behind the host's, which would put an `iat` of now in the broker's future (`invalid_token`). */
def unsecuredJwt(sub: String): String =
  val now = System.currentTimeMillis / 1000
  s"""${b64url("""{"alg":"none"}""")}.${b64url(s"""{"sub":"$sub","iat":${now - 60},"exp":${now + Lifetime}}""")}."""

def form(body: String): Map[String, String] =
  body.split("&").filter(_.nonEmpty).map { kv =>
    val (k, v) = kv.span(_ != '=')
    URLDecoder.decode(k, UTF_8) -> URLDecoder.decode(v.drop(1), UTF_8)
  }.toMap

/** The client id and secret from HTTP Basic (each form-encoded first, RFC 6749 §2.3.1), or the form. */
def credentials(ex: HttpExchange, fields: Map[String, String]): Option[(String, String)] =
  Option(ex.getRequestHeaders.getFirst("Authorization")) match
    case Some(h) if h.startsWith("Basic ") =>
      val pair = String(Base64.getDecoder.decode(h.drop(6)), UTF_8)
      val (id, secret) = pair.span(_ != ':')
      Some(URLDecoder.decode(id, UTF_8) -> URLDecoder.decode(secret.drop(1), UTF_8))
    case _ => for id <- fields.get("client_id"); secret <- fields.get("client_secret") yield id -> secret

def reply(ex: HttpExchange, status: Int, json: String): Unit =
  val bytes = json.getBytes(UTF_8)
  ex.getResponseHeaders.set("Content-Type", "application/json")
  ex.sendResponseHeaders(status, bytes.length)
  ex.getResponseBody.write(bytes)
  ex.close()

@main def tokenEndpoint(port: Int): Unit =
  val server = HttpServer.create(InetSocketAddress("127.0.0.1", port), 0)
  server.createContext("/health", ex => reply(ex, 200, "{}"))
  server.createContext("/token", ex =>
    val fields = form(String(ex.getRequestBody.readAllBytes, UTF_8))
    val contentType = Option(ex.getRequestHeaders.getFirst("Content-Type")).getOrElse("")
    if ex.getRequestMethod != "POST" || !contentType.startsWith("application/x-www-form-urlencoded") then
      reply(ex, 400, """{"error":"invalid_request","error_description":"POST a form"}""")
    else if !fields.get("grant_type").contains("client_credentials") then
      reply(ex, 400, """{"error":"unsupported_grant_type"}""")
    else if !credentials(ex, fields).contains(ClientId -> ClientSecret) then
      reply(ex, 401, """{"error":"invalid_client","error_description":"unknown client or wrong secret"}""")
    else
      val scope = fields.get("scope").fold("")(s => s""","scope":"$s"""")
      println(s"token for $ClientId${fields.get("scope").fold("")(s => s" (scope $s)")}")
      reply(ex, 200, s"""{"access_token":"${unsecuredJwt(ClientId)}","token_type":"Bearer","expires_in":$Lifetime$scope}""")
  )
  server.start()
  println(s"token endpoint on http://127.0.0.1:$port/token")
