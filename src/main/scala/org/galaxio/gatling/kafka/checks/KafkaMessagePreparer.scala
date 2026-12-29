package org.galaxio.gatling.kafka.checks

import com.fasterxml.jackson.databind.JsonNode
import io.gatling.commons.validation._
import io.gatling.core.check.Preparer
import io.gatling.core.check.xpath.XmlParsers
import io.gatling.core.config.GatlingConfiguration
import io.gatling.core.json.JsonParsers
import net.sf.saxon.s9api.XdmNode
import org.galaxio.gatling.kafka.request.KafkaProtocolMessage

import java.io.ByteArrayInputStream
import java.nio.charset.{Charset, StandardCharsets}
import scala.annotation.nowarn
import scala.util.Try

@nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
trait KafkaMessagePreparer[P] extends Preparer[KafkaProtocolMessage, P]

@nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
object KafkaMessagePreparer {

  /** The charset the reply names in `content_encoding`, or the configured one when the header is absent or has no value. */
  private def messageCharset(cfg: GatlingConfiguration, msg: KafkaProtocolMessage): Validation[Charset] =
    msg.headers
      .flatMap(headers => Option(headers.lastHeader("content_encoding")))
      .flatMap(header => Option(header.value()))
      .map(name => Try(Charset.forName(new String(name, StandardCharsets.UTF_8))).toValidation)
      .getOrElse(cfg.core.charset.success)

  /** Reported when a check is applied to a reply that carries no payload at all.
    *
    * Distinct from an empty payload on purpose. An empty value is something the system under test sent; `null` is the absence
    * of a value — a tombstone, which is ordinary traffic on a compacted topic. Collapsing the two would let `bodyString.is("")`
    * pass on a record that says "this key is deleted", which is a different finding from "the service replied with an empty
    * string" (issue #168).
    */
  private val NoPayload = "the reply carries no payload, so there is nothing to check against"

  /** For XML only: the string and JSON preparers return a `Validation` of their own, and this text on a malformed JSON reply
    * would send the reader looking for XML that was never involved.
    */
  private val XmlErrorMapper = "Could not parse response into a DOM Document: " + _

  /** Absent payload short-circuits to a failure; everything else keeps its existing behaviour.
    *
    * The `msg.value.length` reads below all NPE on a tombstone, and that exception escapes `Check.check` into the tracker,
    * whose `try`/`finally` has no `catch` — so the virtual user is never continued and simply stops, with nothing in the report
    * (issue #168).
    */
  private[checks] def withPayload[T](msg: KafkaProtocolMessage)(f: => Validation[T]): Validation[T] =
    Option(msg.value).fold[Validation[T]](NoPayload.failure)(_ => f)

  def stringBodyPreparer(configuration: GatlingConfiguration): KafkaMessagePreparer[String] =
    msg =>
      withPayload(msg) {
        messageCharset(configuration, msg)
          .map(cs => if (msg.value.length > 0) new String(msg.value, cs) else "")
      }

  val bytesBodyPreparer: KafkaMessagePreparer[Array[Byte]] = msg =>
    withPayload(msg) {
      (if (msg.value.length > 0) msg.value else Array.emptyByteArray).success
    }

  private val CharsParsingThreshold = 200 * 1000

  private val ByteOrderMark = "\uFEFF"

  /** Parses the reply in the charset `messageCharset` gives, whatever its size.
    *
    * A large reply is parsed from its bytes to save the copy, but only in UTF-8: from bytes the parser recognises the UTF
    * family alone and has no way to be told the charset. It also skips a byte order mark only there, so in a string it is
    * removed.
    */
  def jsonPathPreparer(
      jsonParsers: JsonParsers,
      configuration: GatlingConfiguration,
  ): Preparer[KafkaProtocolMessage, JsonNode] =
    msg =>
      withPayload(msg) {
        messageCharset(configuration, msg)
          .flatMap(bodyCharset =>
            if (msg.value.length > CharsParsingThreshold && bodyCharset == StandardCharsets.UTF_8)
              jsonParsers.safeParse(new ByteArrayInputStream(msg.value))
            else
              jsonParsers.safeParse(new String(msg.value, bodyCharset).stripPrefix(ByteOrderMark)),
          )
      }

  /** An absent payload is reported as such rather than as a parse error, so all preparers give one answer to one condition. */
  def xmlPreparer(configuration: GatlingConfiguration): KafkaMessagePreparer[XdmNode] =
    msg =>
      withPayload(msg) {
        safely(XmlErrorMapper) {
          messageCharset(configuration, msg).map(cs => XmlParsers.parse(new ByteArrayInputStream(msg.value), cs))
        }
      }

}
