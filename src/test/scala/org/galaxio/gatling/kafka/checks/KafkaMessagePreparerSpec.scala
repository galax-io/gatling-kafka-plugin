package org.galaxio.gatling.kafka.checks

import io.gatling.commons.validation.{Failure, Success, Validation}
import io.gatling.core.config.GatlingConfiguration
import org.apache.kafka.common.header.internals.RecordHeaders
import org.galaxio.gatling.kafka.request.KafkaProtocolMessage

import scala.annotation.nowarn

/** Issue #168 — a reply whose payload is absent must produce a clean failure, not an exception.
  *
  * `stringBodyPreparer`, `bytesBodyPreparer` and `jsonPathPreparer` read `msg.value.length` unguarded. `msg.value` is copied
  * verbatim from `consumerRecord.value()`, which is `null` for a tombstone and for any null-valued reply — normal traffic on a
  * compacted topic. The resulting NPE escapes `Check.check` into the tracker's `try`/`finally`, which has no `catch`, so the
  * virtual user is never continued: no success, no failure, no next request. It simply stops.
  *
  * Two of the five preparers in the same object already get this right, wrapping the identical work in `safely(...)`, which is
  * the strongest evidence the other three are an oversight rather than a decision.
  *
  * Absent is not empty. An empty payload is a value and keeps its existing behaviour — `bodyString.is("")` must pass on an
  * empty reply and fail on a tombstone, because "the service sent nothing" and "the service sent an empty string" are different
  * findings.
  */
@nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
class KafkaMessagePreparerSpec extends munit.FunSuite {

  private val config      = GatlingConfiguration.loadForTest()
  private val jsonParsers = io.gatling.core.Predef.defaultJsonParsers

  private def message(value: Array[Byte]): KafkaProtocolMessage =
    KafkaProtocolMessage(
      key = "k".getBytes,
      value = value,
      producerTopic = "in",
      consumerTopic = "out",
    )

  private def failureOf[T](v: Validation[T]): String = v match {
    case Failure(message) => message
    case Success(value)   => fail(s"expected a failure, got a success: $value")
  }

  private def succeeds[T](v: Validation[T]): T = v match {
    case Success(value)   => value
    case Failure(message) => fail(s"expected a success, got a failure: $message")
  }

  // --- absent payload: every preparer must fail, and say why -------------------------------------

  test("stringBodyPreparer fails on an absent payload instead of throwing") {
    val message1 = failureOf(KafkaMessagePreparer.stringBodyPreparer(config)(message(null)))
    assert(message1.toLowerCase.contains("no payload"), s"unexpected message: $message1")
  }

  test("bytesBodyPreparer fails on an absent payload instead of throwing") {
    val message1 = failureOf(KafkaMessagePreparer.bytesBodyPreparer(message(null)))
    assert(message1.toLowerCase.contains("no payload"), s"unexpected message: $message1")
  }

  test("jsonPathPreparer fails on an absent payload instead of throwing") {
    val message1 = failureOf(KafkaMessagePreparer.jsonPathPreparer(jsonParsers, config)(message(null)))
    assert(message1.toLowerCase.contains("no payload"), s"unexpected message: $message1")
  }

  test("xmlPreparer fails on an absent payload instead of throwing") {
    // Already guarded by `safely`, so this passes before the fix too. It is here to pin that all five
    // agree: a reply must not succeed under one check type and strand the user under another.
    val message1 = failureOf(KafkaMessagePreparer.xmlPreparer(config)(message(null)))
    assert(message1.nonEmpty)
  }

  // --- empty payload: unchanged, and must stay distinct from absent -------------------------------

  test("an empty payload is a value, not an absent one") {
    assertEquals(succeeds(KafkaMessagePreparer.stringBodyPreparer(config)(message(Array.emptyByteArray))), "")
    assertEquals(
      succeeds(KafkaMessagePreparer.bytesBodyPreparer(message(Array.emptyByteArray))).length,
      0,
    )
  }

  test("a present payload is still parsed") {
    assertEquals(succeeds(KafkaMessagePreparer.stringBodyPreparer(config)(message("hello".getBytes))), "hello")
    assertEquals(
      new String(succeeds(KafkaMessagePreparer.bytesBodyPreparer(message("hello".getBytes)))),
      "hello",
    )
    assertEquals(
      succeeds(KafkaMessagePreparer.jsonPathPreparer(jsonParsers, config)(message("""{"m":"v"}""".getBytes)))
        .get("m")
        .asText(),
      "v",
    )
  }

  private val StreamingThreshold = 200000
  private val ByteOrderMark      = "\uFEFF"

  private val Sizes: Seq[(String, Int)] = Seq("small" -> 0, "large" -> (StreamingThreshold + 50000))

  /** A document of `padding` extra characters whose `m` is `text`. */
  private def document(text: String, padding: Int): String = s"""{"m":"$text","pad":"${"x" * padding}"}"""

  private def encoded(body: String, charset: String): KafkaProtocolMessage =
    withEncoding(body.getBytes(charset), charset.getBytes)

  private def withEncoding(value: Array[Byte], encoding: Array[Byte]): KafkaProtocolMessage =
    message(value).copy(headers = Some(new RecordHeaders().add("content_encoding", encoding)))

  private def json(reply: KafkaProtocolMessage, settings: GatlingConfiguration = config): String =
    succeeds(KafkaMessagePreparer.jsonPathPreparer(jsonParsers, settings)(reply)).get("m").asText()

  for {
    (size, padding) <- Sizes
    (charset, text) <- Seq("UTF-8" -> "Привет é", "UTF-16" -> "Привет é", "ISO-8859-1" -> "café", "windows-1251" -> "Привет")
  } test(s"a $size JSON reply in $charset is read in its own charset") {
    assertEquals(json(encoded(document(text, padding), charset)), text)
  }

  for (length <- Seq(StreamingThreshold, StreamingThreshold + 1))
    test(s"a JSON reply of exactly $length bytes is read in its own charset") {
      val reply = encoded(document("Привет", length - document("Привет", 0).length), "windows-1251")
      assertEquals(reply.value.length, length)
      assertEquals(json(reply), "Привет")
    }

  for {
    (size, padding) <- Sizes
    charset         <- Seq("UTF-8", "UTF-16LE", "UTF-16BE")
  } test(s"a byte order mark before a $size JSON reply in $charset is skipped") {
    assertEquals(json(encoded(ByteOrderMark + document("Привет", padding), charset)), "Привет")
  }

  test("a string check still sees the byte order mark") {
    val body = ByteOrderMark + "text"
    assertEquals(succeeds(KafkaMessagePreparer.stringBodyPreparer(config)(encoded(body, "UTF-8"))), body)
  }

  test("a large JSON reply without a charset is read in the configured one") {
    assertEquals(json(message(document("Привет", StreamingThreshold).getBytes("UTF-8"))), "Привет")
  }

  private val latinConfig: GatlingConfiguration = GatlingConfiguration.loadForTest("gatling.core.encoding" -> "ISO-8859-1")

  private def withoutEncodingValue(body: String): KafkaProtocolMessage = withEncoding(body.getBytes("ISO-8859-1"), null)

  test("a string reply whose content_encoding has no value is read in the configured charset") {
    assertEquals(succeeds(KafkaMessagePreparer.stringBodyPreparer(latinConfig)(withoutEncodingValue("café"))), "café")
  }

  for ((size, padding) <- Sizes)
    test(s"a $size JSON reply whose content_encoding has no value is read in the configured charset") {
      assertEquals(json(withoutEncodingValue(document("café", padding)), latinConfig), "café")
    }

  test("an XML reply whose content_encoding has no value is read in the configured charset") {
    val read = succeeds(KafkaMessagePreparer.xmlPreparer(latinConfig)(withoutEncodingValue("<m>café</m>")))
    assertEquals(read.getStringValue, "café")
  }

  for ((size, padding) <- Sizes) {
    test(s"a $size JSON reply in an unknown charset fails the check") {
      val reply = withEncoding(document("text", padding).getBytes, "no-such-charset".getBytes)
      assert(failureOf(KafkaMessagePreparer.jsonPathPreparer(jsonParsers, config)(reply)).contains("no-such-charset"))
    }

    test(s"a $size malformed JSON reply fails the check") {
      val reply = message(document("text", padding).dropRight(1).getBytes)
      assert(failureOf(KafkaMessagePreparer.jsonPathPreparer(jsonParsers, config)(reply)).nonEmpty)
    }
  }
}
