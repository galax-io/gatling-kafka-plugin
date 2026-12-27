package org.galaxio.gatling.kafka.javaapi

import io.gatling.commons.validation._
import io.gatling.core.action.builder.ActionBuilder
import io.gatling.core.session.Session
import io.gatling.core.session.el.ElParserException
import org.apache.kafka.common.header.Headers
import org.apache.kafka.common.header.internals.RecordHeaders
import org.apache.kafka.common.serialization.{StringDeserializer, StringSerializer}
import org.galaxio.gatling.kafka.BuiltRecord
import org.galaxio.gatling.kafka.javaapi.KafkaDsl._
import org.galaxio.gatling.kafka.javaapi.request.builder.{OnlyPublishStep, RROutTopicStep}
import org.galaxio.gatling.kafka.javaapi.request.expressions.{ExpressionBuilder, JExpression}

import scala.annotation.nowarn
import scala.util.Try

/** Which strings of the Java and Kotlin DSL are Gatling expressions.
  *
  * A string handed to a method is one and is resolved once. What a function returns and what the session holds is data and is
  * published as it is. No Kafka is involved: the subject is the record a request is turned into.
  */
@nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
class JavaStringExpressionSpec extends munit.FunSuite {

  private type Way = (String, String => ActionBuilder)

  private val text                             = classOf[String]
  private val headers: Headers                 = new RecordHeaders()
  private val headersOf: JExpression[Headers]  = _ => headers
  private val other: ExpressionBuilder[String] = stringExp("other")
  private val session: Session                 = Session("scenario", 1L, null)
    .set("region", "eu")
    .set("id", "42")
    .set("raw", "a #{id} b")
    .set("unknown", "x #{nope} y")
    .set("broken", "x #{ y")

  private def publish: OnlyPublishStep = kafka("r").topic("topic")
  private def ask: RROutTopicStep      = kafka("r").requestReply().requestTopic("topic").replyTopic("reply")

  /** Every way to hand over a string key. */
  private val keys: Vector[Way] = Vector(
    "publish: key, value"                        -> (publish.send(_, "other").asScala()),
    "publish: key, value, headers"               -> (publish.send(_, "other", headers).asScala()),
    "publish: key, value, headers function"      -> (publish.send(_, "other", headersOf).asScala()),
    "publish: key, builder"                      -> (publish.send(_, other).asScala()),
    "publish: key, builder, headers"             -> (publish.send(_, other, headers).asScala()),
    "publish: key, builder, headers function"    -> (publish.send(_, other, headersOf).asScala()),
    "publish: stringExp key"                     -> (key => publish.send(stringExp(key), other).asScala()),
    "ask: key, value"                            -> (ask.send(_, "other").asScala()),
    "ask: key, value, headers"                   -> (ask.send(_, "other", headers).asScala()),
    "ask: key, value, headers function"          -> (ask.send(_, "other", headersOf).asScala()),
    "ask: key, builder"                          -> (ask.send(_, other).asScala()),
    "ask: key, builder, headers"                 -> (ask.send(_, other, headers).asScala()),
    "ask: key, builder, headers function"        -> (ask.send(_, other, headersOf).asScala()),
    "ask: stringExp key"                         -> (key => ask.send(stringExp(key), other).asScala()),
    "ask: key with classes"                      -> (ask.send(_, "other", text, text).asScala()),
    "ask: key with classes, headers"             -> (ask.send(_, "other", headers, text, text).asScala()),
    "ask: key with classes, headers function"    -> (ask.send(_, "other", headersOf, text, text).asScala()),
    "ask: key with serializer"                   -> (
      ask.send(_, "other", text, text, new StringSerializer, new StringDeserializer).asScala()
    ),
    "ask: key with serializer, headers"          -> (
      ask.send(_, "other", headers, text, text, new StringSerializer, new StringDeserializer).asScala()
    ),
    "ask: key with serializer, headers function" -> (
      ask.send(_, "other", headersOf, text, text, new StringSerializer, new StringDeserializer).asScala()
    ),
  )

  /** Every way to hand over a string value. */
  private val values: Vector[Way] = Vector(
    "publish: value"                               -> (publish.send(_: String).asScala()),
    "publish: value, headers"                      -> (publish.send(_: String, headers).asScala()),
    "publish: value with class"                    -> (publish.sendWithClass(_, text).asScala()),
    "publish: value with class, headers"           -> (publish.sendWithClass(_, text, headers).asScala()),
    "publish: key, value"                          -> (publish.send("other", _).asScala()),
    "publish: key, value, headers"                 -> (publish.send("other", _: String, headers).asScala()),
    "publish: key, value, headers function"        -> (publish.send("other", _: String, headersOf).asScala()),
    "publish: builder, value"                      -> (publish.send(other, _: String).asScala()),
    "publish: builder, value, headers"             -> (publish.send(other, _: String, headers).asScala()),
    "publish: builder, value, headers function"    -> (publish.send(other, _: String, headersOf).asScala()),
    "publish: stringExp value"                     -> (value => publish.send(other, stringExp(value)).asScala()),
    "ask: key, value"                              -> (ask.send("other", _: String).asScala()),
    "ask: key, value, headers"                     -> (ask.send("other", _: String, headers).asScala()),
    "ask: key, value, headers function"            -> (ask.send("other", _: String, headersOf).asScala()),
    "ask: builder, value"                          -> (ask.send(other, _: String).asScala()),
    "ask: builder, value, headers"                 -> (ask.send(other, _: String, headers).asScala()),
    "ask: builder, value, headers function"        -> (ask.send(other, _: String, headersOf).asScala()),
    "ask: stringExp value"                         -> (value => ask.send(other, stringExp(value)).asScala()),
    "ask: value with classes"                      -> (ask.send("other", _, text, text).asScala()),
    "ask: value with classes, headers"             -> (ask.send("other", _, headers, text, text).asScala()),
    "ask: value with classes, headers function"    -> (ask.send("other", _, headersOf, text, text).asScala()),
    "ask: value with serializer"                   -> (
      ask.send("other", _, text, text, new StringSerializer, new StringDeserializer).asScala()
    ),
    "ask: value with serializer, headers"          -> (
      ask.send("other", _, headers, text, text, new StringSerializer, new StringDeserializer).asScala()
    ),
    "ask: value with serializer, headers function" -> (
      ask.send("other", _, headersOf, text, text, new StringSerializer, new StringDeserializer).asScala()
    ),
  )

  /** Key and value given as functions, on both paths. */
  private def functions(function: JExpression[String]): Vector[(String, ActionBuilder)] = Vector(
    "publish" -> publish.send(stringExp(function), stringExp(function)).asScala(),
    "ask"     -> ask.send(stringExp(function), stringExp(function)).asScala(),
  )

  private def attribute(name: String): JExpression[String] = _.getString(name)

  private def recordOf(builder: ActionBuilder): Either[String, Validation[BuiltRecord]] =
    try Right(BuiltRecord.of(builder, session))
    catch { case error: ElParserException => Left(error.getMessage) }

  /** What every way yields for `input`, against `expected`: only the ways that differ are left. */
  private def assertKeys(input: String, expected: Option[String])(implicit loc: munit.Location): Unit =
    assertEquals(
      keys.map { case (way, request) => way -> recordOf(request(input)).map(_.map(_.key)) },
      keys.map { case (way, _) => way -> Right(expected.success) },
    )

  private def assertValues(input: String, expected: Option[String])(implicit loc: munit.Location): Unit =
    assertEquals(
      values.map { case (way, request) => way -> recordOf(request(input)).map(_.map(_.value)) },
      values.map { case (way, _) => way -> Right(expected.success) },
    )

  test("a string key or value is resolved as an expression in every overload") {
    assertKeys("k-#{id}", Some("k-42"))
    assertValues("v-#{id}", Some("v-42"))
  }

  test("a null string key means a record without a key in every overload") {
    assertKeys(null, None)
  }

  test("a null string value is sent as null in every overload") {
    assertValues(null, None)
  }

  test("a malformed expression is refused when the request is built, not when it is sent") {
    (keys ++ values).foreach { case (way, request) =>
      assert(Try(request("v #{")).failed.toOption.exists(_.isInstanceOf[ElParserException]), way)
    }
  }

  test("a produce-only topic is resolved from the session") {
    val request = kafka("r").topic("orders-#{region}").send("k", "v").asScala()
    assertEquals(BuiltRecord.of(request, session).map(_.topic), "orders-eu".success)
  }

  test("a produce-only topic naming a missing attribute refuses the request with Gatling's own message") {
    val request = kafka("r").topic("orders-#{zzz}").send("k", "v").asScala()
    assertEquals(BuiltRecord.of(request, session), "No attribute named 'zzz' is defined".failure)
  }

  test("a session value holding an expression is sent as it is") {
    assertKeys("#{raw}", Some("a #{id} b"))
    assertValues("#{raw}", Some("a #{id} b"))
  }

  test("an escaped expression is sent as text") {
    assertKeys("\\#{id}", Some("#{id}"))
    assertValues("\\#{id}", Some("#{id}"))
  }

  Vector(
    ("an expression", attribute("raw"), "a #{id} b"),
    ("an expression naming a missing attribute", attribute("unknown"), "x #{nope} y"),
    ("a malformed expression", attribute("broken"), "x #{ y"),
    ("an expression in a constant", cf("k-#{id}"), "k-#{id}"),
  ).foreach { case (what, function, expected) =>
    test(s"$what returned by a function is sent as it is") {
      assertEquals(
        functions(function).map { case (way, request) => way -> recordOf(request) },
        Vector("publish", "ask").map(_ -> Right(BuiltRecord("topic", Some(expected), Some(expected)).success)),
      )
    }
  }

  test("a function returning null sends no key and a null value") {
    assertEquals(
      functions(_ => null).map { case (way, request) => way -> recordOf(request) },
      Vector("publish", "ask").map(_ -> Right(BuiltRecord("topic", None, None).success)),
    )
  }

  test("a value whose class is not String is not an expression") {
    val bytes = "v-#{id}".getBytes
    assertEquals(
      Vector(
        publish.sendWithClass(bytes, classOf[Array[Byte]]).asScala(),
        ask.send(bytes, bytes, classOf[Array[Byte]], classOf[Array[Byte]]).asScala(),
      ).map(BuiltRecord.of(_, session).map(_.value)),
      Vector.fill(2)(Some("v-#{id}").success),
    )
  }
}
