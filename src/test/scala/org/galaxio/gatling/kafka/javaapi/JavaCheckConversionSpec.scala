package org.galaxio.gatling.kafka.javaapi

import io.gatling.core.check.Check
import io.gatling.core.config.GatlingConfiguration
import io.gatling.core.session.Session
import io.gatling.javaapi.core.CoreDsl
import org.galaxio.gatling.kafka.javaapi.checks.KafkaChecks
import org.galaxio.gatling.kafka.request.KafkaProtocolMessage

import java.nio.charset.StandardCharsets.UTF_8
import scala.annotation.nowarn
import scala.jdk.CollectionConverters._

/** Every check type of the Java facade turns into a Scala check that reads the reply. */
@nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
class JavaCheckConversionSpec extends munit.FunSuite {

  private val json             = """{"a":"v"}"""
  private val session: Session = Session("scenario", 1L, null)

  private val predef = io.gatling.core.Predef
  predef.getClass
    .getMethod("_configuration_$eq", classOf[GatlingConfiguration])
    .invoke(predef, GatlingConfiguration.loadForTest())

  private def reply(body: String): KafkaProtocolMessage =
    KafkaProtocolMessage("k".getBytes(UTF_8), body.getBytes(UTF_8), "request", "reply")

  private def passes(check: io.gatling.javaapi.core.CheckBuilder, body: String): Boolean =
    Check.check(reply(body), session, KafkaChecks.toScalaChecks(List(check).asJava).toList, null)._2.isEmpty

  private val cases: Vector[(String, io.gatling.javaapi.core.CheckBuilder, String, String)] = Vector(
    ("bodyBytes", CoreDsl.bodyBytes().is("v".getBytes(UTF_8)), "v", "w"),
    ("bodyString", CoreDsl.bodyString().is("v"), "v", "w"),
    ("substring", CoreDsl.substring("v").exists(), "v", "w"),
    ("xpath", CoreDsl.xpath("/a").is("v"), "<a>v</a>", "<a>w</a>"),
    ("jsonPath", CoreDsl.jsonPath("$.a").is("v"), json, """{"a":"w"}"""),
    ("jmesPath", CoreDsl.jmesPath("a").is("v"), json, """{"a":"w"}"""),
    ("simpleCheck", KafkaDsl.simpleCheck(message => new String(message.value, UTF_8) == "v"), "v", "w"),
  )

  cases.foreach { case (name, check, matching, other) =>
    test(s"$name passes on a matching reply and fails on another") {
      assert(passes(check, matching))
      assert(!passes(check, other))
    }
  }
}
