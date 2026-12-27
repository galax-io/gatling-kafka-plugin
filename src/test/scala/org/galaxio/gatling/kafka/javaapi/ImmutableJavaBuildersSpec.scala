package org.galaxio.gatling.kafka.javaapi

import org.galaxio.gatling.kafka.actions.KafkaRequestReplyActionBuilder
import org.galaxio.gatling.kafka.javaapi.KafkaDsl._
import org.galaxio.gatling.kafka.javaapi.protocol.KafkaProtocolBuilder
import org.galaxio.gatling.kafka.javaapi.request.builder.RequestReplyBuilder
import org.galaxio.gatling.kafka.protocol.KafkaProtocol
import org.galaxio.gatling.kafka.request.KafkaProtocolMessage

import scala.annotation.nowarn
import scala.jdk.CollectionConverters._

@nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
class ImmutableJavaBuildersSpec extends munit.FunSuite {

  private def base: RequestReplyBuilder[String, String] =
    kafka("r").requestReply().requestTopic("in").replyTopic("out").send("k", stringExp("v"))

  private def checkCount(b: RequestReplyBuilder[String, String]): Int =
    b.asScala().asInstanceOf[KafkaRequestReplyActionBuilder[String, String]].attributes.checks.size

  private def protocolBase: KafkaProtocolBuilder =
    kafka()
      .producerSettings(Map[String, AnyRef]("bootstrap.servers" -> "localhost:9093").asJava)
      .consumeSettings(Map[String, AnyRef]("bootstrap.servers" -> "localhost:9093").asJava)
      .timeout(java.time.Duration.ofSeconds(10))

  private def matcher(p: KafkaProtocolBuilder): KafkaProtocol.KafkaMatcher =
    p.protocol().asInstanceOf[KafkaProtocol].messageMatcher

  private val msg = KafkaProtocolMessage("key".getBytes, "value".getBytes, "in", "out")

  test("check on a shared base returns independent builders and leaves the base unchanged") {
    val shared = base.check(simpleCheck(_ => true))
    val a      = shared.check(simpleCheck(_ => true))
    val b      = shared.check(java.util.List.of(simpleCheck(_ => true), simpleCheck(_ => true)))

    assertNotEquals(a, shared)
    assertNotEquals(b, shared)
    assertEquals((checkCount(shared), checkCount(a), checkCount(b)), (1, 2, 3))
  }

  test("matchByValue and matchByMessage on a shared base return independent builders") {
    val shared  = protocolBase
    val byValue = shared.matchByValue()
    val byMsg   = shared.matchByMessage(_ => "custom".getBytes)

    assertNotEquals(byValue, shared)
    assertNotEquals(byMsg, shared)
    assertEquals(new String(matcher(shared).requestMatch(msg)), "key")
    assertEquals(new String(matcher(byValue).requestMatch(msg)), "value")
    assertEquals(new String(matcher(byMsg).requestMatch(msg)), "custom")
  }
}
