package org.galaxio.examples.scalaapi

import io.gatling.core.Predef._
import io.gatling.core.feeder.Feeder
import io.gatling.core.session.Expression
import io.gatling.core.structure.ScenarioBuilder
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.common.header.Headers
import org.apache.kafka.common.header.internals.RecordHeaders
import org.galaxio.gatling.kafka.Predef._
import org.galaxio.gatling.kafka.protocol.KafkaProtocol

import scala.annotation.nowarn
import scala.concurrent.duration.DurationInt

@nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
class BasicSimulation extends Simulation {

  def kafkaProtocolC: KafkaProtocol = kafka
    .producerSettings(
      ProducerConfig.ACKS_CONFIG              -> "1",
      ProducerConfig.BOOTSTRAP_SERVERS_CONFIG -> "localhost:9093",
    )
    .consumeSettings(
      ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG -> "localhost:9093",
    )
    .timeout(10.seconds)

  val feeder: Feeder[java.util.UUID] = Iterator.continually(Map("kekey" -> java.util.UUID.randomUUID()))
  val hFeeder: Feeder[Array[Byte]]   = Iterator.continually(Map("headerId" -> java.util.UUID.randomUUID().toString.getBytes))

  val headers: Expression[Headers] =
    _("headerId").validate[Array[Byte]].map(bytes => new RecordHeaders().add("test-header", bytes))

  def scn(id: String): ScenarioBuilder = scenario(s"Basic$id")
    .feed(feeder)
    .feed(hFeeder)
    .exec(
      kafka("ReqRep").requestReply
        .requestTopic("ex.scala.basic.t")
        .replyTopic("ex.scala.basic.t")
        .send[String, String]("#{kekey}", """{ "m": "dkf" }""", headers)
        .check(jsonPath("$.m").is("dkf")),
    )
    .exec(
      kafka("ReqRep2").requestReply
        .requestTopic("ex.scala.basic.t")
        .replyTopic("ex.scala.basic.t")
        .send[String, String]("#{kekey}", """{ "m": "dkf" }""", headers)
        .check(jsonPath("$.m").is("dkf")),
    )

  // Two scenarios, not five: A carries the load, B shows a second scenario sharing the same protocol
  // and reply channel. C, D and E were byte-identical copies of B and demonstrated nothing further.
  setUp(
    scn("A").inject(atOnceUsers(2)),
    scn("B").inject(atOnceUsers(1)),
  ).protocols(kafkaProtocolC)
    .maxDuration(120.seconds)
    .assertions(global.allRequests.count.is(6), global.successfulRequests.percent.is(100))

}
