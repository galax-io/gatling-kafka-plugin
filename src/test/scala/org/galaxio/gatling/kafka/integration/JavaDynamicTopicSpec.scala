package org.galaxio.gatling.kafka.integration

import io.gatling.commons.validation._
import io.gatling.core.protocol.ProtocolComponentsRegistries
import io.gatling.core.session.Session
import io.gatling.core.structure.ScenarioContext
import org.galaxio.gatling.kafka.CapturingAction
import org.galaxio.gatling.kafka.actions.KafkaRequestAction
import org.galaxio.gatling.kafka.javaapi.KafkaDsl.kafka
import org.galaxio.gatling.kafka.protocol.KafkaProtocol
import org.galaxio.gatling.kafka.protocol.KafkaProtocol.KafkaKeyMatcher

import scala.annotation.nowarn
import scala.concurrent.duration.DurationInt

/** A produce-only request of the Java DSL whose topic comes from the session, against a broker that creates no topic itself. */
@nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
class JavaDynamicTopicSpec extends munit.FunSuite with LifecycleHarness {

  test("each virtual user publishes to the topic its session names") {
    withContainers { broker =>
      withRun(broker, "dynamic-topic") { run =>
        createTopics(run.bootstrap, 1, "orders-eu", "orders-us")
        val next     = new CapturingAction
        val protocol =
          KafkaProtocol(
            producerSettings(run.bootstrap),
            consumerSettings(run.bootstrap, run.group),
            30.seconds,
            KafkaKeyMatcher,
          )
        val context  = new ScenarioContext(
          run.coreComponents,
          new ProtocolComponentsRegistries(run.coreComponents, Map(KafkaProtocol.kafkaProtocolKey.protocolClass -> protocol))
            .scenarioRegistry(Map.empty),
          io.gatling.core.pause.Disabled,
          throttled = false,
        )
        val action   = kafka("send-order")
          .topic("orders-#{region}")
          .send("order-#{id}", "body")
          .asScala()
          .build(context, next)
          .asInstanceOf[KafkaRequestAction[_, _]]

        for ((region, id) <- Seq("eu" -> 1, "us" -> 2))
          assertEquals(action.sendRequest(Session("scenario", 1L, null).set("region", region).set("id", id)), ().success)
        awaitUntil("both requests are reported", 30.seconds)(next.sessions.size == 2)

        def keysOn(topic: String): Vector[String] = published(run.bootstrap, topic).map { case (key, _) => new String(key) }
        assertEquals((keysOn("orders-eu"), keysOn("orders-us")), (Vector("order-1"), Vector("order-2")))
      }
    }
  }
}
