# Tutorial: Your First Request-Reply Simulation

In this tutorial we will start a local Kafka broker, run a Scala request-reply simulation that sends JSON messages, correlates replies by Kafka key, and verifies the reply payload with `jsonPath`.

## 1. Start the local Kafka broker and publish locally

From the repository root, we start the Compose stack and publish the local snapshot artifact:

```bash
docker compose -f docker-compose.kafka.yml up -d
sbt 'set ThisBuild / version := "0.0.0-EXAMPLES-SNAPSHOT"' publishM2
```

We wait until `docker compose -f docker-compose.kafka.yml ps` shows `gatling-kafka-topic-init` exited `0` (creating `ex.scala.basic.t`) and sbt reports `[success]`.

## 2. Inspect the request-reply simulation

We open [BasicSimulation.scala](../../examples/scala/src/test/scala/org/galaxio/examples/scalaapi/BasicSimulation.scala):

```scala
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

import scala.concurrent.duration.DurationInt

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

  setUp(
    scn("A").inject(atOnceUsers(2)),
    scn("B").inject(atOnceUsers(1)),
  ).protocols(kafkaProtocolC)
    .maxDuration(120.seconds)
    .assertions(global.allRequests.count.is(6), global.successfulRequests.percent.is(100))

}
```

Notice three things in this simulation:

1. `kafkaProtocolC` provides both `producerSettings` and `consumeSettings`, plus `.timeout(10.seconds)` to cover initial consumer-group rebalance and round-trip latency.
2. `feeder` generates a unique UUID key (`#{kekey}`) per virtual user, because the default matcher correlates requests and replies by record key — see [About request-reply lifecycle and correlation](../explanation/request-reply-and-correlation.md).
3. Using the same topic (`ex.scala.basic.t`) as both `requestTopic` and `replyTopic` lets the plugin's reply consumer receive the produced record directly for this self-contained lesson.

## 3. Run the simulation

From `examples/scala`, we run `BasicSimulation`:

```bash
(cd examples/scala && sbt "Gatling / testOnly org.galaxio.examples.scalaapi.BasicSimulation")
```

Gatling runs 2 users in `BasicA` and 1 user in `BasicB` (2 requests each, 6 total). We should observe:

- `ReqRep` and `ReqRep2` both complete with `OK`.
- `global: count of all requests is 6` — `OK`
- `global: percentage of successful requests is 100` — `OK`
- No `Timed out waiting for reply` or `Timed out waiting for consumer assignment` errors appear.

If the first request times out waiting for assignment, check that the Compose broker finished starting before running sbt.

## 4. Stop the local broker

We stop the Compose stack from the repository root:

```bash
docker compose -f docker-compose.kafka.yml down
```

## Next steps

- Correlate replies by payload or header in [How to test request-reply flows and correlate replies](../how-to/request-reply-and-correlation.md).
- Understand why latency is measured from producer handoff in [About measurement truth and failure reporting](../explanation/measurement-truth.md).
