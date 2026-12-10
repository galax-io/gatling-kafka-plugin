# Tutorial: Your First Kafka Simulation in Scala

In this tutorial we will start a local Kafka broker, publish `gatling-kafka-plugin` to our local Maven cache, and run a produce-only Scala Gatling simulation.

## 1. Start the local Kafka broker

From the repository root, we start Zookeeper, Kafka, Schema Registry, and the topic initializer:

```bash
docker compose -f docker-compose.kafka.yml up -d
```

We verify that the broker and topic initialization finished:

```bash
docker compose -f docker-compose.kafka.yml ps
```

We should see `gatling-kafka-zookeeper`, `gatling-kafka-broker`, and `gatling-kafka-schema-registry` in state `Up` (or `running`), and `gatling-kafka-topic-init` exited with status `0`. Notice that the broker exposes host connections on `localhost:9093` and `topic-init` has already created `ex.scala.producer.t`.

## 2. Publish the plugin locally

The example project under `examples/scala` resolves `gatling-kafka-plugin` as a published library, so we install a local snapshot into `~/.m2`:

```bash
sbt 'set ThisBuild / version := "0.0.0-EXAMPLES-SNAPSHOT"' publishM2
```

We wait until sbt reports success (`[success] Total time: ...`), confirming `org.galaxio:gatling-kafka-plugin_2.13:0.0.0-EXAMPLES-SNAPSHOT` is in `~/.m2/repository`.

## 3. Inspect the Scala simulation

We open [ProducerSimulation.scala](../../examples/scala/src/test/scala/org/galaxio/examples/scalaapi/ProducerSimulation.scala):

```scala
package org.galaxio.examples.scalaapi

import io.gatling.core.Predef._
import io.gatling.core.structure.ScenarioBuilder
import org.apache.kafka.clients.producer.ProducerConfig
import org.galaxio.gatling.kafka.Predef._
import org.galaxio.gatling.kafka.protocol.KafkaProtocol

class ProducerSimulation extends Simulation {

  val kafkaConsumerConf: KafkaProtocol =
    kafka
      .properties(
        Map(
          ProducerConfig.ACKS_CONFIG                   -> "1",
          ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG   -> "org.apache.kafka.common.serialization.StringSerializer",
          ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG -> "org.apache.kafka.common.serialization.DoubleSerializer",
          ProducerConfig.BOOTSTRAP_SERVERS_CONFIG      -> "localhost:9093",
        ),
      )

  val scn: ScenarioBuilder = scenario("Basic")
    .exec(
      kafka("BasicRequest")
        .topic("ex.scala.producer.t")
        .send[Double](1.16423),
    )
    .exec(kafka("BasicRequestWithKey").topic("ex.scala.producer.t").send[String, Double]("true", 12.0))

  setUp(scn.inject(atOnceUsers(5)))
    .protocols(kafkaConsumerConf)
    .assertions(global.allRequests.count.is(10), global.successfulRequests.percent.is(100))

}
```

Notice that `kafka.properties(...)` configures a produce-only protocol (the plugin overrides serializers internally to `ByteArraySerializer` — see [About the architecture](../explanation/architecture.md)) and each step names its target topic with `.topic("ex.scala.producer.t")`.

## 4. Run the simulation

From `examples/scala`, we run `ProducerSimulation`:

```bash
(cd examples/scala && sbt "Gatling / testOnly org.galaxio.examples.scalaapi.ProducerSimulation")
```

Gatling injects 5 users, each executing 2 produce requests (`BasicRequest` and `BasicRequestWithKey`). In the summary printed at the end of the run, we should observe:

- `global: count of all requests is 10` — `OK`
- `global: percentage of successful requests is 100` — `OK`
- No `KO` requests and a generated HTML report path under `examples/scala/target/gatling/`.

If the run fails to connect to `localhost:9093`, we probably forgot Step 1 or Docker is still starting the broker.

## 5. Stop the local broker

When we are done, we stop the containers from the repository root:

```bash
docker compose -f docker-compose.kafka.yml down
```

## Next steps

- Learn request-reply correlation in [Your First Request-Reply Simulation](first-request-reply-simulation.md).
- Explore all Scala DSL overloads in the [Scala DSL Reference](../reference/scala-dsl.md).
