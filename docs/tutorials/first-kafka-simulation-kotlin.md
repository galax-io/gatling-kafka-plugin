# Tutorial: Your First Kafka Simulation in Kotlin

In this tutorial we will start a local Kafka broker, publish `gatling-kafka-plugin` locally, and run a produce-only Kotlin Gatling simulation with Gradle.

## 1. Start the local Kafka broker

From the repository root, we start the Compose stack:

```bash
docker compose -f docker-compose.kafka.yml up -d
```

We check container status:

```bash
docker compose -f docker-compose.kafka.yml ps
```

We should see `gatling-kafka-zookeeper`, `gatling-kafka-broker`, and `gatling-kafka-schema-registry` running, and `gatling-kafka-topic-init` exited with `0`. Notice that the broker listens on `localhost:9093` and topic `ex.kotlin.producer.t` is pre-created.

## 2. Publish the plugin locally

From the repository root, we install the local snapshot into `~/.m2`:

```bash
sbt 'set ThisBuild / version := "0.0.0-EXAMPLES-SNAPSHOT"' publishM2
```

We wait for sbt to print `[success]`.

## 3. Inspect the Kotlin simulation

We open [ProducerSimulation.kt](../../examples/kotlin/src/gatling/kotlin/org/galaxio/examples/kotlinapi/ProducerSimulation.kt):

```kotlin
package org.galaxio.examples.kotlinapi

import io.gatling.javaapi.core.CoreDsl.atOnceUsers
import io.gatling.javaapi.core.CoreDsl.feed
import io.gatling.javaapi.core.CoreDsl.global
import io.gatling.javaapi.core.CoreDsl.scenario
import io.gatling.javaapi.core.Session
import io.gatling.javaapi.core.Simulation
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.common.header.Headers
import org.apache.kafka.common.header.internals.RecordHeaders
import org.galaxio.gatling.kafka.javaapi.KafkaDsl.kafka
import org.galaxio.gatling.kafka.javaapi.request.expressions.JExpression
import java.nio.charset.StandardCharsets
import java.util.UUID

class ProducerSimulation : Simulation() {
    private val kafkaProducerConf =
        kafka()
            .properties(
                mapOf<String, Any>(
                    ProducerConfig.ACKS_CONFIG to "1",
                    ProducerConfig.BOOTSTRAP_SERVERS_CONFIG to "localhost:9093",
                ),
            )

    private val uuidFeeder = generateSequence { mapOf<String, Any>("UUID" to UUID.randomUUID().toString()) }.iterator()

    private val header =
        JExpression<Headers> { session: Session ->
            val uuid = session.getString("UUID") ?: ""
            RecordHeaders().add("uuid-header", uuid.toByteArray(StandardCharsets.UTF_8))
        }

    private val scn =
        scenario("Basic")
            .feed(uuidFeeder)
            .exec(kafka("BasicRequest").topic("ex.kotlin.producer.t").send("foo"))
            .exec(kafka("dld").topic("ex.kotlin.producer.t").send("true", 12.0))
            .exec(kafka("Msg1").topic("ex.kotlin.producer.t").send("key", "val", header))

    init {
        setUp(scn.injectOpen(atOnceUsers(1)))
            .protocols(kafkaProducerConf)
            .assertions(
                global().allRequests().count().`is`(3L),
                global().successfulRequests().percent().`is`(100.0),
            )
    }
}
```

Notice that Kotlin uses the `javaapi.KafkaDsl` facade and `JExpression<Headers>` for session-aware headers.

## 4. Run the simulation with Gradle

From `examples/kotlin`, we run `ProducerSimulation` using the committed Gradle 8.12 wrapper:

```bash
(cd examples/kotlin && ./gradlew gatlingRun --simulation org.galaxio.examples.kotlinapi.ProducerSimulation)
```

Gatling injects 1 user executing 3 requests (`BasicRequest`, `dld`, and `Msg1`). In the Gradle output, we should observe:

- `global: count of all requests is 3` — `OK`
- `global: percentage of successful requests is 100.0` — `OK`
- `BUILD SUCCESSFUL` with an HTML report under `examples/kotlin/build/reports/gatling/`.

## 5. Stop the local broker

We tear down the Compose stack:

```bash
docker compose -f docker-compose.kafka.yml down
```

## Next steps

- Review all Java/Kotlin facade signatures in the [Java & Kotlin DSL Reference](../reference/java-kotlin-dsl.md).
- Configure request-reply flows using [How to test request-reply flows and correlate replies](../how-to/request-reply-and-correlation.md).
