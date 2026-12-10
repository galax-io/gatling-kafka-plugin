# Tutorial: Your First Kafka Simulation in Java

In this tutorial we will start a local Kafka broker, publish `gatling-kafka-plugin` locally, and run a produce-only Java Gatling simulation with Maven.

## 1. Start the local Kafka broker

From the repository root, we start the Compose stack:

```bash
docker compose -f docker-compose.kafka.yml up -d
```

We check container status:

```bash
docker compose -f docker-compose.kafka.yml ps
```

We should see `gatling-kafka-zookeeper`, `gatling-kafka-broker`, and `gatling-kafka-schema-registry` running, and `gatling-kafka-topic-init` exited with `0`. Notice that the broker listens on `localhost:9093` and topic `ex.java.producer.t` is pre-created.

## 2. Publish the plugin locally

From the repository root, we install the local snapshot into `~/.m2`:

```bash
sbt 'set ThisBuild / version := "0.0.0-EXAMPLES-SNAPSHOT"' publishM2
```

We wait for sbt to print `[success]`.

## 3. Inspect the Java simulation

We open [ProducerSimulation.java](../../examples/java/src/test/java/org/galaxio/examples/javaapi/ProducerSimulation.java):

```java
package org.galaxio.examples.javaapi;

import static io.gatling.javaapi.core.CoreDsl.atOnceUsers;
import static io.gatling.javaapi.core.CoreDsl.global;
import static io.gatling.javaapi.core.CoreDsl.scenario;
import static org.galaxio.gatling.kafka.javaapi.KafkaDsl.kafka;

import io.gatling.javaapi.core.ScenarioBuilder;
import io.gatling.javaapi.core.Session;
import io.gatling.javaapi.core.Simulation;
import java.nio.charset.Charset;
import java.util.Iterator;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.galaxio.gatling.kafka.javaapi.KafkaDsl;
import org.galaxio.gatling.kafka.javaapi.protocol.KafkaProtocolBuilder;

public class ProducerSimulation extends Simulation {

    private final KafkaProtocolBuilder kafkaProducerConf =
            KafkaDsl.kafka()
                    .properties(
                            Map.of(
                                    ProducerConfig.ACKS_CONFIG, "1",
                                    ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9093"));

    private Headers header(Session session) {
        var uuid = Optional.ofNullable(session.getString("UUID")).orElse("");
        return new RecordHeaders().add("uuid-header", uuid.getBytes(Charset.defaultCharset()));
    }

    private final Iterator<Map<String, Object>> uuidFeeder =
            Stream.generate(
                            (Supplier<Map<String, Object>>)
                                    () -> Map.of("UUID", UUID.randomUUID().toString()))
                    .iterator();

    private final ScenarioBuilder scn =
            scenario("Basic")
                    .feed(uuidFeeder)
                    .exec(kafka("BasicRequest").topic("ex.java.producer.t").send("foo"))
                    .exec(kafka("dld").topic("ex.java.producer.t").send("true", 12.0))
                    .exec(
                            kafka("Msg1")
                                    .topic("ex.java.producer.t")
                                    .send("key", "val", this::header));

    {
        setUp(scn.injectOpen(atOnceUsers(1)))
                .protocols(kafkaProducerConf)
                .assertions(
                        global().allRequests().count().is(3L),
                        global().successfulRequests().percent().is(100.0));
    }
}
```

Notice that `KafkaDsl.kafka()` / `kafka(name)` constructs both the protocol and request builders, and `this::header` supplies a session-derived `Headers` instance per virtual user.

## 4. Run the simulation with Maven

From the repository root, we run `ProducerSimulation` via `gatling-maven-plugin`:

```bash
mvn -f examples/java/pom.xml verify -Dgatling.simulationClass=org.galaxio.examples.javaapi.ProducerSimulation
```

Gatling injects 1 user executing 3 requests (`BasicRequest`, `dld`, and `Msg1`). In the Maven output, we should observe:

- `global: count of all requests is 3` — `OK`
- `global: percentage of successful requests is 100.0` — `OK`
- `BUILD SUCCESS` with an HTML report generated under `examples/java/target/gatling/`.

## 5. Stop the local broker

We tear down the Compose stack:

```bash
docker compose -f docker-compose.kafka.yml down
```

## Next steps

- Review all Java overloads in the [Java & Kotlin DSL Reference](../reference/java-kotlin-dsl.md).
- Add reply checks using [How to test request-reply flows and correlate replies](../how-to/request-reply-and-correlation.md).
