# How to produce Kafka messages with keys, headers, and dynamic payloads

Configure a produce-only Kafka protocol and publish records with typed keys, keyless payloads, static or session-driven headers, and Gatling feeders.

## Configure the produce-only protocol

Use `kafka.properties(...)` with at least `bootstrap.servers`.

### Scala

```scala
import io.gatling.core.Predef._
import org.apache.kafka.clients.producer.ProducerConfig
import org.galaxio.gatling.kafka.Predef._

val kafkaConf = kafka.properties(
  ProducerConfig.BOOTSTRAP_SERVERS_CONFIG -> "localhost:9093",
  ProducerConfig.ACKS_CONFIG              -> "1",
)
```

### Java

```java
import static org.galaxio.gatling.kafka.javaapi.KafkaDsl.kafka;

import java.util.Map;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.galaxio.gatling.kafka.javaapi.protocol.KafkaProtocolBuilder;

KafkaProtocolBuilder kafkaConf = kafka().properties(
    Map.of(
        ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9093",
        ProducerConfig.ACKS_CONFIG, "1"
    )
);
```

### Kotlin

```kotlin
import org.apache.kafka.clients.producer.ProducerConfig
import org.galaxio.gatling.kafka.javaapi.KafkaDsl.kafka

val kafkaConf = kafka().properties(
    mapOf(
        ProducerConfig.BOOTSTRAP_SERVERS_CONFIG to "localhost:9093",
        ProducerConfig.ACKS_CONFIG to "1",
    )
)
```

## Send keyed and keyless messages

Name the topic on each request with `.topic(...)`.

- **If you want a keyed record**, pass both key and value.
- **If you want a keyless record**, omit the key (or pass `null` as the key in Scala `send[K, V](null, value)`). Do not publish keyless records to a `cleanup.policy=compact` topic.

### Scala

```scala
val scn = scenario("Produce")
  .exec(
    kafka("keyed event")
      .topic("events")
      .send[String, String]("#{orderId}", """{"event":"created"}""")
  )
  .exec(
    kafka("keyless event")
      .topic("events")
      .send[String]("ping")
  )
```

### Java

```java
var scn = scenario("Produce")
    .exec(kafka("keyed event").topic("events").send("#{orderId}", "{\"event\":\"created\"}"))
    .exec(kafka("keyless event").topic("events").send("ping"));
```

For non-`String` dynamic expressions in Java, wrap a `JExpression<T>` with the corresponding `KafkaDsl` helper (`integerExp`, `longExp`, `doubleExp`, `byteArrayExp`, etc.).

### Kotlin

```kotlin
val scn = scenario("Produce")
    .exec(kafka("keyed event").topic("events").send("#{orderId}", """{"event":"created"}"""))
    .exec(kafka("keyless event").topic("events").send("ping"))
```

## Attach static or session-derived headers

- **If headers are fixed for every virtual user**, pass a `RecordHeaders` instance directly.
- **If headers depend on session attributes**, pass a Scala `Expression[Headers]` or a Java/Kotlin `JExpression<Headers>`.

### Scala

```scala
import org.apache.kafka.common.header.Headers
import org.apache.kafka.common.header.internals.RecordHeaders

val dynamicHeaders: io.gatling.core.session.Expression[Headers] =
  _("traceId").validate[String].map(id => new RecordHeaders().add("x-trace-id", id.getBytes))

scenario("Produce with headers")
  .exec(
    kafka("with headers")
      .topic("events")
      .send[String, String]("key-1", "payload", dynamicHeaders)
  )
```

### Java

```java
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import java.nio.charset.StandardCharsets;

Headers staticHeaders = new RecordHeaders().add("source", "gatling".getBytes(StandardCharsets.UTF_8));

scenario("Produce with headers")
    .exec(kafka("static headers").topic("events").send("k1", "v1", staticHeaders))
    .exec(
        kafka("dynamic headers")
            .topic("events")
            .send(
                "k2",
                "v2",
                session -> new RecordHeaders().add(
                    "x-trace-id",
                    session.getString("traceId").getBytes(StandardCharsets.UTF_8)
                )
            )
    );
```

### Kotlin

```kotlin
import org.apache.kafka.common.header.Headers
import org.apache.kafka.common.header.internals.RecordHeaders
import org.galaxio.gatling.kafka.javaapi.request.expressions.JExpression
import java.nio.charset.StandardCharsets

val dynamicHeaders = JExpression<Headers> { session ->
    val id = session.getString("traceId") ?: ""
    RecordHeaders().add("x-trace-id", id.toByteArray(StandardCharsets.UTF_8))
}

scenario("Produce with headers")
    .exec(kafka("dynamic headers").topic("events").send("k2", "v2", dynamicHeaders))
```

For all `send` overloads and supported types, see [Scala DSL Reference](../reference/scala-dsl.md) and [Java & Kotlin DSL Reference](../reference/java-kotlin-dsl.md).
