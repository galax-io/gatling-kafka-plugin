# How to test request-reply flows and correlate replies

Configure a request-reply protocol, select a reply correlation strategy, and validate replies with Gatling checks.

## Configure producer and consumer settings

Provide both `.producerSettings(...)` and `.consumeSettings(...)` with `bootstrap.servers`, then set `.timeout(...)` (or `.withDefaultTimeout`).

- **If you want isolated runs without offset replay**, omit `group.id` (the plugin generates a random one) or supply a unique `group.id` per run and keep `auto.offset.reset = latest`.
- **If you reuse a fixed `group.id`**, configure `enable.auto.commit` and `auto.offset.reset` explicitly so committed offsets do not skip new replies.

### Scala

```scala
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.producer.ProducerConfig
import org.galaxio.gatling.kafka.Predef._
import scala.concurrent.duration._

val protocol = kafka
  .producerSettings(
    ProducerConfig.BOOTSTRAP_SERVERS_CONFIG -> "localhost:9093",
    ProducerConfig.ACKS_CONFIG              -> "1",
  )
  .consumeSettings(
    ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG -> "localhost:9093",
    ConsumerConfig.AUTO_OFFSET_RESET_CONFIG -> "latest",
  )
  .timeout(15.seconds)
```

### Java

```java
import java.time.Duration;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.galaxio.gatling.kafka.javaapi.KafkaDsl;
import org.galaxio.gatling.kafka.javaapi.protocol.KafkaProtocolBuilder;

KafkaProtocolBuilder protocol = KafkaDsl.kafka()
    .producerSettings(Map.of(
        ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9093",
        ProducerConfig.ACKS_CONFIG, "1"
    ))
    .consumeSettings(Map.of(
        ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9093",
        ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest"
    ))
    .timeout(Duration.ofSeconds(15));
```

### Kotlin

```kotlin
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.producer.ProducerConfig
import org.galaxio.gatling.kafka.javaapi.KafkaDsl.kafka
import java.time.Duration

val protocol = kafka()
    .producerSettings(
        mapOf(
            ProducerConfig.BOOTSTRAP_SERVERS_CONFIG to "localhost:9093",
            ProducerConfig.ACKS_CONFIG to "1",
        )
    )
    .consumeSettings(
        mapOf(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to "localhost:9093",
            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "latest",
        )
    )
    .timeout(Duration.ofSeconds(15))
```

## Choose a correlation strategy

By default, the protocol correlates requests and replies by record key (`KafkaKeyMatcher`).

- **If the service echoes a unique record key**, keep the default (no matcher call needed).
- **If requests have no key or the service echoes the payload**, call `.matchByValue` (Scala) / `.matchByValue()` (Java/Kotlin) and supply a distinct payload per in-flight request.
- **If correlation uses a Kafka header or custom field**, use `.matchByMessage(...)` and return `null` whenever the field is missing (never `Array.emptyByteArray`).

### Scala (`val` extractor)

Store the extractor in a `val` rather than passing a `def` method reference repeatedly across protocols so every protocol sharing the same topic shares one tracker channel:

```scala
import org.galaxio.gatling.kafka.request.KafkaProtocolMessage

val correlationId: KafkaProtocolMessage => Array[Byte] =
  _.headers.flatMap(hs => Option(hs.lastHeader("x-correlation-id"))).map(_.value()).orNull

val headerProtocol = protocol.matchByMessage(correlationId)
```

### Java

```java
private byte[] extractCorrelationId(KafkaProtocolMessage msg) {
    return msg.headers()
        .flatMap(hs -> scala.Option.apply(hs.lastHeader("x-correlation-id")))
        .map(org.apache.kafka.common.header.Header::value)
        .getOrElse(() -> null);
}

var headerProtocol = protocol.matchByMessage(this::extractCorrelationId);
```

### Kotlin

```kotlin
val headerProtocol = protocol.matchByMessage { msg ->
    msg.headers()
        .flatMap { hs -> scala.Option.apply(hs.lastHeader("x-correlation-id")) }
        .map { it.value() }
        .getOrElse { null }
}
```

If the service under test can reply with tombstones (`value == null`), use key or header correlation instead of `matchByValue`.

## Send the request and attach checks

Attach Gatling checks (`jsonPath`, `jmesPath`, `xpath`, `bodyString`, `substring`, `bodyBytes`), `simpleCheck`, or `avroBody` via `.check(...)`.

### Scala

```scala
kafka("process order").requestReply
  .requestTopic("orders.in")
  .replyTopic("orders.out")
  .send[String, String]("#{orderId}", """{"action":"process"}""")
  .check(
    jsonPath("$.status").is("ok"),
    simpleCheck(msg => msg.headers.exists(_.lastHeader("x-processed") != null)),
  )
```

### Java

```java
KafkaDsl.kafka("process order")
    .requestReply()
    .requestTopic("orders.in")
    .replyTopic("orders.out")
    .send("#{orderId}", "{\"action\":\"process\"}", String.class, String.class)
    .check(
        jsonPath("$.status").is("ok"),
        KafkaDsl.simpleCheck(msg -> msg.headers().isDefined())
    );
```

### Kotlin

```kotlin
kafka("process order")
    .requestReply()
    .requestTopic("orders.in")
    .replyTopic("orders.out")
    .send("#{orderId}", """{"action":"process"}""", String::class.java, String::class.java)
    .check(
        jsonPath("$.status").`is`("ok"),
        simpleCheck { msg -> msg.headers().isDefined }
    )
```

For details on request-reply ordering, channel reuse, and idle cleanup, see [Request-Reply Lifecycle & Correlation](../explanation/request-reply-and-correlation.md).
