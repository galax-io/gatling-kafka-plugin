# Configuration, Runtime & Compatibility Reference

Versions, dependency coordinates, protocol property injection, runtime defaults, failure strings, and local Docker Compose broker configuration.

## Compatibility & Versions

### Release Lines

| Branch / Line | Gatling | Scala | Java | Kafka client |
|---|---|---|---|---|
| `main` / `2.x` | 3.13.5 | 2.13.18 | 17+ | Apache 3.9.2 |
| `1.3.x` | 3.13.5 | 2.13.18 | 17+ | Apache 3.9.x |
| `1.1.x` – `1.2.x` | 3.13.5 | 2.13.18 | 17+ | Confluent 7.9.x-ce |
| `1.0.x` | 3.13.5 | 2.13.16 | 17+ | Confluent 7.9.x-ccs |
| `0.22.x` | 3.13.x | 2.13 | 17+ | Confluent 7.x |
| `0.21.x` | 3.12.x | 2.13 | 17+ | Confluent 7.x |
| `0.20.3` | 3.11.5 | 2.13 | 17+ | Confluent 7.x |

### Declared Dependency Versions (`main`)

Declared dependencies and compatible tool versions for the `2.x` line:

| Artifact / Tool | Version | Scope / Role |
|---|---|---|
| `org.galaxio:gatling-kafka-plugin_2.13` | `versionScheme = semver-spec` | Published artifact (Maven Central) |
| `org.scala-lang:scala-library` | `2.13.18` | Inherited (`compile`) |
| `org.apache.kafka:kafka-clients` | `3.9.2` | Inherited (`compile`) |
| `org.apache.avro:avro` | `1.12.2` | Inherited (`compile`) |
| `io.gatling:gatling-core`, `gatling-core-java` | `3.13.5` | `provided` |
| `com.sksamuel.avro4s:avro4s-core_2.13` | `4.1.2` | `provided` (optional, Maven Central) |
| `io.confluent:kafka-avro-serializer` | `7.9.11` | `provided` (optional, `https://packages.confluent.io/maven/`) |
| `io.confluent:kafka-streams-avro-serde` | `7.9.11` | `provided` (optional, `https://packages.confluent.io/maven/`) |
| `sbt` | `2.1.4` | Required for `sbt publishM2` when building from source |
| `gradle` (`examples/kotlin` wrapper) | `8.12` | Matches `io.gatling.gradle` `3.13.5.4` |

**Published POM dependencies**: Inherited (`compile`/`runtime`) scopes contain only `org.scala-lang:scala-library`, `org.apache.kafka:kafka-clients`, and `org.apache.avro:avro`, with no `io.confluent` or `-ce`/`-ccs` coordinates.

---

## Protocol Settings & Injected Defaults

### Producer Settings

Configured via `kafka.properties(...)` or `kafka.producerSettings(...)`:

| Property | Behavior |
|---|---|
| `bootstrap.servers` | Required. Throws `IllegalArgumentException("Producer settings don't set the required 'bootstrap.servers' parameter")` if absent when the protocol initializes. |
| `key.serializer` | Forced to `org.apache.kafka.common.serialization.ByteArraySerializer` by `KafkaProtocolBuilder.build`. |
| `value.serializer` | Forced to `org.apache.kafka.common.serialization.ByteArraySerializer` by `KafkaProtocolBuilder.build`. |

Shared producer instances are reused for identical `producerProperties` and closed on simulation shutdown.

### Consumer Settings

Configured via `.consumeSettings(...)` (required for request-reply):

| Property | Default when absent | Behavior |
|---|---|---|
| `bootstrap.servers` | *(none)* | Required for request-reply actions at scenario materialization; throws `IllegalArgumentException` if missing. |
| `group.id` | `gatling-kafka-test-<uuid>` | Generated per shared reply consumer instance when omitted. |
| `auto.offset.reset` | `latest` | Injected by `KafkaProtocolBuilder.build` when absent. |
| `enable.auto.commit` | `true` | Injected by `KafkaProtocolBuilder.build` when absent. |
| `key.deserializer` | `org.apache.kafka.common.serialization.ByteArrayDeserializer` | Forced by `KafkaProtocolBuilder.build`. |
| `value.deserializer` | `org.apache.kafka.common.serialization.ByteArrayDeserializer` | Forced by `KafkaProtocolBuilder.build`. |

Shared reply consumers are reused for identical `consumerProperties`.

---

## Runtime Timers & Limits

| Parameter | Value | Where applied |
|---|---|---|
| Default protocol timeout | `60.seconds` | `KafkaProtocolBuilder.properties`, `withDefaultTimeout` |
| Reply consumer poll timeout | `100 ms` | Shared reply consumer poll loop |
| Reply consumer assignment-wait bound | `1000 ms` | Shared reply consumer hold between queued subscription changes |
| Reply consumer idle backoff | `1000 ms` | Shared reply consumer when no topics are subscribed |
| Fetch-position pass budget | `10000 ms` | Readiness check across all assigned partitions |
| Reply-timeout scan interval | `1000 ms` | Periodic timeout check per active reply channel |
| Idle reply-channel sweep interval | `1000 ms` | Background sweep checking for idle reply channels |
| Idle reply-channel grace period | `30000 ms` | Grace period after the last in-flight request completes before unsubscribing |
| Shutdown executor drain timeout | `5000 ms` | Executor drain wait during simulation shutdown |
| Schema Registry client cache capacity | `16` | `ConfluentSerdes.schemaRegistrySerde` |
| JSON streaming threshold | `200,000 bytes` | Payload size above which `jsonPath` / `jmesPath` parse a UTF-8 payload via streaming |

---

## Failure Reporting & Rejected Request Names

### Exception Formatting

Messages are formatted as `<SimpleClassName>: <message>` (trailing `$` stripped; falls back to full class name if simple name is empty; omits `: <message>` if null or blank). When `getCause` is non-null and distinct from the outer exception, appends ` (caused by <SimpleClassName>: <causeMessage>)`.

### Derived Request Names for Pre-Broker Rejections

When a request-reply fails before a record reaches the broker, it is logged under a derived request name and skips `session.logGroupRequestTimings`, so its interval stays out of the enclosing groups' response time. This holds for all three rejections, `[rejected: not delivered]` included:

| Condition | Reported request name |
|---|---|
| Configured `KafkaMatcher.requestMatch` returns `null` or throws | `<declaredName> [rejected: no correlation id]` |
| Reply-channel acquisition fails or times out | `<declaredName> [rejected: no reply channel]` |
| Producer callback or `send` call fails delivery | `<declaredName> [rejected: not delivered]` |

The `[rejected: ...]` suffix pattern is reserved; simulations should not declare request names ending with `[rejected: ...]`.

### Standard Error Messages

| Condition | Message pattern |
|---|---|
| Missing consumer `bootstrap.servers` on request-reply | `Request-reply requires consumer settings with a 'bootstrap.servers' entry: ...` |
| Missing producer `bootstrap.servers` | `Producer settings don't set the required 'bootstrap.servers' parameter` |
| Produce-only send failure | `Failed to send request to Kafka broker: <ExceptionType>: <message>` |
| Consumer failure broadcast | `Consumer failure: <ExceptionType>: <message>` (with `(caused by ...)` when wrapped) |
| Subscription requested after consumer failure | `Kafka consumer failed; dynamic consumer can no longer be used` / `Kafka consumer failed; tracker pool can no longer be used` (with cause) |
| Subscription requested after consumer close | `Kafka consumer is closed; topic subscription will not complete` |
| Topic unsubscribed before partition assignment | `Subscription to topic '<topic>' was removed before it was assigned` |
| `KafkaMatcher.requestMatch` throws | `Cannot correlate a reply: the configured message matcher (<MatcherName>) failed for this request. <ExceptionType>: <message>` |
| Reply timeout (no uncorrelatable replies seen) | `Reply timeout after <ms> ms` |
| Reply timeout (uncorrelatable replies observed on topic) | `Reply timeout after <ms> ms. Replies also arrived on this reply topic that <MatcherName> could not read a correlation id from, ...` |
| In-flight correlation id collision | `Match id reused while a request was still in flight on it (<bytes>); ...` |
| `null` payload in content or `avroBody` check | `the reply carries no payload, so there is nothing to check against` |
| `simpleCheck` returned `false` | `Kafka record check failed` |
| Released channel receiving late registration | `Reply channel was released after going idle` |

---

## Logging

- `DEBUG`: logs record send/receive summaries with a formatted key (`text(utf-8,len=N,"...")` with printable UTF-8 text logged in full after escaping, `null` when absent, `bytes(len=0)` for empty byte arrays, or `bytes(len=N,hex=...)` capped at 24 bytes for binary data).
- `TRACE`: logs full `KafkaProtocolMessage` details including `producerTopic`, `consumerTopic`, key, value, and header count.
- `WARN`: logs uncorrelatable replies (`No correlation id in reply #<count>: <matcher> could not read one from key=... value=...`) and late delivery failures after timeout.

---

## Local Docker Compose Stack (`docker-compose.kafka.yml`)

| Service | Container name | Image | Host Port(s) | Notes |
|---|---|---|---|---|
| `zookeeper` | `gatling-kafka-zookeeper` | `confluentinc/cp-zookeeper:7.9.5` | `2181` | Zookeeper client port |
| `kafka` | `gatling-kafka-broker` | `confluentinc/cp-kafka:7.9.5` | `9092` (container), `9093` (`localhost:9093`) | `KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"`, `group.initial.rebalance.delay.ms` left at broker default (3000 ms) |
| `schema-registry` | `gatling-kafka-schema-registry` | `confluentinc/cp-schema-registry:7.9.5` | `9094` | `http://localhost:9094`; starts after `topic-init` completes, with healthcheck on `/subjects` (supports `up -d --wait`) |
| `topic-init` | `gatling-kafka-topic-init` | `confluentinc/cp-kafka:7.9.5` | — | Pre-creates test and example topics (`myTopic1`–`8`, `test.t*`, `load.*`, `ex.{scala,java,kotlin}.*`) |
