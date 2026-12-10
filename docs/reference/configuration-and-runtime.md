# Configuration, Runtime & Compatibility Reference

Versions, dependency coordinates, protocol property injection, runtime defaults, failure strings, and local broker configuration derived from `build.sbt`, `project/Dependencies.scala`, `docker-compose.kafka.yml`, and `src/main/`.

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

Defined in `build.sbt`, `project/Dependencies.scala`, `project/build.properties`, and `examples/`:

| Artifact / Tool | Version | Scope / Role |
|---|---|---|
| `org.galaxio:gatling-kafka-plugin_2.13` | `versionScheme = semver-spec` | Published artifact (Maven Central) |
| `org.scala-lang:scala-library` | `2.13.18` | Inherited (`compile`) |
| `org.apache.kafka:kafka-clients` | `3.9.2` | Inherited (`compile`) |
| `org.apache.avro:avro` | `1.12.2` | Inherited (`compile`) |
| `io.gatling:gatling-core`, `gatling-core-java` | `3.13.5` | `provided` |
| `com.sksamuel.avro4s:avro4s-core_2.13` | `4.1.2` | `provided` (optional, Maven Central) |
| `io.confluent:kafka-avro-serializer` | `7.9.10` | `provided` (optional, `https://packages.confluent.io/maven/`) |
| `io.confluent:kafka-streams-avro-serde` | `7.9.10` | `provided` (optional, `https://packages.confluent.io/maven/`) |
| `sbt` (plugin build) | `2.0.12` | Build tool |
| `gradle` (`examples/kotlin` wrapper) | `8.12` | Matches `io.gatling.gradle` `3.13.5.4` |

**POM publication contract**: `build.sbt` (`checkPublishedPom`) enforces that inherited (`compile`/`runtime`) scopes contain only `org.scala-lang:scala-library`, `org.apache.kafka:kafka-clients`, and `org.apache.avro:avro`, with no `io.confluent` or `-ce`/`-ccs` coordinates.

---

## Protocol Settings & Injected Defaults

### Producer Settings

Configured via `kafka.properties(...)` or `kafka.producerSettings(...)`:

| Property | Behavior |
|---|---|
| `bootstrap.servers` | Required. Throws `IllegalArgumentException("Producer settings don't set the required 'bootstrap.servers' parameter")` if absent when `KafkaComponents` initializes. |
| `key.serializer` | Forced to `org.apache.kafka.common.serialization.ByteArraySerializer` by `KafkaProtocolBuilder.build`. |
| `value.serializer` | Forced to `org.apache.kafka.common.serialization.ByteArraySerializer` by `KafkaProtocolBuilder.build`. |

Shared `KafkaSender` instances are keyed by a sorted key=value fingerprint of `producerProperties` and closed on `actorSystem.registerOnTermination`.

### Consumer Settings

Configured via `.consumeSettings(...)` (required for request-reply):

| Property | Default when absent | Behavior |
|---|---|---|
| `bootstrap.servers` | *(none)* | Required by `KafkaRequestReplyAction` at scenario materialization; throws `IllegalArgumentException` if missing. |
| `group.id` | `gatling-kafka-test-<uuid>` | Generated per `KafkaMessageTrackerPool` instance when omitted. |
| `auto.offset.reset` | `latest` | Injected by `KafkaProtocolBuilder.build` when absent. |
| `enable.auto.commit` | `true` | Injected by `KafkaProtocolBuilder.build` when absent. |
| `key.deserializer` | `org.apache.kafka.common.serialization.ByteArrayDeserializer` | Forced by `KafkaProtocolBuilder.build`. |
| `value.deserializer` | `org.apache.kafka.common.serialization.ByteArrayDeserializer` | Forced by `KafkaProtocolBuilder.build`. |

Shared `KafkaMessageTrackerPool` instances are keyed by a sorted key=value fingerprint of `consumerProperties`.

---

## Runtime Timers & Limits

| Parameter | Value | Where applied |
|---|---|---|
| Default protocol timeout | `60.seconds` | `KafkaProtocolBuilder.properties`, `withDefaultTimeout` |
| `DynamicKafkaConsumer` poll timeout | `1000 ms` | `DynamicKafkaConsumer.run` |
| `DynamicKafkaConsumer` idle backoff | `1000 ms` | `DynamicKafkaConsumer.idleBackoffMillis` |
| `DynamicKafkaConsumer` fetch-position pass budget | `10000 ms` | `DynamicKafkaConsumer.positionTimeoutMillis` (total across all assigned partitions) |
| Tracker timeout scan interval | `1000 ms` | `KafkaMessageTracker.triggerPeriodicTimeoutScan` |
| Tracker pool idle sweep interval | `1000 ms` | `KafkaMessageTrackerPool.idleSweepIntervalMillis` |
| Idle reply-channel grace period | `30000 ms` | `KafkaMessageTrackerPool.defaultIdleGraceMillis` |
| Shutdown executor drain timeout | `5000 ms` | `KafkaMessageTrackerPool.setupDrainTimeoutMillis` |
| Schema Registry client cache capacity | `16` | `ConfluentSerdes.schemaRegistrySerde` |
| JSON streaming threshold | `200,000 bytes` | `KafkaMessagePreparer.CharsParsingThreshold` |

---

## Failure Reporting & Rejected Request Names

Defined in `org.galaxio.gatling.kafka.actions.KafkaRequestFailureMessages` and `KafkaMessageTracker`.

### Exception Formatting (`failureCause`)

Messages are formatted as `<SimpleClassName>: <message>` (trailing `$` stripped; falls back to full class name if simple name is empty; omits `: <message>` if null or blank). When `getCause` is non-null and distinct from the outer exception, appends ` (caused by <SimpleClassName>: <causeMessage>)`.

### Derived Request Names for Pre-Broker Rejections

When a request-reply fails before a record reaches the broker, it is logged under a derived request name (action-side rejections `no correlation id` and `no reply channel` also skip `session.logGroupRequestTimings`):

| Condition | Reported request name |
|---|---|
| Configured `KafkaMatcher.requestMatch` returns `null` | `<declaredName> [rejected: no correlation id]` |
| Reply-channel acquisition fails or times out | `<declaredName> [rejected: no reply channel]` |
| Producer callback or `send` call fails delivery | `<declaredName> [rejected: not delivered]` |

The `[rejected: ...]` suffix pattern is reserved; simulations should not declare request names ending with `[rejected: ...]`.

### Standard Error Messages

| Condition | Message pattern |
|---|---|
| Missing consumer `bootstrap.servers` on request-reply | `Request-reply requires consumer settings with a 'bootstrap.servers' entry: ...` |
| Missing producer `bootstrap.servers` | `Producer settings don't set the required 'bootstrap.servers' parameter` |
| Produce-only send failure | `Failed to send request to Kafka broker: <failureCause>` |
| Consumer failure broadcast | `Consumer failure: <failureCause>` |
| Reply timeout (no uncorrelatable replies seen) | `Reply timeout after <ms> ms` |
| Reply timeout (uncorrelatable replies observed on topic) | `Reply timeout after <ms> ms. Replies also arrived on this reply topic that <MatcherName> could not read a correlation id from, ...` |
| In-flight correlation id collision | `Match id reused while a request was still in flight on it (<bytes>); ...` |
| `null` payload in content or `avroBody` check | `the reply carries no payload, so there is nothing to check against` |
| `simpleCheck` returned `false` | `Kafka record check failed` |
| Released channel receiving late registration | `Reply channel was released after going idle` |

---

## Logging (`KafkaLogging`)

- `DEBUG`: logs record send/receive summaries with `describeBytes(key)` (UTF-8 printable text length and escaped preview, `"null"` when `null`, or `bytes(len=N,hex=...)` capped at 24 bytes for binary data).
- `TRACE`: logs full `describeMessage` including topics, key, value, and header count.
- `WARN`: logs uncorrelatable replies (`No correlation id in reply #<count>: <matcher> could not read one from key=... value=...`) and late delivery failures after timeout.

---

## Local Docker Compose Stack (`docker-compose.kafka.yml`)

| Service | Container name | Image | Host Port(s) | Notes |
|---|---|---|---|---|
| `zookeeper` | `gatling-kafka-zookeeper` | `confluentinc/cp-zookeeper:7.9.5` | `2181` | Zookeeper client port |
| `kafka` | `gatling-kafka-broker` | `confluentinc/cp-kafka:7.9.5` | `9092` (container), `9093` (`localhost:9093`) | `KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"`, `group.initial.rebalance.delay.ms` left at broker default (3000 ms) |
| `schema-registry` | `gatling-kafka-schema-registry` | `confluentinc/cp-schema-registry:7.9.5` | `9094` | `http://localhost:9094` |
| `topic-init` | `gatling-kafka-topic-init` | `confluentinc/cp-kafka:7.9.5` | — | Pre-creates test and example topics (`myTopic1`–`8`, `test.t*`, `load.*`, `ex.{scala,java,kotlin}.*`) |
