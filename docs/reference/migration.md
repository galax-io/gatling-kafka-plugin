# Migration Guide Reference

Version-by-version upgrade paths and breaking or behavioral changes across `gatling-kafka-plugin` release lines.

## Supported Upgrade Paths

| Current line | Target line | Summary |
|---|---|---|
| `0.22.x` / RC | `1.0.0` | Remove protocol-level `.topic(...)` calls; set topic on each request builder. Remove `messageCheck`. |
| `0.20.3` | `1.0.x` | Move from Gatling `3.11.5` to `3.13.x`, update request-reply consumer settings, refresh examples. |
| `0.21.x` | `1.0.x` | Stay on Gatling `3.13.x`, review request-reply defaults and DSL surface. |
| `0.20.x` or older | `1.0.x` | Full refresh: consume-only (`consumeFrom`, `consumeAny`, `keyForTracking`, `saveAs`), per-action matchers (`requestMatchBy`, `replyMatchBy`), and ScalaPB helpers (`KafkaProtobufDsl`, `protobufBody`) are absent. |
| `1.0.x` – `1.2.x` | `1.3.x` | Build-file only: Schema Registry Avro users must declare `io.confluent` artifacts and resolver with `kafka-clients` exclusion. |
| `1.3.x` | `2.0.0` | Source-breaking removals of non-working or unreachable APIs (`send(...)` without topic, `kafka-streams-scala` transitive dep, `responseCode`, `RequestBuilder` trait, `LazyGenericAvroSerde`). |
| `2.0.x` | `2.1.0` | No source break. Failure messages include exception types, and pre-broker rejections report under `<name> [rejected: ...]`. |
| `2.1.x` – `2.2.x` | `2.3.0` | No source break. Java/Kotlin builders `check(...)`, `matchByValue()` and `matchByMessage(...)` return a new builder: use the returned value. The schema of an Avro key is looked up under `<topic>-key`: register it there. Large JSON replies are read in the charset of `content_encoding`. `[rejected: not delivered]` stays out of enclosing group time, thrown send/serializer/matcher errors are reported cleanly, reply topics stay subscribed during acquisition, and a record-handling failure ends the reply consumer. A string handed to the DSL is resolved as a Gatling EL expression exactly once: a `#{...}` that a function returns, that `cf(...)` wraps, or that the session holds is sent as it is, so write the expression as a string instead. A Java/Kotlin produce-only `topic("...")` is resolved from the session. The parts of the 2.x API that `3.0.0` will replace are deprecated, so compilers start to warn; `3.0.0` is not released, so there is nothing to migrate to yet. |

---

## Upgrading to `2.3.0`

### Java and Kotlin Builders Return a New Builder

`RequestReplyBuilder.check(...)` (both overloads), `KafkaProtocolBuilder.matchByValue()` and `KafkaProtocolBuilder.matchByMessage(extractor)` used to change the builder they were called on. They now leave it unchanged and return a new one, as the Scala DSL does, so two builders made from a shared base no longer see each other's checks or matcher.

Chained calls need no change. Code that ignores the returned value still compiles, but no longer gets the check or the matcher:

```java
// Before: worked, because the call changed `protocol`
protocol.matchByValue();

// 2.3.0 and later
var byValue = protocol.matchByValue();
```

### Schema of an Avro Key Is Looked Up Under `<topic>-key`

`serdeClass` and `ConfluentSerdes.schemaRegistrySerde` used to look up every schema under `<topic>-value`, including the schema of a key. A key's schema is now looked up under `<topic>-key`, the subject Schema Registry's default naming gives it. Values are still looked up under `<topic>-value`.

| Request | Before `2.3.0` | `2.3.0` and later |
|---|---|---|
| Avro key registered under `<topic>-key` | not sent | sent |
| Avro key registered under `<topic>-value` only | sent | not sent: `Subject '<topic>-key' not found` |
| Key of any other type | unchanged | unchanged |

Affected are requests that use one of these two serdes for the key. Before upgrading, register the key's schema under `<topic>-key`; see [How to test Kafka topics with Avro and Confluent Schema Registry](../how-to/use-avro-and-schema-registry.md#register-the-schemas). A request that is not sent appears in the report's Errors section only and is not counted by `failedRequests`.

`KafkaDsl.avro`, `Predef.avroSerde` and custom serdes behave as before.

### Large JSON Replies Are Read in Their Own Charset

`jsonPath` and `jmesPath` now apply the `content_encoding` header to replies above 200,000 bytes too. Such replies used to fail the check when they held non-ASCII characters in a charset outside the UTF family, for example `windows-1251`.

The charset of a large reply used to be detected from its bytes. It is now taken from the header, or from `gatling.core.encoding` when there is no header, as it always was for small replies. If your large replies are UTF-8 but the header or the Gatling setting names another charset, correct that setting.

A byte order mark at the start of a JSON reply is skipped at any size.

### `avro4s` Read Failures Name the Record

A payload that cannot be read fails with `SerializationException: Could not read <record> from topic <topic>: the payload is <n> bytes` and keeps the original error as its cause. An empty or truncated payload used to fail with a bare `EOFException`.

### `avroBody` Failures Keep the Serde's Own Message

When a serde cannot read a reply, `avroBody` now reports the exception the serde threw and its cause. It used to report the deepest cause only. This applies to every serde.

| Before `2.3.0` | `2.3.0` and later |
|---|---|
| `... extraction crashed: j.i.EOFException` | `... extraction crashed: SerializationException: Could not read <record> from topic <topic>: the payload is 0 bytes (caused by EOFException)` |

Dashboards or scripts that match the old text need the new one. Which replies fail has not changed.

### A Late Delivery Failure No Longer Ends Another Step's Request

When several request-reply steps shared a reply topic and a matcher and reused a correlation id, for example a record key, a delivery failure that arrived after its own request had ended could end the request of another step. That request was reported as `<name> [rejected: not delivered]` and its reply was lost. It now waits for its own reply. No change is needed in simulations.

### Undelivered Requests Stay Out of Group Response Time

A request-reply reported as `<name> [rejected: not delivered]` no longer adds its interval to enclosing groups' response time. All three rejection names (`no correlation id`, `no reply channel`, `not delivered`) now skip `session.logGroupRequestTimings` while remaining KOs under their `[rejected: ...]` names.

### Thrown Producer, Serializer, and Matcher Errors and `null` Keys

- An exception thrown synchronously by the producer's `send` produces a single KO (even if the delivery callback also fires) and lets the virtual user continue, with and without throttling.
- A key or value serializer that throws (or cannot be instantiated) fails the request with its exception type and cause.
- A key expression that evaluates to `null` skips key serialization and publishes a record without a key (`null`).
- A `matchByMessage` / `KafkaMatcher.requestMatch` function that throws is rejected under `<name> [rejected: no correlation id]` with its exception type and cause.

### Reply Topic Lifecycle and Record-Handling Failures

- Reply topics are no longer unsubscribed while a request is acquiring them, and queued subscription changes are applied in submission order with a `1000 ms` assignment-wait bound and a `100 ms` poll timeout between changes (reduced from `1000 ms`).
- If handling a polled record throws an `Exception`, the shared reply consumer stops delivering remaining records in that batch, latches the failure, shuts down, and refuses further subscriptions and requests with that cause.
- A failed tracker handover releases its acquired reply channel reference.
- Fetch positions are re-resolved only after the partition assignment changes (or after a failed pass).

### Strings Are Resolved Once, Data Is Sent as It Is

A string key or value used to be resolved as a Gatling EL expression again just before it was sent. A session value or a function result that happened to hold `#{` was changed, or failed the request. Now only the string you hand to the DSL is an expression, as in Gatling itself.

With `id = 42` and `raw = "a #{id} b"` in the session:

| Key or value | Before `2.3.0` | `2.3.0` and later |
|---|---|---|
| Scala, Java, Kotlin: `"key-#{id}"` | `key-42` | `key-42` |
| Scala: `"#{raw}"` | `a 42 b` | `a #{id} b` |
| Scala: `"\\#{id}"` (escaped) | `42` | `#{id}` |
| A function returning `"key-#{id}"` | `key-42` | `key-#{id}` |
| Java, Kotlin: `stringExp(cf("key-#{id}"))` | `key-42` | `key-#{id}` |
| A `null` string value, literal or returned by a function | the request failed to build | sent as `null` |

If a function of yours returns an expression, or you wrap one in `cf(...)`, hand over the string itself. The code still compiles without this change, but sends the text `#{...}`:

| Language | Replace | With |
|---|---|---|
| Scala | `(_: Session) => "key-#{id}".success` | `"key-#{id}"` |
| Java | `stringExp(session -> "key-#{id}")` | `stringExp("key-#{id}")` |
| Java, Kotlin | `stringExp(cf("key-#{id}"))` | `stringExp("key-#{id}")` |
| Kotlin | `stringExp { "key-#{id}" }` | `stringExp("key-#{id}")` |

Gatling `3.13.x` drops the text between the start of the string, or the previous expression, and an escaped `\#{`: `"key-\\#{id}"` yields `#{id}`. This is [gatling/gatling#4692](https://github.com/gatling/gatling/issues/4692), fixed in Gatling `3.15.1`. Until then, return such text from a function.

### Java and Kotlin: a Produce-Only Topic Comes from the Session

`kafka("...").topic("orders-#{region}")` used to send the literal name `orders-#{region}`, which Kafka refuses, so every request failed. The topic is now resolved for every virtual user, as `requestTopic(...)` and `replyTopic(...)` already were. A missing attribute fails the request with Gatling's own message.

### Java and Kotlin: a Malformed Expression Fails Before the Run

A malformed key or value such as `"key-#{"` used to fail every request. It now fails while the scenario is built.

### The API That `3.0.0` Replaces Is Deprecated

The deprecations change no signature and nothing in how simulations run. Compilers now warn about the parts of the API that `3.0.0` will replace.

`3.0.0` is not released, so there is nothing to migrate to yet. Keep using the 2.x API and silence the warnings if they get in the way.

| Used today | In `3.0.0` |
|---|---|
| Scala protocol settings: `producerSettings`, `properties`, `consumeSettings`, `timeout`, `withDefaultTimeout`, `matchByValue`, `matchByMessage`. Types: `KafkaProtocolBuilder` and its steps, `KafkaProtocol`, `KafkaComponents`, `KafkaMatcher` and its implementations | `kafka.brokers(...)`, `.security(...)`, `.schemaRegistry(...)` and new correlation and reply deadline settings |
| Scala requests: `topic`, `send`, `requestReply`, `requestTopic`, `replyTopic`. Types: `KafkaRequestBuilderBase` and its steps, `KafkaRequestBuilder`, `KafkaAttributes`, `KafkaProtocolMessage`, `KafkaRequestActionBuilder`, `KafkaRequestReplyActionBuilder` | `kafka("...").produce(...)`, `.call(...)`, `.expect(...)` and `kafka.mark(...)` |
| Scala serdes and checks: `serdeClass`, `avroSerde`, `serdeAvro4s`, `ConfluentSerdes`, `avroBody`, `AvroBodyCheckBuilder`, `simpleCheck`, `check` on a request-reply | `Codec.*` and new reply checks |
| Transport classes: `KafkaSender`, `DynamicKafkaConsumer`, `KafkaMessageTracker`, `KafkaMessageTrackerPool` | `ProducerDispatch` and `TopicIntake` |
| Java and Kotlin: every type in `org.galaxio.gatling.kafka.javaapi` | A new immutable API. `KafkaDsl` and `KafkaProtocolBuilder` keep their names, but not their methods |

In Scala, `kafka`, `Predef` and the implicit serdes of plain types such as `String` and `Long` are not deprecated.

#### Silencing the Warnings

You need this if your build treats warnings as errors. Each setting covers a whole build, a whole file or, for the Java annotation, a class.

**Scala**, in `build.sbt`. Only the warnings about this plugin are silenced:

```scala
scalacOptions += "-Wconf:cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*:s"
```

**Java**, on the simulation class or as a `javac` option. `@SuppressWarnings("removal")` on a class covers its calls and its `import static` of `KafkaDsl`, whose methods carry the mark instead of the class. The option silences every removal warning of the build, not only those about this plugin:

```text
-Xlint:-removal
```

A few Java methods take a Scala type of the plugin, such as `KafkaProtocolMessage`. Java reports those types as deprecated, not as marked for removal, and only if deprecation warnings are on, for example with `-Xlint:all`. In that case add:

```text
-Xlint:-deprecation
```

**Kotlin**, as the first line of the simulation file. It silences every deprecation warning in the file. `@Suppress` on a class does not cover its imports:

```kotlin
@file:Suppress("DEPRECATION")
```

---

## Upgrading to `2.1.0`

No changes to the Scala DSL, `javaapi` facade, protocol settings, or wire formats. Four behavioral/reporting changes apply:

### Failure Messages Include Exception Types

Failure messages prefix the exception's simple class name and append `(caused by <CauseClass>: <causeMessage>)` when a cause is present:

| Path | Before `2.1.0` | `2.1.0` and later |
|---|---|---|
| Request-reply delivery or reply-channel failure | `Expiring 1 record(s) for t-0` | `TimeoutException: Expiring 1 record(s) for t-0` |
| Produce-only send failure | `Failed to send request to Kafka broker: Expiring 1 record(s) for t-0` | `Failed to send request to Kafka broker: TimeoutException: Expiring 1 record(s) for t-0` |
| Consumer failure | `Consumer failure: <text>` (or `Consumer failure: null`) | `Consumer failure: <ExceptionType>: <text>` (with `(caused by ...)` when wrapped) |

Any simulation or log parser matching exact failure strings must account for the `<ExceptionType>: ` prefix.

### `KafkaMessageTracker.SendFailed.errorType` Deprecated

- `errorType: Option[String] = None` is ignored and always carries `None`; failure types now travel in `errorMessage`.
- The field remains present on the `SendFailed` case class for binary compatibility in `2.x`.

### Pre-Broker Rejections Use Derived Request Names

Requests rejected before reaching the broker report under a derived name (action-side rejections `no correlation id` and `no reply channel` also do not record into enclosing group response-time timings):

| Rejection condition | Reported request name |
|---|---|
| `KafkaMatcher.requestMatch` returned `null` | `<your name> [rejected: no correlation id]` |
| Reply channel acquisition failed or timed out | `<your name> [rejected: no reply channel]` |
| Producer delivery failed | `<your name> [rejected: not delivered]` |

- `global.failedRequests` and `global.allRequests` counts remain unchanged, and `global.responseTime` still includes all samples.
- `details("<your name>").failedRequests` no longer includes these rejections; assert against `details("<your name> [rejected: ...]")` instead.
- Request names ending in `[rejected: ...]` are reserved.
- Reply timeouts continue to report under `<your name>`.

### Missing Consumer `bootstrap.servers` Fails at Materialization

If a scenario contains a request-reply action and its protocol lacks `bootstrap.servers` in consumer settings, `KafkaRequestReplyAction` throws `IllegalArgumentException` during scenario materialization (after `before {}` hooks run and before `after {}` is reached). Produce-only protocols (`kafka.properties(...)`) without request-reply actions are unaffected.

### Reply Timeouts Qualify Uncorrelatable Replies

If at least one reply arrived on the reply topic during the tracker's lifetime from which the configured `KafkaMatcher` returned `null`, subsequent reply timeouts append a diagnostic clause naming the matcher and its remediation (without a per-timeout count in the message; counts are logged at `WARN`).

---

## Upgrading from `1.3.x` to `2.0.0`

| Removed / Changed API | Replacement / Action |
|---|---|
| `send(...)` directly on `kafka("name")` (Scala and Java, including `sendWithClass`) | Call `.topic("...")` or `.requestReply.requestTopic(...).replyTopic(...)` first. |
| `sessionWindowedSerde`, `consumedFromSerde`, transitive `kafka-streams-scala` | Removed; declare `org.apache.kafka:kafka-streams-scala_2.13` directly if needed. |
| `KafkaProtocolMessage.responseCode` | Removed (was always `None`); drop reads. |
| `KafkaCheckType.ResponseCode` | Removed; use `KafkaCheckType.Simple`. |
| Scala `RequestBuilder[+K, +V]` trait | Folded into concrete case class `KafkaRequestBuilder[+K, +V]`. Java `javaapi.request.builder.RequestBuilder` constructor now wraps `KafkaRequestBuilder<K, V>`. |
| `LazyGenericAvroSerde` | Removed; `Predef.avroSerde` and `KafkaChecks.avroSerde` are `lazy val`s. |
| `KafkaAttributes.producerTopic` | Changed from `Option[Expression[String]]` to `Expression[String]`. |
| Java produce-only request name (`kafka("name").topic(...)`) | Now resolves Gatling EL expressions (`#{...}`), matching request-reply. Escape literal braces with `\#{...}`. |
| `KafkaCheckMaterializer.avroBody` and `KafkaMessagePreparer.avroPreparer` | Removed (unreachable); continue using `KafkaCheckSupport.avroBody` (Scala) and `KafkaDsl.avroBody(serde)` (Java). |
| `timeout` / `withDefaultTimeout` on `KPProducerSettingsStep` | Removed; call `.timeout(...)` or `.withDefaultTimeout` after `.consumeSettings(...)`, or use `kafka.properties(...)` for produce-only. |

---

## Upgrading from `1.2.x` to `1.3.x`

- Core Kafka client changed from Confluent `7.9.x-ce` to Apache `org.apache.kafka:kafka-clients:3.9.x` (resolvable from Maven Central).
- `io.confluent:kafka-avro-serializer` and `io.confluent:kafka-streams-avro-serde` changed to `provided` scope.
- Plain serialization and `avro4s` users require no build changes and can drop the Confluent repository.
- Schema Registry Avro users must add the Confluent resolver (`https://packages.confluent.io/maven/`) and both artifacts with `<exclusion>` / `.exclude("org.apache.kafka", "kafka-clients")`. Missing them compiles but throws `NoClassDefFoundError: io/confluent/kafka/streams/serdes/avro/GenericAvroSerde` at runtime.
- `sessionWindowedSerde` and `consumedFromSerde` deprecated (removed in `2.0.0`).

---

## Upgrading to `1.2.0`

- **Keyless request-reply under key matching**: Requests where `KafkaMatcher.requestMatch` returns `null` fail immediately instead of colliding on an empty byte array. Set a key or use `matchByValue` / `matchByMessage`.
- **Tombstone replies (`value == null`)**: Content checks (`bodyString`, `substring`, `bodyBytes`, `jsonPath`, `jmesPath`, `xpath`, `avroBody`) fail cleanly instead of throwing and stranding the virtual user. Empty payloads (`Array.emptyByteArray`) remain distinct from `null`. Any exception thrown inside a check is caught and reported as KO while continuing the virtual user.
- **Keyless messages on the wire**: `null` keys are sent as `null` instead of `Array.emptyByteArray`. Keyless sends to `cleanup.policy=compact` topics fail at the broker with `InvalidRecordException`.

---

## Upgrading to `1.1.0`

- **Register-before-send**: Tracker acquisition and pending registration occur before `KafkaSender.send`. If reply-channel acquisition fails, the request is not published.
- **Latency boundary**: Request-reply latency measurement starts when the record is handed to `KafkaSender` (including the produce leg, excluding channel acquisition).

---

## Upgrading to `1.0.0` (`0.20.x` – `0.22.x`)

- Protocol-level `kafka.topic(...)` removed; set topics per request via `.topic(...)` or `.requestTopic(...).replyTopic(...)`.
- `messageCheck` removed; use `simpleCheck` or standard Gatling checks (`jsonPath`, `bodyString`, etc.).
- Request-reply runtime moved from `KafkaStreams` to `KafkaConsumer`: replace `application.id` with `group.id` and remove `default.key.serde` / `default.value.serde`.
- Removed `0.x` DSL surfaces (`consumeFrom`, `consumeAny`, `keyForTracking`, `saveAs`, `requestMatchBy`, `replyMatchBy`, `partition`, `timestamp`, `silent`, `KafkaProtobufDsl` / `protobufBody`) are not present on `1.x` or `2.x`.
