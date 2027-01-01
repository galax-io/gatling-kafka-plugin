# Java & Kotlin DSL Reference

Public Java facade under `org.galaxio.gatling.kafka.javaapi`, usable from both Java and Kotlin simulations.

## Entry Point

### `org.galaxio.gatling.kafka.javaapi.KafkaDsl`

Static entry point class.

```java
import static org.galaxio.gatling.kafka.javaapi.KafkaDsl.*;
```

```kotlin
import org.galaxio.gatling.kafka.javaapi.KafkaDsl.*
```

#### Protocol and Request Entry Methods

| Method | Signature | Returns |
|---|---|---|
| `kafka()` | `public static KafkaProtocolBuilderBase kafka()` | `KafkaProtocolBuilderBase` |
| `kafka(requestName)` | `public static KafkaRequestBuilderBase kafka(String requestName)` | `KafkaRequestBuilderBase` (resolves `requestName` as a Gatling EL expression) |

#### Check Methods

| Method | Signature | Returns |
|---|---|---|
| `simpleCheck` | `public static io.gatling.javaapi.core.CheckBuilder simpleCheck(Function<KafkaProtocolMessage, Boolean> f)` | `CheckBuilder` with type `KafkaCheckType.Simple` |
| `avroBody` | `public static CheckBuilder.Find<Object, KafkaProtocolMessage, GenericRecord> avroBody()` | Scala `CheckBuilder.Find` backed by `KafkaChecks.avroSerde()`; `RequestReplyBuilder.check` does not accept it |
| `avroBody` | `public static <T> io.gatling.javaapi.core.CheckBuilder.Find<T> avroBody(Serde<T> serde)` | `CheckBuilder.Find<T>` with type `KafkaCheckType.Simple`: the reply read with `serde`, for `RequestReplyBuilder.check` |

#### Serde Methods

| Method | Signature | Returns |
|---|---|---|
| `avroSerde` | `public static <T extends IndexedRecord> Serde<T> avroSerde(String schemaRegUrl, Class<T> type)` | A `Serde<T>` for a generated class (`SpecificRecord`), read as itself, or for `GenericRecord`. Schemas are looked up and never registered. A generated class has to be [trusted by Avro](../how-to/use-avro-and-schema-registry.md#trust-your-generated-classes) |

#### Expression Builders

Defined in `KafkaDsl` and `org.galaxio.gatling.kafka.javaapi.request.expressions`:

- **`JExpression<T>`**: `@FunctionalInterface public interface JExpression<T> extends java.util.function.Function<io.gatling.javaapi.core.Session, T>`
- **`ExpressionBuilder<V>`**: abstract holder pairing `JExpression<V>`, `Class<V>`, and `Serde<V>`.
- **`cf(T t)`**: `public static <T> JExpression<T> cf(T t)` — wraps a constant value as a `JExpression<T>`. The value is sent as it is: `stringExp(cf("#{id}"))` sends the text `#{id}`, `stringExp("#{id}")` resolves it.

| `KafkaDsl` helper | Overloads | Underlying `Serde` |
|---|---|---|
| `stringExp` | `(String v)`, `(JExpression<String> f)` | `Serdes.String()` |
| `floatExp` | `(Float v)`, `(JExpression<Float> f)` | `Serdes.Float()` |
| `doubleExp` | `(Double v)`, `(JExpression<Double> f)` | `Serdes.Double()` |
| `shortExp` | `(Short v)`, `(JExpression<Short> f)` | `Serdes.Short()` |
| `integerExp` | `(Integer v)`, `(JExpression<Integer> f)` | `Serdes.Integer()` |
| `longExp` | `(Long v)`, `(JExpression<Long> f)` | `Serdes.Long()` |
| `byteBufferExp` | `(ByteBuffer v)`, `(JExpression<ByteBuffer> f)` | `Serdes.ByteBuffer()` |
| `byteArrayExp` | `(byte[] v)`, `(JExpression<byte[]> f)` | `Serdes.ByteArray()` |
| `bytesExp` | `(Bytes v)`, `(JExpression<Bytes> f)` | `Serdes.Bytes()` |
| `avro` | `(Object o, SchemaRegistryClient client)`, `(JExpression<Object> s, SchemaRegistryClient client)` | `KafkaAvroSerializer(client)` / `KafkaAvroDeserializer(client)` |
| `avro` | `(JExpression<Object> s, Serializer<Object> ser, Deserializer<Object> deser)` | `Serdes.serdeFrom(ser, deser)` |

**Strings and expressions**: a `String` handed to `send(...)`, `stringExp(String)`, or `sendWithClass(...)` and the class-based `send(...)` with `String.class` is a Gatling EL expression. It is compiled once, when the request is built, so a malformed one fails before the run starts. What a `JExpression<String>` returns and what the session holds is data and is sent as it is, even if it holds `#{...}`. A `null` key publishes without a key; a `null` value is sent as `null`.

**Errors**: `avro(...)` requires `io.confluent:kafka-avro-serializer` on the runtime classpath; invoking it without the dependency raises `NoClassDefFoundError`.

---

## Protocol Builders

Defined in `org.galaxio.gatling.kafka.javaapi.protocol`.

### `KafkaProtocolBuilderBase`

- **`properties(Map<String, Object> producerSettings)`**:
  - **Returns**: `KafkaProtocolBuilder` (produce-only, `timeout = 60s`).
  - **Errors**: Throws `IllegalArgumentException` at scenario build time if `bootstrap.servers` is absent.
- **`producerSettings(Map<String, Object> ps)`**:
  - **Returns**: `KPProducerSettingsStep`

### `KPProducerSettingsStep`

- **`consumeSettings(Map<String, Object> cs)`**:
  - **Returns**: `KPConsumeSettingsStep`

### `KPConsumeSettingsStep`

- **`timeout(Duration timeout)`**:
  - **Returns**: `KafkaProtocolBuilder`
- **`withDefaultTimeout()`**:
  - **Returns**: `KafkaProtocolBuilder` with `Duration.ofSeconds(60)`.

### `KafkaProtocolBuilder`

Implements `io.gatling.javaapi.core.ProtocolBuilder`.

- **`matchByValue()`**:
  - **Returns**: a new `KafkaProtocolBuilder` configured with `KafkaValueMatcher`, leaving the receiver unchanged.
- **`matchByMessage(Function1<KafkaProtocolMessage, byte[]> keyExtractor)`**:
  - **Returns**: a new `KafkaProtocolBuilder` configured with `KafkaMessageMatcher(keyExtractor)`, leaving the receiver unchanged.
  - **Notes**: In Java, a method reference such as `this::extractId` converts to `scala.Function1`; in Kotlin, pass a lambda `{ msg: KafkaProtocolMessage -> ... }`. The extractor must return `null` when no correlation id is present.
- **`protocol()`**:
  - **Returns**: `io.gatling.core.protocol.Protocol`

---

## Request Builders

Defined in `org.galaxio.gatling.kafka.javaapi.request.builder`.

### `KafkaRequestBuilderBase`

- **`topic(String producerTopic)`** — resolves `producerTopic` as a Gatling EL expression, so the topic can come from the session: `topic("orders-#{region}")`.
  - **Returns**: `OnlyPublishStep`
- **`requestReply()`**:
  - **Returns**: `ReqRepBase`

### `OnlyPublishStep`

Produces a `RequestBuilder<K, V>` (implementing `io.gatling.javaapi.core.ActionBuilder`).

#### Typed Key/Value Overloads

- `send(String key, String payload)` / `(String key, String payload, Headers headers)` / `(String key, String payload, JExpression<Headers> headers)` -> `RequestBuilder<String, String>`
- `send(String key, double v)` -> `RequestBuilder<String, Double>` (also `send(Integer key, Long payload)` -> `RequestBuilder<Integer, Long>`)
- `send(ExpressionBuilder<K> key, ExpressionBuilder<V> payload)` / `(..., Headers)` / `(..., JExpression<Headers>)` -> `RequestBuilder<K, V>`
- Mixed `ExpressionBuilder` and literal primitive/string/byte overloads for `String`, `Float`, `Double`, `Short`, `Integer`, `Long`, `ByteBuffer`, `Bytes`, `byte[]` in either key or value position (each with optional `Headers` or `JExpression<Headers>`).

#### Keyless and Class-Based Overloads

- `send(String string)` / `send(String string, Headers headers)` -> `RequestBuilder<Object, String>`
- `send(Integer value)` -> `RequestBuilder<Object, Integer>`
- `send(Long value)` -> `RequestBuilder<Object, Long>`
- `sendWithClass(V payload, Class<V> vClass)` -> `RequestBuilder<Object, V>` (key is `None`, value serialized via `Serdes.serdeFrom(vClass)`)
- `sendWithClass(V payload, Class<V> vClass, Headers headers)` -> `RequestBuilder<Object, V>` (key is `null`, value serialized via `Serdes.serdeFrom(vClass)`)

### `ReqRepBase`

- **`requestTopic(String inputTopic)`** — resolves `inputTopic` as a Gatling EL expression. Returns `RRInTopicStep`.
- **`requestTopic(JExpression<String> inputTopic)`** — evaluates `inputTopic` per session. Returns `RRInTopicStep`.

### `RRInTopicStep`

- **`replyTopic(String outputTopic)`** — resolves `outputTopic` as a Gatling EL expression. Returns `RROutTopicStep`.
- **`replyTopic(Function<io.gatling.javaapi.core.Session, String> outputTopic)`** — evaluates `outputTopic` per session. Returns `RROutTopicStep`.

### `RROutTopicStep`

Produces a `RequestReplyBuilder<K, V>` (implementing `io.gatling.javaapi.core.ActionBuilder`).

#### Overloads

- `send(String key, String payload)` / `(..., Headers)` / `(..., JExpression<Headers>)` -> `RequestReplyBuilder<String, String>`
- `send(ExpressionBuilder<K> key, ExpressionBuilder<V> payload)` / `(..., Headers)` / `(..., JExpression<Headers>)` -> `RequestReplyBuilder<K, V>`
- Mixed `ExpressionBuilder` and literal overloads for `String`, `Float`, `Double`, `Short`, `Integer`, `Long`, `ByteBuffer`, `Bytes` in either key or value position (each with optional `Headers` or `JExpression<Headers>`).
- `send(K key, V payload, Class<K> keyClass, Class<V> payloadClass)` / `(..., Headers, Class<K>, Class<V>)` / `(..., JExpression<Headers>, Class<K>, Class<V>)` -> `RequestReplyBuilder<K, V>` (uses `Serdes.serdeFrom(keyClass)` and `Serdes.serdeFrom(payloadClass)`).
- `send(K key, V payload, Class<K> keyClass, Class<V> payloadClass, Serializer<V> ser, Deserializer<V> de)` / `(..., Headers, ...)` / `(..., JExpression<Headers>, ...)` -> `RequestReplyBuilder<?, ?>` (uses `Serdes.serdeFrom(keyClass)` and `Serdes.serdeFrom(ser, de)`).

### `RequestReplyBuilder<K, V>`

- **`check(CheckBuilder... checks)`** -> a new `RequestReplyBuilder<K, V>`, leaving the receiver unchanged.
- **`check(List<CheckBuilder> checks)`** -> a new `RequestReplyBuilder<K, V>`, leaving the receiver unchanged.

---

## Check Materialization (`KafkaChecks`)

Defined in `org.galaxio.gatling.kafka.javaapi.checks.KafkaChecks` and `KafkaCheckType`.

Supported `io.gatling.javaapi.core.CheckBuilder` types:

| CheckType | Source |
|---|---|
| `CoreCheckType.BodyBytes` | `io.gatling.javaapi.core.CoreDsl.bodyBytes()` |
| `CoreCheckType.BodyString` | `io.gatling.javaapi.core.CoreDsl.bodyString()` |
| `CoreCheckType.Substring` | `io.gatling.javaapi.core.CoreDsl.substring(...)` |
| `CoreCheckType.XPath` | `io.gatling.javaapi.core.CoreDsl.xpath(...)` |
| `CoreCheckType.JsonPath` | `io.gatling.javaapi.core.CoreDsl.jsonPath(...)` |
| `CoreCheckType.JmesPath` | `io.gatling.javaapi.core.CoreDsl.jmesPath(...)` |
| `KafkaCheckType.Simple` | `org.galaxio.gatling.kafka.javaapi.KafkaDsl.simpleCheck(...)` |

- **Errors**: Passing any unsupported `CoreCheckType` throws `IllegalArgumentException("Kafka DSL doesn't support <type>")`.
- **`KafkaChecks.avroSerde`**: `lazy val avroSerde: Serde[GenericRecord]` backed by `ConfluentSerdes.newAvroSerde()`.
