# Scala DSL Reference

Entry points, protocol builders, request builders, serialization implicits, and check support for Scala simulations (`org.galaxio.gatling.kafka`).

## Entry Points

### `org.galaxio.gatling.kafka.Predef`

- **Signature**: `object Predef extends KafkaDsl`
- **Members**:
  - `val kafka: KafkaProtocolBuilder.type` — entry point for building a `KafkaProtocol`.
  - `def kafka(requestName: Expression[String]): KafkaRequestBuilderBase` — entry point for building a produce-only or request-reply action.
- **Implicit conversions** (from `KafkaDsl`):
  - `kafkaProtocolBuilder2kafkaProtocol(builder: KafkaProtocolBuilder): KafkaProtocol`
  - `kafkaRequestBuilder2ActionBuilder[K, V](builder: KafkaRequestBuilder[K, V]): ActionBuilder`
  - `listHeaderToHeaders(lh: Expression[List[Header]]): Expression[Headers]`
  - `listHeaderToExpression(lh: List[Header]): Expression[Headers]`

**Example**:

```scala
import io.gatling.core.Predef._
import org.galaxio.gatling.kafka.Predef._
```

---

## Protocol Builders

Defined in `org.galaxio.gatling.kafka.protocol`.

### `KafkaProtocolBuilder.properties`

Configures a produce-only protocol.

- **Signatures**:
  - `def properties(producerSettings: Map[String, Object]): KafkaProtocolBuilder`
  - `def properties(p: (String, AnyRef), ps: (String, AnyRef)*): KafkaProtocolBuilder`
- **Parameters**:
  - `producerSettings` / `p, ps` — Kafka producer properties (must include `bootstrap.servers`).
- **Returns**: `KafkaProtocolBuilder`
- **Defaults**: `consumeSettings = Map.empty`, `timeout = 60.seconds`, `messageMatcher = KafkaKeyMatcher`.
- **Errors**: Throws `IllegalArgumentException` during scenario materialization if `bootstrap.servers` is missing from producer settings.

### `KafkaProtocolBuilder.producerSettings`

Starts a request-reply protocol builder.

- **Signatures**:
  - `def producerSettings(ps: Map[String, AnyRef]): KPProducerSettingsStep`
  - `def producerSettings(pp: (String, AnyRef), pps: (String, AnyRef)*): KPProducerSettingsStep`
- **Parameters**:
  - `ps` / `pp, pps` — Kafka producer properties.
- **Returns**: `KPProducerSettingsStep`

### `KPProducerSettingsStep.consumeSettings`

Attaches consumer properties to a request-reply protocol builder.

- **Signatures**:
  - `def consumeSettings(cs: Map[String, AnyRef]): KPConsumeSettingsStep`
  - `def consumeSettings(cp: (String, AnyRef), cps: (String, AnyRef)*): KPConsumeSettingsStep`
- **Parameters**:
  - `cs` / `cp, cps` — Kafka consumer properties. Must include `bootstrap.servers` when used by any request-reply action.
- **Returns**: `KPConsumeSettingsStep`

### `KPConsumeSettingsStep.timeout` / `withDefaultTimeout`

Sets the reply timeout and consumer-assignment wait budget.

- **Signatures**:
  - `def timeout(t: FiniteDuration): KafkaProtocolBuilder`
  - `def withDefaultTimeout: KafkaProtocolBuilder`
- **Parameters**:
  - `t` — finite duration applied as both the reply timeout and the reply-topic assignment wait budget.
- **Returns**: `KafkaProtocolBuilder`
- **Defaults**: `withDefaultTimeout` sets `60.seconds`.

### `KafkaProtocolBuilder.matchByValue`

Configures correlation by record value (`KafkaValueMatcher`).

- **Signature**: `def matchByValue: KafkaProtocolBuilder`
- **Returns**: `KafkaProtocolBuilder`

### `KafkaProtocolBuilder.matchByMessage`

Configures correlation using a custom extractor (`KafkaMessageMatcher`).

- **Signature**: `def matchByMessage(keyExtractor: KafkaProtocolMessage => Array[Byte]): KafkaProtocolBuilder`
- **Parameters**:
  - `keyExtractor` — function extracting correlation bytes from a `KafkaProtocolMessage`. Must return `null` when no correlation id is present.
- **Returns**: `KafkaProtocolBuilder`

### `KafkaProtocolBuilder.build`

Builds the `KafkaProtocol` instance.

- **Signature**: `def build: KafkaProtocol`
- **Returns**: `KafkaProtocol(producerProperties, consumerProperties, timeout, messageMatcher)`
- **Defaults / Overrides**:
  - Sets producer `key.serializer` and `value.serializer` to `org.apache.kafka.common.serialization.ByteArraySerializer`.
  - Sets consumer `key.deserializer` and `value.deserializer` to `org.apache.kafka.common.serialization.ByteArrayDeserializer`.
  - Sets consumer `auto.offset.reset` to `"latest"` if absent.
  - Sets consumer `enable.auto.commit` to `"true"` if absent.

**Example**:

```scala
import scala.concurrent.duration._

val protocol = kafka
  .producerSettings("bootstrap.servers" -> "localhost:9093", "acks" -> "1")
  .consumeSettings("bootstrap.servers" -> "localhost:9093")
  .timeout(10.seconds)
  .matchByValue
```

---

## Request Builders

Defined in `org.galaxio.gatling.kafka.request.builder` and `org.galaxio.gatling.kafka.actions`.

### `KafkaRequestBuilderBase.topic`

Selects the produce-only path and sets the target topic.

- **Signature**: `def topic(producerTopic: Expression[String]): OnlyPublishStep`
- **Parameters**:
  - `producerTopic` — static string or Gatling `Expression[String]` resolving the destination topic.
- **Returns**: `KafkaRequestBuilderBase.OnlyPublishStep`

### `OnlyPublishStep.send` (value only)

Builds a keyless produce-only request.

- **Signature**: `def send[V: Serde: ClassTag](value: Expression[V]): KafkaRequestBuilder[Nothing, V]`
- **Parameters**:
  - `value` — payload expression. When `V` is `String`, a string handed to the method is compiled once as a Gatling EL expression; what a function or the session yields is sent as it is, even if it holds `#{...}`.
- **Returns**: `KafkaRequestBuilder[Nothing, V]`
- **Defaults**: `key = None`, `headers = None`, `keySerde = None`.
- **Errors**: If the value serializer throws (or cannot be instantiated), the request fails before send with `<ExceptionType>: <message>` (with `(caused by ...)` when wrapped).

### `OnlyPublishStep.send` (key, value, optional headers)

Builds a keyed produce-only request.

- **Signature**: `def send[K: Serde: ClassTag, V: Serde: ClassTag](key: Expression[K], value: Expression[V], headers: Expression[Headers] = List.empty[Header]): KafkaRequestBuilder[K, V]`
- **Parameters**:
  - `key` — key expression (a `null` result skips key serialization and publishes without a key). When `K` is `String`, a string handed to the method is compiled once as a Gatling EL expression; what a function or the session yields is sent as it is.
  - `value` — value expression. When `V` is `String`, a string handed to the method is compiled once as a Gatling EL expression; what a function or the session yields is sent as it is.
  - `headers` — Kafka headers expression; defaults to an empty header list.
- **Returns**: `KafkaRequestBuilder[K, V]`
- **Errors**: If a key or value serializer throws (or cannot be instantiated), the request fails before send with `<ExceptionType>: <message>` (with `(caused by ...)` when wrapped).

### `KafkaRequestBuilderBase.requestReply`

Selects the request-reply path.

- **Signature**: `def requestReply: ReqRepBase.type`
- **Returns**: `ReqRepBase`

### `ReqRepBase.requestTopic`

Sets the request topic on a request-reply builder.

- **Signature**: `def requestTopic(rt: Expression[String]): RRInTopicStep`
- **Parameters**:
  - `rt` — destination topic expression for outgoing requests.
- **Returns**: `RRInTopicStep`

### `RRInTopicStep.replyTopic`

Sets the reply topic on a request-reply builder.

- **Signature**: `def replyTopic(consumerTopic: Expression[String]): RROutTopicStep`
- **Parameters**:
  - `consumerTopic` — topic expression subscribed to for replies.
- **Returns**: `RROutTopicStep`
- **Errors**: If resolved to `null` or blank at runtime, subscription fails with `IllegalArgumentException("Reply topic is null or blank; check the replyTopic expression for this request")`.

### `RROutTopicStep.send`

Builds a request-reply action builder.

- **Signature**: `def send[K: Serde: ClassTag, V: Serde: ClassTag](key: Expression[K], payload: Expression[V], headers: Expression[Headers] = List.empty[Header].expressionSuccess): KafkaRequestReplyActionBuilder[K, V]`
- **Parameters**:
  - `key` — key expression (a `null` result skips key serialization and publishes without a key). When `K` is `String`, a string handed to the method is compiled once as a Gatling EL expression; what a function or the session yields is sent as it is.
  - `payload` — value expression. When `V` is `String`, a string handed to the method is compiled once as a Gatling EL expression; what a function or the session yields is sent as it is.
  - `headers` — Kafka headers expression; defaults to empty `Headers`.
- **Returns**: `KafkaRequestReplyActionBuilder[K, V]`
- **Errors**:
  - Scenario materialization throws `IllegalArgumentException` if the protocol's consumer settings lack `bootstrap.servers`.
  - If a key or value serializer throws (or cannot be instantiated), the request fails before send with `<ExceptionType>: <message>` (with `(caused by ...)` when wrapped).
  - At runtime, if the configured `KafkaMatcher` returns `null` or throws, the request is rejected before sending under `<requestName> [rejected: no correlation id]`.

### `KafkaRequestReplyActionBuilder.check`

Attaches checks to a request-reply action.

- **Signature**: `def check(checks: KafkaCheck*): KafkaRequestReplyActionBuilder[K, V]`
- **Parameters**:
  - `checks` — one or more `KafkaCheck` instances (implicitly converted from Gatling `CheckBuilder`s via `KafkaCheckSupport`).
- **Returns**: `KafkaRequestReplyActionBuilder[K, V]`

**Example**:

```scala
kafka("order request").requestReply
  .requestTopic("orders.in")
  .replyTopic("orders.out")
  .send[String, String]("#{orderId}", """{"item":"book"}""")
  .check(jsonPath("$.status").is("accepted"))
```

---

## Wire Model & Matchers

### `KafkaProtocolMessage`

Defined in `org.galaxio.gatling.kafka.request.KafkaProtocolMessage`.

- **Signature**:
  ```scala
  final case class KafkaProtocolMessage(
      key: Array[Byte],
      value: Array[Byte],
      producerTopic: String,
      consumerTopic: String,
      headers: Option[Headers] = None,
  )
  ```
- **Notes**:
  - `key` is `null` when the record has no key (distinct from `Array.emptyByteArray`).
  - `value` is `null` for tombstones (distinct from `Array.emptyByteArray`).
- **Methods**:
  - `def toProducerRecord: ProducerRecord[Array[Byte], Array[Byte]]`
  - `KafkaProtocolMessage.from(consumerRecord: ConsumerRecord[Array[Byte], Array[Byte]], inputTopic: Option[String]): KafkaProtocolMessage`

### `KafkaProtocol.KafkaMatcher`

Defined in `org.galaxio.gatling.kafka.protocol.KafkaProtocol`.

- **Signature**:
  ```scala
  trait KafkaMatcher {
    def requestMatch(msg: KafkaProtocolMessage): Array[Byte]
    def responseMatch(msg: KafkaProtocolMessage): Array[Byte]
  }
  ```
- **Built-in implementations**:
  - `KafkaKeyMatcher` — returns `msg.key` on both request and response.
  - `KafkaValueMatcher` — returns `msg.value` on both request and response.
  - `KafkaMessageMatcher(keyExtractor: KafkaProtocolMessage => Array[Byte])` — delegates both methods to `keyExtractor`.

---

## Serialization Implicits

### `KafkaSerdesImplicits`

Mixed into `KafkaDsl` (`org.galaxio.gatling.kafka.Predef._`).

| Implicit member | Type | Backing Kafka `Serde` |
|---|---|---|
| `stringSerde` | `Serde[String]` | `Serdes.String()` |
| `longSerde` | `Serde[Long]` | `Serdes.Long()` |
| `javaLongSerde` | `Serde[java.lang.Long]` | `Serdes.Long()` |
| `byteArraySerde` | `Serde[Array[Byte]]` | `Serdes.ByteArray()` |
| `bytesSerde` | `Serde[org.apache.kafka.common.utils.Bytes]` | `Serdes.Bytes()` |
| `byteBufferSerde` | `Serde[ByteBuffer]` | `Serdes.ByteBuffer()` |
| `shortSerde` | `Serde[Short]` | `Serdes.Short()` |
| `javaShortSerde` | `Serde[java.lang.Short]` | `Serdes.Short()` |
| `floatSerde` | `Serde[Float]` | `Serdes.Float()` |
| `javaFloatSerde` | `Serde[java.lang.Float]` | `Serdes.Float()` |
| `doubleSerde` | `Serde[Double]` | `Serdes.Double()` |
| `javaDoubleSerde` | `Serde[java.lang.Double]` | `Serdes.Double()` |
| `intSerde` | `Serde[Int]` | `Serdes.Integer()` |
| `javaIntegerSerde` | `Serde[java.lang.Integer]` | `Serdes.Integer()` |
| `uuidSerde` | `Serde[UUID]` | `Serdes.UUID()` |
| `serdeClass[T]` | `Serde[T]` (requires `implicit schemaRegUrl: String`) | `ConfluentSerdes.schemaRegistrySerde[T](schemaRegUrl)` |
| `avroSerde` | `implicit lazy val avroSerde: Serde[GenericRecord]` | `ConfluentSerdes.newAvroSerde()` (`GenericAvroSerde`), not configured |
| `avroSerde[T](schemaRegUrl)` | `def avroSerde[T <: IndexedRecord](schemaRegUrl: String): Serde[T]`, not implicit | As `schemaRegistrySerde`, ready to use. A generated class (`SpecificRecord`) is read as itself, any other `T` as a `GenericRecord` |

- **`ConfluentSerdes`** (`org.galaxio.gatling.kafka.request.ConfluentSerdes`):
  - `def newAvroSerde(): Serde[GenericRecord]` — constructs a new `GenericAvroSerde`. Requires `io.confluent:kafka-streams-avro-serde` on the runtime classpath.
  - `def schemaRegistrySerde[T](schemaRegUrl: String): Serde[T]` — constructs a `Serde[T]` using `KafkaAvroSerializer` and `KafkaAvroDeserializer`. Requires `io.confluent:kafka-avro-serializer` on the runtime classpath.
    - `schemaRegUrl`: comma-separated Schema Registry URLs. Spaces around a URL and empty parts are ignored.
    - Subjects: a key's schema is looked up under `<topic>-key`, a value's under `<topic>-value`, also when one instance serves both.
    - Schemas are never registered. A record whose schema is not found is not sent.
    - Reads a record as `GenericData.Record`, also when `T` is a generated class; `avroSerde[T](schemaRegUrl)` reads it as the class.
    - One `CachedSchemaRegistryClient` (capacity 16), one key serializer, one value serializer and one deserializer are created per instance, on first use, and shared by all threads.

### `org.galaxio.gatling.kafka.avro4s`

- **Signature**: `implicit def serdeAvro4s[T: SchemaFor: Encoder: Decoder]: Serde[T]`
- **Parameters**: implicit `SchemaFor[T]`, `Encoder[T]`, `Decoder[T]` from `com.sksamuel.avro4s`.
- **Returns**: binary Avro `Serde[T]` using `AvroOutputStream.binary[T]` and `AvroInputStream.binary[T]`.
- **Errors**: a payload that cannot be read throws `SerializationException: Could not read <record> from topic <topic>: the payload is <n> bytes`, with the original error as its cause.
- **Requirements**: `com.sksamuel.avro4s:avro4s-core` must be on the classpath (declared `provided` by the plugin).

---

## Check Support

Defined in `org.galaxio.gatling.kafka.checks.KafkaCheckSupport` and mixed into `Predef`.

### Supported Gatling Check Types

Implicit `KafkaCheckMaterializer` instances support:

| Check builder | Prepared type | Charset source |
|---|---|---|
| `bodyBytes` | `Array[Byte]` | — |
| `bodyString` | `String` | `content_encoding` header, fallback `gatling.core.encoding` |
| `substring(...)` | `String` | `content_encoding` header, fallback `gatling.core.encoding` |
| `jsonPath(...)` | `JsonNode` | `content_encoding` header, fallback `gatling.core.encoding` (UTF-8 streams above 200,000 bytes) |
| `jmesPath(...)` | `JsonNode` | `content_encoding` header, fallback `gatling.core.encoding` (UTF-8 streams above 200,000 bytes) |
| `xpath(...)` | `XdmNode` | `content_encoding` header, fallback `gatling.core.encoding` |

The configured charset also applies when the `content_encoding` header has no value. `jsonPath` and `jmesPath` skip a byte order mark at the start of the payload; `bodyString` and `substring` keep it.

All content checks above fail on a `null` payload (tombstone) with: `"the reply carries no payload, so there is nothing to check against"`. An empty array (`Array.emptyByteArray`) is treated as a present empty payload.

### `avroBody`

- **Signature**: `def avroBody[T: Serde]: CheckBuilder.Find[KafkaMessageCheckType, KafkaProtocolMessage, T]`
- **Returns**: `CheckBuilder.Find` that deserializes `msg.value` using `implicitly[Serde[T]].deserializer().deserialize(msg.consumerTopic, msg.value)`.
- **Errors**: Fails with `"the reply carries no payload, so there is nothing to check against"` when `msg.value == null`. When the deserializer throws, fails with the exception's kind and message, followed by `(caused by ...)` when it has a cause.

### `simpleCheck`

- **Signature**: `def simpleCheck(f: KafkaProtocolMessage => Boolean): KafkaCheck`
- **Parameters**: `f` — predicate evaluated against the received `KafkaProtocolMessage`.
- **Returns**: `KafkaCheck` (`Check[KafkaProtocolMessage]`). Fails with `"Kafka record check failed"` when `f(response)` returns `false`.

### Conditional Checks

- `kafkaUntypedConditionalCheckWrapper: UntypedCheckIfMaker[KafkaCheck]`
- `kafkaTypedConditionalCheckWrapper: TypedCheckIfMaker[KafkaProtocolMessage, KafkaCheck]`
- Enables Gatling `.checkIf(condition)(check)` on `KafkaCheck`.
