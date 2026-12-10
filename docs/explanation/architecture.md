# About the architecture

Why `gatling-kafka-plugin` separates sending, tracking, and consuming into distinct layers around a single wire representation, and how it fits into a Gatling load test.

## System context

`gatling-kafka-plugin` is a protocol library that runs inside a Gatling simulation JVM rather than as a standalone service. It translates Gatling virtual-user actions into Apache Kafka producer calls and, for request-reply flows, tracks replies asynchronously through a shared Kafka consumer.

```mermaid
C4Context
  title System Context — gatling-kafka-plugin
  Person(engineer, "Performance Engineer", "Authors Scala, Java, or Kotlin Gatling simulations")
  System(plugin, "gatling-kafka-plugin", "Gatling Kafka protocol library running in the simulation JVM")
  System_Ext(kafka, "Apache Kafka Broker", "Receives requests and delivers replies over Kafka protocol")
  System_Ext(sut, "System Under Test", "Consumes requests and optionally publishes correlated replies")
  System_Ext(sr, "Confluent Schema Registry", "Optional Avro schema lookup and registration over HTTP")

  Rel(engineer, plugin, "Configures protocol and scenarios via DSL")
  Rel(plugin, kafka, "Produces records and polls reply topics", "Kafka protocol")
  Rel(sut, kafka, "Consumes requests and publishes replies", "Kafka protocol")
  Rel(plugin, sr, "Resolves Avro schemas when Avro serdes are used", "HTTP")
```

Because the plugin is a single library artifact inside the Gatling runner rather than a multi-service deployment, a C4 Container diagram is omitted here.

## Why sending, tracking, and consuming are separated

Kafka load testing fails in distinct ways on the produce leg, the correlation leg, and the consume leg. A producer callback might fail because a broker is unreachable or a serializer throws; a correlation tracker might time out because the system under test never answered or answered with an incompatible correlation field; a consumer might fail because of authentication, ACLs, or rebalance timeouts.

To keep failures attributable and each layer independently testable against a real broker, the plugin divides responsibilities strictly across four components:

- **Protocol and DSL layer** (`KafkaProtocolBuilder`, `KafkaRequestBuilderBase`, and the `javaapi` facade) validates configuration shape at build time and compiles requests into `KafkaAttributes`.
- **`KafkaSender`** wraps `KafkaProducer[Array[Byte], Array[Byte]]` and reports broker acknowledgements or delivery failures via callbacks.
- **`KafkaMessageTrackerPool` and `KafkaMessageTracker`** manage reply channels keyed by `(consumerTopic, KafkaMatcher)` and correlate in-flight requests inside Gatling actors.
- **Shared reply consumer** owns a single `KafkaConsumer[Array[Byte], Array[Byte]]` per distinct consumer configuration, dynamically adjusting topic subscriptions and resolving partition fetch positions without blocking virtual users.

Combining consumer polling and correlation state into a single class would couple Kafka's single-threaded `KafkaConsumer` rules with Gatling's actor mailbox lifecycle. Keeping the shared reply consumer focused purely on subscription, polling, and readiness allows the tracker pool to coordinate multiple topics and matchers concurrently without holding locks across network polls.

## Why one wire model and one matching contract

Every record sent or received by the plugin is represented by `KafkaProtocolMessage`, which carries raw `Array[Byte]` fields for `key` and `value`, `producerTopic`, `consumerTopic`, and optional `Headers`. Serialization happens at the action boundary (`KafkaAction`) before a record enters `KafkaSender`, and deserialization for checks happens inside check preparers or `AvroBodyCheckBuilder` after a `KafkaProtocolMessage` arrives.

Using raw byte arrays at the core eliminates serializer coupling inside `KafkaSender` and the shared reply consumer: the protocol always forces `ByteArraySerializer` and `ByteArrayDeserializer` on the underlying Kafka clients regardless of whether the simulation sends strings, primitives, JSON, or Avro.

Similarly, `KafkaMatcher` is the single correlation contract across all three matching modes (`KafkaKeyMatcher`, `KafkaValueMatcher`, and `KafkaMessageMatcher`). Extending one contract rather than introducing separate key, value, and header tracker types keeps correlation uniform in `KafkaMessageTracker` and allows `KafkaMessageTrackerPool` to share one consumer across scenarios that correlate differently on the same broker.

## Why the Java facade wraps the Scala builders

Gatling's core engine and DSL are written in Scala, while Java and Kotlin simulations expect idiomatic builders without Scala implicits or `ClassTag` parameters. Rather than reimplementing protocol wiring or action execution in Java, `org.galaxio.gatling.kafka.javaapi` acts as a thin adapter over the Scala builders.

Delegating to the wrapped Scala builders ensures that request-name expression resolution, serializer handling, and action construction follow a single code path across all three JVM languages. For example, once Java produce-only request names were aligned to delegate through `Predef.kafka(toStringExpression(requestName))`, both Scala and Java simulations gained identical Gatling EL resolution without duplicating expression logic.

For exact signatures and module layouts, see the [Scala DSL Reference](../reference/scala-dsl.md) and [Java & Kotlin DSL Reference](../reference/java-kotlin-dsl.md).
