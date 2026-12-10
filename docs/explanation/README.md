# Explanation

Architectural background and design rationale for `gatling-kafka-plugin`. These pages explain *why* the plugin behaves the way it does, what trade-offs shaped the `2.x` line, and how Kafka's semantics interact with Gatling's reporting engine.

## System design and runtime behavior

Understand the plugin's component boundaries, request-reply ordering guarantees, and correlation invariants:

- [About the architecture](architecture.md) — C4 System Context diagram, layer separation across `KafkaSender`, `KafkaMessageTrackerPool`, `KafkaMessageTracker`, and the shared reply consumer, and the single wire model.
- [About request-reply lifecycle and correlation](request-reply-and-correlation.md) — why requests register before sending, how fetch-position resolution prevents lost replies, why `null` differs from empty arrays, and how idle channels are swept.

## Reporting and dependencies

Understand why failure reports and POM dependencies are structured as they are:

- [About measurement truth and failure reporting](measurement-truth.md) — why reply latency starts at producer handoff, why pre-broker rejections use `[rejected: ...]`, and why exception types travel inside error messages.
- [About optional Avro and Schema Registry dependencies](optional-schema-registry-classpath.md) — why Confluent and `avro4s` artifacts are `provided`, why `kafka-clients` must be excluded, and how Avro classloading is deferred.
