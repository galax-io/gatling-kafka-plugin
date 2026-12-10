# Reference

Technical specifications for `gatling-kafka-plugin` on `main` (`2.x`), derived directly from the plugin source, build configuration, and Compose manifest.

## Language DSLs

Look up exact entry points, builder steps, method signatures, serialization implicits, and supported check types:

- [Scala DSL Reference](scala-dsl.md) — `Predef`, `KafkaProtocolBuilder`, `KafkaRequestBuilderBase`, `KafkaProtocolMessage`, `KafkaMatcher`, `KafkaSerdesImplicits`, `avro4s`, and `KafkaCheckSupport`.
- [Java & Kotlin DSL Reference](java-kotlin-dsl.md) — `javaapi.KafkaDsl`, protocol and request builders, `ExpressionBuilder` helpers, `JExpression`, and `KafkaChecks`.

## Runtime, versions, and migration

Look up version matrices, injected Kafka defaults, runtime timers, error message formats, Docker Compose ports, and release-line upgrade notes:

- [Configuration, Runtime & Compatibility Reference](configuration-and-runtime.md) — compatibility table, `project/Dependencies.scala` versions, injected settings, timers, error strings, and `docker-compose.kafka.yml`.
- [Migration Guide Reference](migration.md) — upgrade paths and breaking or behavioral changes from `0.20.x` through `2.1.0`.
