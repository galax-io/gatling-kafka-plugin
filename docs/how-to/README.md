# How-to Guides

Task-oriented recipes for configuring, running, and debugging `gatling-kafka-plugin` simulations in Scala, Java, and Kotlin. Each guide assumes familiarity with Gatling and Kafka and focuses on a concrete goal.

## Build setup and local environment

Get the plugin into your project and exercise the local Compose stand and multi-language example builds:

- [How to install gatling-kafka-plugin in your build](install-plugin.md) — dependency snippets for sbt, Gradle, and Maven, plus optional `avro4s` and Confluent Schema Registry setup.
- [How to run the local Kafka stand and example projects](run-local-kafka-and-examples.md) — launch `docker-compose.kafka.yml`, publish locally via `publishM2`, run all example suites, and execute formatting/coverage checks.

## Authoring simulations

Write produce-only, request-reply, and Avro load tests across Scala, Java, and Kotlin:

- [How to produce Kafka messages with keys, headers, and dynamic payloads](send-messages.md) — configure `kafka.properties(...)`, send keyed or keyless records, and attach static or session-driven headers.
- [How to test request-reply flows and correlate replies](request-reply-and-correlation.md) — configure `producerSettings` + `consumeSettings`, pick key/value/custom correlation, and attach Gatling checks.
- [How to test Kafka topics with Avro and Confluent Schema Registry](use-avro-and-schema-registry.md) — use `avro4s`, `Predef.avroSerde` / `serdeClass`, `KafkaDsl.avro`, or custom `Serde`s.

## Troubleshooting

Resolve runtime errors, timeout reports, and consumer-group offset issues:

- [How to diagnose request-reply timeouts, rejections, and offset issues](troubleshoot-failures.md) — remediate missing `bootstrap.servers`, `[rejected: ...]` samples, uncorrelatable replies, and `NoClassDefFoundError`.
