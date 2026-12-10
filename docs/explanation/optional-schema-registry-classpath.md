# About optional Avro and Schema Registry dependencies

Why `gatling-kafka-plugin` uses Apache `kafka-clients` on Maven Central, marks Confluent and `avro4s` artifacts `provided`, requires excluding `kafka-clients` from Confluent coordinates, and defers Avro classloading.

## Why the plugin moved from Confluent's client to Apache `kafka-clients`

Prior to `1.3.0`, the plugin declared Confluent's `-ce` / `-ccs` rebuilds of `kafka-clients` and `kafka-streams-scala`, along with `io.confluent:kafka-avro-serializer` and `io.confluent:kafka-streams-avro-serde`. Because Confluent publishes those artifacts only to `packages.confluent.io` and Sonatype POM hygiene strips custom `<repositories>` blocks from published POMs, any project resolving strictly against Maven Central failed to resolve the plugin at all—even when the simulation only sent plain strings or JSON.

Switching the core dependency to Apache's `org.apache.kafka:kafka-clients` (`3.9.2`, the upstream line from which Confluent Platform 7.9.x is built) and removing unused Kafka Streams helpers in `2.0.0` reduced the inherited dependency set to three Maven Central artifacts: `scala-library`, `kafka-clients`, and `org.apache.avro:avro`.

## Why Confluent and `avro4s` artifacts are `provided`

Because `io.confluent` artifacts live outside Maven Central, declaring them as `compile` dependencies would reintroduce unresolvable transitive coordinates for plain users. Marking both Confluent Schema Registry artifacts and `avro4s-core` as `provided` keeps plain installations zero-config while letting Avro users opt in explicitly in their own build files.

`build.sbt` enforces this boundary automatically via the `checkPublishedPom` task on every `sbt test` and publish command, failing the build if any `io.confluent`, `com.sksamuel.avro4s`, or `-ce`/`-ccs` coordinate appears in the `compile` or `runtime` closure.

## Why Confluent dependencies require excluding `kafka-clients`

`io.confluent:kafka-avro-serializer` and `io.confluent:kafka-streams-avro-serde` transitively depend on `io.confluent:kafka-schema-registry-client`, which pulls Confluent's `-ccs` rebuild of `kafka-clients` (`7.9.x-ccs`). Under sbt and Gradle's highest-version-wins conflict resolution, `7.9.10-ccs` (or `7.9.x-ccs`) outranks Apache's `3.9.2`, silently replacing the Kafka client library at runtime with a different build than the one the plugin was compiled and tested against.

Adding an explicit exclusion for `org.apache.kafka:kafka-clients` on those Confluent dependencies keeps the plugin's Apache `3.9.2` client in place across sbt, Gradle, and Maven builds.

## Why Avro serdes defer classloading until first use

Every Scala simulation imports `org.galaxio.gatling.kafka.Predef._`, and every Java or Kotlin simulation references `org.galaxio.gatling.kafka.javaapi.KafkaDsl`. If initializing either entry point eagerly instantiated `GenericAvroSerde` or another Confluent class, plain simulations without Confluent artifacts on their classpath would fail with `NoClassDefFoundError` at startup.

To avoid that, `Predef.avroSerde` and `KafkaChecks.avroSerde` are `lazy val`s delegating to `ConfluentSerdes.newAvroSerde()`. Because the JVM resolves method signatures lazily and does not execute a `lazy val` initializer until the member is first accessed, `Predef` and `KafkaDsl` load cleanly on plain classpaths while still providing a single configurable `Serde[GenericRecord]` instance to Avro simulations.

For dependency snippets and Avro usage, see [How to install gatling-kafka-plugin](../how-to/install-plugin.md) and [How to test Kafka topics with Avro and Confluent Schema Registry](../how-to/use-avro-and-schema-registry.md).
