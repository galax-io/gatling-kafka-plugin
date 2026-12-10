# Gatling Kafka Plugin

[![CI](https://github.com/galax-io/gatling-kafka-plugin/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/galax-io/gatling-kafka-plugin/actions/workflows/ci.yml)
[![Release](https://github.com/galax-io/gatling-kafka-plugin/actions/workflows/release.yml/badge.svg)](https://github.com/galax-io/gatling-kafka-plugin/actions/workflows/release.yml)
[![Maven Central](https://img.shields.io/maven-central/v/org.galaxio/gatling-kafka-plugin_2.13.svg?color=success)](https://search.maven.org/search?q=org.galaxio.gatling-kafka)
[![codecov](https://codecov.io/github/galax-io/gatling-kafka-plugin/coverage.svg?branch=main)](https://codecov.io/github/galax-io/gatling-kafka-plugin?branch=main)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://www.apache.org/licenses/LICENSE-2.0)
[![Scala Steward badge](https://img.shields.io/badge/Scala_Steward-helping-blue.svg?style=flat&logo=data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAA4AAAAQCAMAAAARSr4IAAAAVFBMVEUAAACHjojlOy5NWlrKzcYRKjGFjIbp293YycuLa3pYY2LSqql4f3pCUFTgSjNodYRmcXUsPD/NTTbjRS+2jomhgnzNc223cGvZS0HaSD0XLjbaSjElhIr+AAAAAXRSTlMAQObYZgAAAHlJREFUCNdNyosOwyAIhWHAQS1Vt7a77/3fcxxdmv0xwmckutAR1nkm4ggbyEcg/wWmlGLDAA3oL50xi6fk5ffZ3E2E3QfZDCcCN2YtbEWZt+Drc6u6rlqv7Uk0LdKqqr5rk2UCRXOk0vmQKGfc94nOJyQjouF9H/wCc9gECEYfONoAAAAASUVORK5CYII=)](https://scala-steward.org)

Kafka protocol plugin for the [Gatling](https://gatling.io/) load testing framework. The `main` branch (`2.x` line) supports produce-only and request-reply Kafka flows across Scala, Java, and Kotlin with plain serialization, `avro4s`, and optional Confluent Schema Registry helpers.

## Documentation

Full documentation lives in [docs/](docs/README.md), organized into four Diátaxis quadrants:

- **[Tutorials](docs/tutorials/README.md)** — step-by-step lessons to start a local Kafka broker and run your first Scala, Java, Kotlin, or request-reply simulation.
- **[How-to Guides](docs/how-to/README.md)** — task-focused recipes for installing dependencies, sending keyed/headered messages, correlating replies, testing Avro/Schema Registry, running examples, and troubleshooting failures.
- **[Reference](docs/reference/README.md)** — complete technical specifications for the Scala DSL, Java & Kotlin `javaapi` facade, protocol defaults, runtime timers, error strings, and version compatibility.
- **[Explanation](docs/explanation/README.md)** — architecture overview (with C4 System Context), request-reply lifecycle rationale, measurement truth, and optional dependency design.

## Compatibility

| Branch / Line | Gatling | Scala | Java | Kafka client |
|---|---|---|---|---|
| `main` / `2.x` | 3.13.5 | 2.13.18 | 17+ | Apache 3.9.2 |
| `1.3.x` | 3.13.5 | 2.13.18 | 17+ | Apache 3.9.x |
| `1.1.x` – `1.2.x` | 3.13.5 | 2.13.18 | 17+ | Confluent 7.9.x-ce |
| `1.0.x` | 3.13.5 | 2.13.16 | 17+ | Confluent 7.9.x-ccs |
| `0.22.x` | 3.13.x | 2.13 | 17+ | Confluent 7.x |
| `0.21.x` | 3.12.x | 2.13 | 17+ | Confluent 7.x |
| `0.20.3` | 3.11.5 | 2.13 | 17+ | Confluent 7.x |

> **Kafka client:** From `1.3.0` onward, the plugin depends on Apache `org.apache.kafka:kafka-clients` (`3.9.2` on `main`) from Maven Central rather than Confluent's `-ce` / `-ccs` rebuilds.
>
> **Upgrading from an older release?** Review the [Migration Guide](#migration-guide) below and the full [Migration Guide Reference](docs/reference/migration.md).

## Installation

Plain serialization, request-reply, and standard Gatling checks resolve directly from Maven Central:

```scala
// sbt (Scala)
libraryDependencies += "org.galaxio" %% "gatling-kafka-plugin" % "<version>" % Test
```

```kotlin
// Gradle Kotlin DSL (Java / Kotlin)
gatling("org.galaxio:gatling-kafka-plugin_2.13:<version>")
```

```xml
<!-- Maven (Java) -->
<dependency>
  <groupId>org.galaxio</groupId>
  <artifactId>gatling-kafka-plugin_2.13</artifactId>
  <version>${version}</version>
  <scope>test</scope>
</dependency>
```

For optional `avro4s` (`4.1.2`) and Confluent Schema Registry (`7.9.10`, excluding `org.apache.kafka:kafka-clients`) setup, see [How to install gatling-kafka-plugin](docs/how-to/install-plugin.md).

## Quick Start

Start the local Zookeeper, Kafka (`localhost:9093`), and Schema Registry (`http://localhost:9094`) stand:

```bash
docker compose -f docker-compose.kafka.yml up -d
```

### Scala

```scala
import io.gatling.core.Predef._
import org.galaxio.gatling.kafka.Predef._

class KafkaSimulation extends Simulation {
  val kafkaConf = kafka
    .properties(Map("bootstrap.servers" -> "localhost:9093"))

  val scn = scenario("Kafka Producer")
    .exec(
      kafka("send message")
        .topic("test-topic")
        .send[String, String]("key", """{"msg": "hello"}""")
    )

  setUp(scn.inject(atOnceUsers(1))).protocols(kafkaConf)
}
```

### Java

```java
import static io.gatling.javaapi.core.CoreDsl.*;
import static org.galaxio.gatling.kafka.javaapi.KafkaDsl.*;

import io.gatling.javaapi.core.ScenarioBuilder;
import io.gatling.javaapi.core.Simulation;
import java.util.Map;
import org.galaxio.gatling.kafka.javaapi.protocol.KafkaProtocolBuilder;

public class KafkaSimulation extends Simulation {
  KafkaProtocolBuilder kafkaConf = kafka()
      .properties(Map.of("bootstrap.servers", "localhost:9093"));

  ScenarioBuilder scn = scenario("Kafka Producer")
      .exec(
          kafka("send message")
              .topic("test-topic")
              .send("key", "{\"msg\": \"hello\"}")
      );

  { setUp(scn.injectOpen(atOnceUsers(1)).protocols(kafkaConf)); }
}
```

### Kotlin

```kotlin
import io.gatling.javaapi.core.CoreDsl.*
import io.gatling.javaapi.core.Simulation
import org.galaxio.gatling.kafka.javaapi.KafkaDsl.*

class KafkaSimulation : Simulation() {
  val kafkaConf = kafka()
      .properties(mapOf("bootstrap.servers" to "localhost:9093"))

  val scn = scenario("Kafka Producer")
      .exec(
          kafka("send message")
              .topic("test-topic")
              .send("key", """{"msg": "hello"}""")
      )

  init { setUp(scn.injectOpen(atOnceUsers(1)).protocols(kafkaConf)) }
}
```

Stop the local stand when finished:

```bash
docker compose -f docker-compose.kafka.yml down
```

## Migration Guide

| Current line | Target line | Notes |
|---|---|---|
| `0.22.x` / RC | `1.0.0` | Remove protocol-level `.topic(...)` calls; set topic per request. Remove `messageCheck`. |
| `0.20.3` – `0.21.x` | `1.0.x` | Target Gatling `3.13.x`, replace Kafka Streams consumer settings (`application.id`) with `group.id`. |
| `1.0.x` – `1.2.x` | `1.3.x` | Build-file only for Schema Registry Avro users: add Confluent artifacts (`7.9.10`) with `kafka-clients` excluded. |
| `1.3.x` | `2.0.0` | Removals of topic-less `send(...)`, transitive `kafka-streams-scala`, `responseCode`, `RequestBuilder` trait, and `LazyGenericAvroSerde`. |
| `2.0.x` | `2.1.0` | Failure messages include exception types; pre-broker rejections report under `<name> [rejected: ...]`; missing consumer `bootstrap.servers` fails before run start. |

See [Migration Guide Reference](docs/reference/migration.md) for the complete version-by-version upgrade instructions and code replacements.

## Examples

Runnable consumer projects—one per build tool—live under `examples/`:

- [Scala examples](examples/scala) (`sbt`) — 5 simulations
- [Java examples](examples/java) (`Maven`) — 4 simulations
- [Kotlin examples](examples/kotlin) (`Gradle`) — 4 simulations
- [README snippet compile check](src/test/scala/org/galaxio/gatling/kafka/examples/ReadmeExamplesCompileOnly.scala)

Publish locally and run the examples against the Docker Compose stand:

```bash
docker compose -f docker-compose.kafka.yml up -d
sbt 'set ThisBuild / version := "0.0.0-EXAMPLES-SNAPSHOT"' publishM2

(cd examples/scala  && sbt "Gatling / test")
mvn -f examples/java/pom.xml verify
(cd examples/kotlin && ./gradlew gatlingRun --all)
```

Verify example coverage and topic disjointness without a broker:

```bash
sbt "Test / runMain org.galaxio.gatling.kafka.examples.ExampleCoverageCheck"
```

## Contributing

Install the shared pre-commit hook once per clone so staged Scala, sbt, Java, and example files are formatted automatically via [lefthook](https://lefthook.dev):

```bash
./scripts/install-hooks.sh
```

Commit subjects follow [Conventional Commits](https://www.conventionalcommits.org/).

```bash
# Check formatting (matches CI)
sbt scalafmtCheckAll scalafmtSbtCheck javafmtCheckAll

# Compile and run unit + Testcontainers integration tests (requires Docker)
sbt clean compile test

# Run the Gatling test simulations (requires Docker Compose stack)
sbt "Gatling / test"
```

See [How to run the local Kafka stand and example projects](docs/how-to/run-local-kafka-and-examples.md) for formatting and example commands across all three build tools.

## Releasing

Releases are manual and tag-driven. Pushing a `vX.Y.Z` tag reachable from `main` or a `release/*` branch triggers [`.github/workflows/release.yml`](.github/workflows/release.yml): it compiles, tests, publishes to Sonatype via `sbt-ci-release` (version derived from the tag by dynver), and opens a GitHub Release with notes generated by [git-cliff](https://git-cliff.org) from [`cliff.toml`](cliff.toml).

```bash
git checkout main && git pull
git tag -a vX.Y.Z -m "Release vX.Y.Z"
git push origin vX.Y.Z
```

Published coordinates are immutable: to fix a released version, ship the next patch version rather than moving a tag.

## License

Apache License 2.0. See [LICENSE](LICENSE) for details.
