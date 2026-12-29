# Contributing to gatling-kafka-plugin

Thank you for contributing to `gatling-kafka-plugin`.

## Prerequisites

- Java 17+
- `sbt`
- `lefthook` and `shfmt` (used by the shared pre-commit hook to format staged files)
- Docker (required for Testcontainers integration tests and the local Kafka Compose stack)
- Maven (if modifying or running the Java example project; the Kotlin example uses the included `./gradlew` wrapper in `examples/kotlin`)

## Setup

Install the shared pre-commit hook once per clone so staged Scala, sbt, Java, Kotlin, and shell files are formatted automatically via [lefthook](https://lefthook.dev):

```bash
./scripts/install-hooks.sh
```

Commit subjects follow [Conventional Commits](https://www.conventionalcommits.org/).

## Formatting

Check formatting across the plugin and example projects:

```bash
sbt scalafmtCheckAll scalafmtSbtCheck javafmtCheckAll
(cd examples/scala && sbt scalafmtCheckAll scalafmtSbtCheck)
mvn -f examples/java/pom.xml spotless:check
(cd examples/kotlin && ./gradlew spotlessCheck)
```

Format files locally before committing:

```bash
sbt scalafmtAll scalafmtSbt javafmtAll
(cd examples/scala && sbt scalafmtAll scalafmtSbt)
mvn -f examples/java/pom.xml spotless:apply
(cd examples/kotlin && ./gradlew spotlessApply)
```

## Lint

Scalafix, with the rules in [`CODESTYLE.md`](CODESTYLE.md):

```bash
sbt "scalafixAll --check"
sbt scalafixAll scalafmtAll # applies the fixes
```

## Running Tests and Examples

Compile and run unit and Testcontainers integration tests (no Compose stack needed, requires Docker):

```bash
sbt clean compile test
```

Check binary compatibility against the previous release:

```bash
sbt mimaReportBinaryIssues
```

Check example coverage and topic contract (no broker needed):

```bash
sbt "Test / runMain org.galaxio.gatling.kafka.examples.ExampleCoverageCheck"
```

Run the plugin's Gatling test simulations and the example projects against the local Docker Compose stack:

```bash
docker compose -f docker-compose.kafka.yml up -d
sbt "Gatling / test"

sbt 'set ThisBuild / version := "0.0.0-EXAMPLES-SNAPSHOT"' publishM2
(cd examples/scala  && sbt "Gatling / test")
mvn -f examples/java/pom.xml verify
(cd examples/kotlin && ./gradlew gatlingRun --all)

docker compose -f docker-compose.kafka.yml down
```

With the same stack up, measure coverage, and check that the Scala example still compiles on sbt 1:

```bash
sbt coverage "Gatling / test" test coverageOff coverageReport
(cd examples/scala && sbt -Dsbt.version=1.13.0 compile)
```

Run the shell suites of the scripts and git hooks:

```bash
rc=0; for t in scripts/*_test.sh .githooks/*_test.sh; do bash "$t" || rc=1; done; [ "$rc" = 0 ]
```
