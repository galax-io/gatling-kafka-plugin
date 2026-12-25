# gatling-kafka-plugin — Agent Guide

Kafka protocol plugin for Gatling: produce-only and request-reply load testing, with plain serialization and Avro helpers. A published library, `org.galaxio:gatling-kafka-plugin_2.13`: its public Scala and Java APIs are compatibility-sensitive.

## Role

Principal Engineer: Scala, Java and Kotlin, Gatling plugin design, Kafka and Avro, load testing. The principles of this repository are in `.specify/memory/constitution.md`.

## Stack

Scala 2.13.18 on sbt 2.0.12, Java 17+ (CI: Temurin 17), Gatling 3.13.5 (`Provided`). Apache Kafka clients 3.9.2; optional Avro support, `Provided`: avro4s and the Confluent Avro serdes; a Java API facade (`javaapi`) usable from Kotlin; MUnit, ScalaTest, Testcontainers, scoverage, MiMa.

## Commands

```bash
# hooks         scripts/install-hooks.sh once per clone (brew install lefthook sbt maven shfmt); the hook runs lefthook.yml, CI checks the same
# install       sbt update Test/compile scalafmtCheckAll scalafmtSbtCheck javafmtCheckAll mimaReportBinaryIssues coverage update coverageOff
# test          sbt test
# release-check sbt clean compile test
# release-check sbt mimaReportBinaryIssues
# release-check sbt "Test / runMain org.galaxio.gatling.kafka.examples.ExampleCoverageCheck"
# release-check sbt coverage "Gatling / test" test coverageOff coverageReport
# release-check sbt 'set ThisBuild / version := "0.0.0-EXAMPLES-SNAPSHOT"' publishM2
# release-check (cd examples/scala && sbt "Gatling / test")
# release-check (cd examples/scala && sbt -Dsbt.version=1.13.0 compile)
# release-check mvn -B -f examples/java/pom.xml verify
# release-check (cd examples/kotlin && ./gradlew gatlingRun --all --console=plain)
```

A change is done when the tests above pass and the jobs of `lefthook.yml`, the formatters and linters, find nothing; run them by hand where the hook does not run. The `# release-check` lines are what the release checks besides: run one when the change touches what it checks.

## Structure

`src/main/scala/org/galaxio/gatling/kafka/` -> the Scala DSL and runtime: `protocol/` protocol model, builders, Gatling wiring and producer and consumer settings, `actions/` publish-only and request-reply actions and builders, `client/` sender, dynamic consumer, message tracker and tracker pool, `checks/` check materialization, Avro body checks, message preparer and DSL helpers, `request/` message model, serialization implicits and request builder DSL; `src/main/java/org/galaxio/gatling/kafka/javaapi/` -> the Java/Kotlin facade; `src/test/scala/` -> unit specs, integration specs and test simulations; `examples/{scala,java,kotlin}/` -> one consumer project per language, each running its examples against the published artifact; `docker-compose.kafka.yml` -> the local Kafka stack.

## Architecture

- Keep layers separate: `KafkaSender` sends, `KafkaMessageTracker` tracks, `DynamicKafkaConsumer` consumes. Do not merge concerns between them.
- `KafkaProtocolMessage` is the single wire representation and `KafkaMatcher` the single matching contract. Extend these; do not invent parallel types.
- Inject dependencies; do not construct them inside action classes. Apply SOLID when it improves clarity and testability; prefer KISS and DRY, but avoid premature abstraction in public APIs.
- Kafka interactions are async: review consumer lifecycle, tracker pool concurrency, reply correlation, timeout handling and error propagation carefully. Changes in `client/`, message tracking, protocol wiring or action execution can affect both correctness and observability under load.
- Treat the Scala DSL, Java builders, defaults and plugin semantics as compatibility-sensitive.

## Test Model

The test strategy is the constitution's Principles II and IV; this is how each layer runs.

| Layer | What it covers | Run |
|---|---|---|
| unit | matchers, serializers, checks, builders and client behaviour without a broker | `sbt test` |
| integration | real Kafka through Testcontainers, specs in `integration/`; needs Docker | `sbt test` |
| Gatling simulations | `KafkaGatlingTest`, `KafkaFailureModesGatlingTest`, `KafkaJavaapiMethodsGatlingTest`, `KafkaConcurrencyLoadTest`: test simulations, not examples; need the stack of `docker compose -f docker-compose.kafka.yml up -d` | `sbt "Gatling / test"` |
| examples | the three projects under `examples/` against the published artifact; need the same stack | publish with `publishM2` under the version `0.0.0-EXAMPLES-SNAPSHOT`, then each project's own task, as in the `# release-check` lines |
| example coverage | every example has recorded coverage and a topic of its own that the `topic-init` service of `docker-compose.kafka.yml` creates; no broker | `sbt "Test / runMain org.galaxio.gatling.kafka.examples.ExampleCoverageCheck"` |
| published POM | only Maven Central-resolvable, justified dependencies are inherited (`checkPublishedPom` in `build.sbt`) | `sbt test` |
| binary compatibility | MiMa against `mimaPreviousArtifacts` in `build.sbt` | `sbt mimaReportBinaryIssues` |
| shell | hermetic bash suites of the scripts and git hooks | `bash <suite>` for each `scripts/*_test.sh` and `.githooks/*_test.sh` |

- CI starts its broker with `docker compose -f docker-compose.kafka.yml up -d --wait`, the stack local runs use: a topic is added once, to `topic-init` there.
- Do not run Java or Kotlin simulations from sbt: `io.gatling.javaapi.core.Simulation` does not extend the Scala `Simulation` that sbt's Gatling fingerprint matches, so naming one selects nothing and exits 0.
- `examples/kotlin` pins Gradle 8.12 in its wrapper because `io.gatling.gradle` 3.13.5.4, the release matching Gatling 3.13.5, cannot configure on Gradle 9. Bump the wrapper and the plugin together or not at all.
- On sbt 2 `sbt test` is incremental (`testQuick`): it runs what its cache does not already hold as passed, so a success can mean that no test ran. CI restores no sbt task cache.

## Boundaries

**Always:** preserve backward compat for published public APIs and any downstream consumers. `build.sbt` + `project/` = dependency truth, `.github/workflows/` = CI/release truth. Prefer small, clear, backward-compatible changes unless the task requires otherwise. Prefer a real broker, Testcontainers or the Compose stack, to validate Kafka behaviour.

**Ask first**, when the task or its spec does not already say so: a new or upgraded dependency, a breaking change of a published API or a serialized format, a change of how a release is built or published, a licence change; here also a change of a public Scala or Java signature, of DSL behaviour or of a default. Others depend on these, and a published version cannot be taken back. With no one to answer, leave that part undone and say so in the answer.

**Never:** mock Kafka where a real integration path exists; write explanatory comments inside function, method, or test bodies (comments are strictly for package/declaration documentation and mandatory tool directives); when changing code that holds such a comment, remove it and rework the code it excuses.

## Release

The maintainer releases from `galax-io/galaxio-sdlc-backlog` with `scripts/release.sh gatling-kafka-plugin [vX.Y.Z]`; a patch is tagged on `release/X.Y.0` after a cherry-pick. This repository has no `release-build.yml`, so `scripts/release-build.sh`, the release of a business milestone, does not release it.

What a release publishes: the library on Maven Central and a GitHub Release, by `release.yml` on the tag `vX.Y.Z`, which runs `sbt clean compile test` first; its notes come from git-cliff (`cliff.toml`). Its `verify-release` job fails when Maven Central has the version and no GitHub Release exists. Merging to `main` publishes nothing.

- The version comes from the tag (dynver).
- Tags only on `main` or `release/*`: `release.yml` rejects any other.
- Never delete a release tag once publishing has started (the registry deployment sticks), and never reuse a version number (Sonatype Central rejects it for good).
